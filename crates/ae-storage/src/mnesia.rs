use std::collections::BTreeSet;

#[cfg(test)]
mod tests;

const MAX_BYTES: usize = 1 << 20;
const MAX_TERMS: usize = 16_384;
const MAX_DEPTH: usize = 32;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    InvalidName,
    Malformed,
    Unsupported,
    DuplicateProperty,
    UnexpectedDiscNodes,
    Limit,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Rewritten {
    pub bytes: Vec<u8>,
    pub replacements: usize,
}

/// Rename a node in one uncompressed ETF schema row or transaction-log record.
/// The caller supplies the payload alone, outside its DETS or disk_log framing.
/// Only printable ASCII node names and a bounded subset of ETF are supported.
pub fn rename_node_in_record(input: &[u8], from: &str, to: &str) -> Result<Rewritten, Error> {
    for name in [from, to] {
        if !(1..=255).contains(&name.len()) || !name.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(Error::InvalidName);
        }
    }
    if input.len() > MAX_BYTES {
        return Err(Error::Limit);
    }
    let mut reader = Reader {
        input,
        pos: 0,
        remaining: MAX_TERMS,
    };
    if reader.byte()? != 131 {
        return Err(Error::Malformed);
    }
    let record = reader.term(0)?;
    if reader.pos != input.len() {
        return Err(Error::Malformed);
    }
    let mut rename = Rename {
        from: from.as_bytes(),
        offsets: vec![],
    };
    rename.record(&record)?;
    if from == to {
        rename.offsets.clear();
    }
    // Edits are disjoint atoms in input order. Preserve the original tag and
    // length width, plus every byte outside the selected atoms.
    let replacements = rename.offsets.len();
    let size = input.len() - replacements * from.len() + replacements * to.len();
    if size > MAX_BYTES {
        return Err(Error::Limit);
    }
    let mut bytes = Vec::with_capacity(size);
    let mut start = 0;
    for pos in rename.offsets {
        bytes.extend_from_slice(&input[start..=pos]);
        if matches!(input[pos], 100 | 118) {
            bytes.extend_from_slice(&(to.len() as u16).to_be_bytes());
            start = pos + 3 + from.len();
        } else {
            bytes.push(to.len() as u8);
            start = pos + 2 + from.len();
        }
        bytes.extend_from_slice(to.as_bytes());
    }
    bytes.extend_from_slice(&input[start..]);
    Ok(Rewritten {
        bytes,
        replacements,
    })
}

struct Rename<'a> {
    from: &'a [u8],
    offsets: Vec<usize>,
}

impl Rename<'_> {
    fn mark(&mut self, term: &Term<'_>) -> bool {
        if let Term::Atom(pos, name) = term
            && *name == self.from
        {
            self.offsets.push(*pos);
            true
        } else {
            false
        }
    }

    fn definition(&mut self, definition: &Term<'_>) -> Result<(), Error> {
        let mut seen = BTreeSet::new();
        for property in definition.list()? {
            let [Term::Atom(_, key), value] = property.fields() else {
                return Err(Error::Unsupported);
            };
            if !seen.insert(*key) {
                return Err(Error::DuplicateProperty);
            }
            if let Ok([node]) = value.list() {
                self.mark(node);
            } else if let [_, second] = value.fields() {
                if *key == b"cookie" {
                    self.mark(second);
                } else if *key == b"version"
                    && let [node, _] = second.fields()
                {
                    self.mark(node);
                }
            }
        }
        Ok(())
    }

    fn decision(&mut self, term: &Term<'_>) -> Result<(), Error> {
        let [Term::Atom(_, b"decision"), _, _, nodes, _] = term.fields() else {
            return Err(Error::Unsupported);
        };
        match nodes.list()? {
            [] => Ok(()),
            [node] if self.mark(node) => Ok(()),
            _ => Err(Error::UnexpectedDiscNodes),
        }
    }

    fn record(&mut self, record: &Term<'_>) -> Result<(), Error> {
        match record.fields() {
            [Term::Atom(_, b"schema"), Term::Atom(..), def] => self.definition(def)?,
            [Term::Atom(_, b"log_header"), _, _, _, node, _] => {
                self.mark(node);
            }
            [Term::Atom(_, b"decision"), ..] => return self.decision(record),
            [Term::Atom(_, b"commit"), node, decision, _, disc, _, _, ops] => {
                if !self.mark(node) {
                    return Ok(());
                }
                if !matches!(decision, Term::Atom(_, b"presume_commit")) {
                    self.decision(decision)?;
                }
                if let [node] = disc.list()? {
                    self.mark(node);
                }
                for op in ops.list()? {
                    match op.fields() {
                        [Term::Atom(_, b"op"), _, def] | [Term::Atom(_, b"op"), _, def, _] => {
                            self.definition(def)?
                        }
                        _ => {}
                    }
                }
            }
            _ => return Err(Error::Unsupported),
        }
        Ok(())
    }
}

// Retain only structure and atom positions. In particular, the node inside
// a PID belongs to the transaction identity and must never be rewritten.
enum Term<'a> {
    Atom(usize, &'a [u8]),
    Tuple(Vec<Self>),
    List(Vec<Self>),
    Opaque,
}

impl Term<'_> {
    fn fields(&self) -> &[Self] {
        match self {
            Self::Tuple(fields) => fields,
            _ => &[],
        }
    }

    fn list(&self) -> Result<&[Self], Error> {
        match self {
            Self::List(items) => Ok(items),
            _ => Err(Error::Unsupported),
        }
    }
}

struct Reader<'a> {
    input: &'a [u8],
    pos: usize,
    remaining: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], Error> {
        let end = self.pos.checked_add(n).ok_or(Error::Malformed)?;
        let data = self.input.get(self.pos..end).ok_or(Error::Malformed)?;
        self.pos = end;
        Ok(data)
    }

    fn byte(&mut self) -> Result<u8, Error> {
        Ok(self.take(1)?[0])
    }

    fn number(&mut self, width: usize) -> Result<usize, Error> {
        Ok(self
            .take(width)?
            .iter()
            .fold(0, |v, &b| (v << 8) | b as usize))
    }

    fn term(&mut self, depth: usize) -> Result<Term<'a>, Error> {
        if self.remaining == 0 || depth > MAX_DEPTH {
            return Err(Error::Limit);
        }
        self.remaining -= 1;
        let pos = self.pos;
        let tag = self.byte()?;
        let size = match tag {
            100 | 115 | 118 | 119 => {
                let len = self.number(if matches!(tag, 100 | 118) { 2 } else { 1 })?;
                let text = self.take(len)?;
                let chars = if tag >= 118 {
                    std::str::from_utf8(text)
                        .map_err(|_| Error::Malformed)?
                        .chars()
                        .count()
                } else {
                    len
                };
                if chars > 255 {
                    return Err(Error::Malformed);
                }
                return Ok(Term::Atom(pos, text));
            }
            106 => return Ok(Term::List(vec![])),
            104 | 105 | 108 => {
                let count = self.number(if tag == 104 { 1 } else { 4 })?;
                if count > self.remaining {
                    return Err(Error::Limit);
                }
                let mut items = vec![];
                for _ in 0..count {
                    items.push(self.term(depth + 1)?);
                }
                if tag == 108 {
                    if self.byte()? != 106 {
                        return Err(Error::Unsupported);
                    }
                    return Ok(Term::List(items));
                }
                return Ok(Term::Tuple(items));
            }
            88 | 103 => {
                if !matches!(self.term(depth + 1)?, Term::Atom(..)) {
                    return Err(Error::Malformed);
                }
                if tag == 88 { 12 } else { 9 }
            }
            97 => 1,
            98 => 4,
            107 => self.number(2)?,
            109 => self.number(4)?,
            110 | 111 => {
                let len = self.number(if tag == 110 { 1 } else { 4 })?;
                if self.byte()? > 1 {
                    return Err(Error::Malformed);
                }
                len
            }
            _ => return Err(Error::Unsupported),
        };
        self.take(size)?;
        Ok(Term::Opaque)
    }
}
