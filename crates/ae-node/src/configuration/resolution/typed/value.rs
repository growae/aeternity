use super::*;
use ae_vm_fate::{
    Limits, diagnostic,
    maps::{Traversal, order::binary_indices},
};
use std::{borrow::Cow, cmp::Ordering};

#[derive(Default)]
pub(super) struct Work {
    nodes: usize,
    bytes: usize,
}
impl Work {
    pub(super) fn charge(&mut self, nodes: usize, bytes: usize) -> Result<(), Error> {
        self.nodes = self
            .nodes
            .checked_add(nodes)
            .filter(|n| *n <= MAX_NODES)
            .ok_or(Error::Limit)?;
        self.bytes = self
            .bytes
            .checked_add(bytes)
            .filter(|n| *n <= MAX_BYTES)
            .ok_or(Error::Limit)?;
        Ok(())
    }
    pub(super) fn visit(&mut self, depth: usize) -> Result<(), Error> {
        if depth > MAX_DEPTH {
            return Err(Error::Limit);
        }
        self.charge(1, 0)
    }
    pub(super) fn append(&mut self, out: &mut Vec<u8>, bytes: &[u8]) -> Result<(), Error> {
        self.charge(0, bytes.len())?;
        out.extend_from_slice(bytes);
        Ok(())
    }
    fn inspect(&mut self, term: &Term, depth: usize) -> Result<(), Error> {
        self.visit(depth)?;
        match term {
            Term::Atom(s) => self.charge(0, s.len()),
            Term::Integer(v) => self.charge(
                0,
                usize::try_from(v.bits().div_ceil(8)).map_err(|_| Error::Limit)?,
            ),
            Term::Float(bits) => {
                if !f64::from_bits(*bits).is_finite() {
                    return Err(Error::Setup("nonfinite number"));
                }
                self.charge(0, 8)
            }
            Term::Bits { bytes, length } => {
                if bytes.len() != length.div_ceil(8) {
                    return Err(Error::Setup("bitstring layout"));
                }
                self.charge(0, bytes.len())
            }
            Term::List(rows) | Term::Tuple(rows) => {
                for term in rows {
                    self.inspect(term, depth + 1)?
                }
                Ok(())
            }
            Term::Improper(rows, tail) => {
                for term in rows {
                    self.inspect(term, depth + 1)?
                }
                self.inspect(tail, depth + 1)
            }
            Term::Map(rows) => {
                for (key, value) in rows {
                    self.inspect(key, depth + 1)?;
                    self.inspect(value, depth + 1)?
                }
                Ok(())
            }
            Term::ExternalFun {
                module, function, ..
            } => self.charge(0, module.len() + function.len()),
        }
    }
    pub(super) fn copy(&mut self, term: &Term, depth: usize) -> Result<Term, Error> {
        self.inspect(term, depth)?;
        Ok(term.clone())
    }
    pub(super) fn equal(&mut self, a: &Term, b: &Term, depth: usize) -> Result<bool, Error> {
        self.visit(depth)?;
        match (a, b) {
            (Term::Tuple(a), Term::Tuple(b)) | (Term::List(a), Term::List(b)) => {
                if a.len() != b.len() {
                    return Ok(false);
                }
                for (a, b) in a.iter().zip(b) {
                    if !self.equal(a, b, depth + 1)? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            (Term::Improper(a, x), Term::Improper(b, y)) => {
                if a.len() != b.len() {
                    return Ok(false);
                }
                for (a, b) in a.iter().zip(b) {
                    if !self.equal(a, b, depth + 1)? {
                        return Ok(false);
                    }
                }
                self.equal(x, y, depth + 1)
            }
            (Term::Map(a), Term::Map(b)) => {
                if a.len() != b.len() {
                    return Ok(false);
                }
                self.charge(b.len(), b.len())?;
                let mut used = vec![false; b.len()];
                for (key, value) in a {
                    let mut found = None;
                    for (index, (other, other_value)) in b.iter().enumerate() {
                        self.charge(1, 0)?;
                        if !used[index]
                            && self.equal(key, other, depth + 1)?
                            && self.equal(value, other_value, depth + 1)?
                        {
                            found = Some(index);
                            break;
                        }
                    }
                    let Some(index) = found else { return Ok(false) };
                    used[index] = true;
                }
                Ok(true)
            }
            _ => {
                let bytes = match (a, b) {
                    (Term::Atom(a), Term::Atom(b)) => a.len().min(b.len()),
                    (Term::Bits { bytes: a, .. }, Term::Bits { bytes: b, .. }) => {
                        a.len().min(b.len())
                    }
                    (Term::Integer(a), Term::Integer(b)) => {
                        usize::try_from(a.bits().min(b.bits()).div_ceil(8))
                            .map_err(|_| Error::Limit)?
                    }
                    _ => 0,
                };
                self.charge(0, bytes)?;
                Ok(a == b)
            }
        }
    }
}
pub(super) fn atoms<'a>(
    term: &'a Term,
    out: &mut BTreeSet<&'a str>,
    work: &mut Work,
    depth: usize,
) -> Result<(), Error> {
    work.visit(depth)?;
    match term {
        Term::Atom(s) => {
            out.insert(s);
        }
        Term::ExternalFun {
            module, function, ..
        } => {
            out.insert(module);
            out.insert(function);
        }
        Term::List(rows) | Term::Tuple(rows) => {
            for term in rows {
                atoms(term, out, work, depth + 1)?
            }
        }
        Term::Improper(rows, tail) => {
            for term in rows {
                atoms(term, out, work, depth + 1)?
            }
            atoms(tail, out, work, depth + 1)?;
        }
        Term::Map(rows) => {
            for (key, value) in rows {
                atoms(key, out, work, depth + 1)?;
                atoms(value, out, work, depth + 1)?;
            }
        }
        _ => (),
    }
    Ok(())
}
pub(super) fn binary(bytes: Vec<u8>) -> Term {
    Term::Bits {
        length: bytes.len() * 8,
        bytes,
    }
}
pub(super) fn charlist(bytes: &[u8]) -> Term {
    Term::List(bytes.iter().map(|b| Term::Integer((*b).into())).collect())
}
pub(super) fn byte_string(rows: &[Term]) -> bool {
    rows.iter().all(|term| match term {
        Term::Integer(value) => value.to_u8().is_some(),
        Term::Float(bits) => (0.0..=255.0).contains(&f64::from_bits(*bits)),
        _ => false,
    })
}
pub(super) fn getter(term: &Term) -> Result<Value, Error> {
    match term {
        Term::Integer(value) => value
            .to_string()
            .parse::<serde_json::Number>()
            .map(Value::Number)
            .map_err(|_| Error::Encoding),
        Term::Float(bits) => serde_json::Number::from_f64(f64::from_bits(*bits))
            .map(Value::Number)
            .ok_or(Error::Encoding),
        Term::Bits { bytes, length } if length.is_multiple_of(8) => {
            String::from_utf8(bytes.clone())
                .map(Value::String)
                .map_err(|_| Error::Encoding)
        }
        _ => Err(Error::Setup("listener getter requires a number or binary")),
    }
}
pub(super) fn from_json(value: &Value, work: &mut Work, depth: usize) -> Result<Term, Error> {
    work.visit(depth)?;
    Ok(match value {
        Value::Null => Term::Atom("null".into()),
        Value::Bool(value) => Term::Atom(value.to_string()),
        Value::String(value) => {
            work.charge(0, value.len())?;
            binary(value.as_bytes().to_vec())
        }
        Value::Number(number) => {
            work.charge(0, number.as_str().len())?;
            if number.as_str().contains(['.', 'e', 'E']) {
                Term::Float(
                    number
                        .as_f64()
                        .filter(|v| v.is_finite())
                        .ok_or(Error::Setup("nonfinite number"))?
                        .to_bits(),
                )
            } else {
                Term::Integer(number.as_str().parse().map_err(|_| Error::Encoding)?)
            }
        }
        Value::Array(rows) => Term::List(
            rows.iter()
                .map(|v| from_json(v, work, depth + 1))
                .collect::<Result<_, _>>()?,
        ),
        Value::Object(rows) => {
            let mut result = Vec::with_capacity(rows.len());
            for (key, value) in rows {
                work.charge(1, key.len())?;
                result.push((
                    binary(key.as_bytes().to_vec()),
                    from_json(value, work, depth + 1)?,
                ));
            }
            Term::Map(result)
        }
    })
}
pub(super) fn iolist(
    term: &Term,
    out: &mut Vec<u8>,
    work: &mut Work,
    depth: usize,
) -> Result<bool, Error> {
    work.visit(depth)?;
    match term {
        Term::Bits { bytes, length } if length.is_multiple_of(8) => {
            work.append(out, bytes)?;
            Ok(true)
        }
        Term::List(rows) | Term::Improper(rows, _) => {
            for item in rows {
                if let Some(byte) = item.integer().and_then(ToPrimitive::to_u8) {
                    work.append(out, &[byte])?
                } else if !iolist(item, out, work, depth + 1)? {
                    return Ok(false);
                }
            }
            match term {
                Term::Improper(_, tail) if tail.binary().is_none() => Ok(false),
                Term::Improper(_, tail) => iolist(tail, out, work, depth + 1),
                _ => Ok(true),
            }
        }
        _ => Ok(false),
    }
}
pub(super) fn stringify(term: &Term, work: &mut Work) -> Result<Vec<u8>, Error> {
    work.inspect(term, 0)?;
    let mut result = Vec::new();
    if iolist(term, &mut result, work, 0)? {
        return Ok(result);
    }
    result.clear();
    write(term, &mut result, work, 0)?;
    Ok(result)
}
fn leaf(term: diagnostic::Term<'_>, out: &mut Vec<u8>, work: &mut Work) -> Result<(), Error> {
    let (bytes, _) = diagnostic::format(
        &term,
        diagnostic::Style::Write,
        -1,
        0,
        Limits {
            max_nodes: MAX_NODES.saturating_sub(work.nodes),
            max_bytes: MAX_BYTES.saturating_sub(work.bytes),
            max_depth: MAX_DEPTH,
        },
    )
    .map_err(|_| Error::Limit)?;
    work.append(out, &bytes)
}
fn write(term: &Term, out: &mut Vec<u8>, work: &mut Work, depth: usize) -> Result<(), Error> {
    work.visit(depth)?;
    match term {
        Term::Atom(atom) => leaf(diagnostic::Term::Atom(Cow::Borrowed(atom)), out, work),
        Term::Integer(value) => leaf(diagnostic::Term::Integer(Cow::Borrowed(value)), out, work),
        Term::Float(bits) => leaf(diagnostic::Term::FloatBits(*bits), out, work),
        Term::Bits { bytes, length } if length.is_multiple_of(8) => {
            leaf(diagnostic::Term::Binary(Cow::Borrowed(bytes)), out, work)
        }
        Term::Bits { bytes, length } => {
            work.append(out, b"<<")?;
            for (i, byte) in bytes.iter().enumerate() {
                if i > 0 {
                    work.append(out, b",")?
                }
                let tail = i + 1 == bytes.len();
                let value = if tail {
                    byte >> (8 - length % 8)
                } else {
                    *byte
                };
                work.append(out, value.to_string().as_bytes())?;
                if tail {
                    work.append(out, format!(":{}", length % 8).as_bytes())?
                }
            }
            work.append(out, b">>")
        }
        Term::List(rows) | Term::Tuple(rows) | Term::Improper(rows, _) => {
            let tuple = matches!(term, Term::Tuple(_));
            work.append(out, if tuple { b"{" } else { b"[" })?;
            for (i, item) in rows.iter().enumerate() {
                if i > 0 {
                    work.append(out, b",")?
                }
                write(item, out, work, depth + 1)?;
            }
            if let Term::Improper(_, tail) = term {
                work.append(out, b"|")?;
                write(tail, out, work, depth + 1)?
            }
            work.append(out, if tuple { b"}" } else { b"]" })
        }
        Term::Map(rows) => {
            let order = map_order(rows, Traversal::Fold, work)?;
            work.append(out, b"#{")?;
            for (i, index) in order.into_iter().enumerate() {
                if i > 0 {
                    work.append(out, b",")?
                }
                write(&rows[index].0, out, work, depth + 1)?;
                work.append(out, b" => ")?;
                write(&rows[index].1, out, work, depth + 1)?;
            }
            work.append(out, b"}")
        }
        Term::ExternalFun {
            module,
            function,
            arity,
        } => {
            work.append(out, b"fun ")?;
            leaf(diagnostic::Term::Atom(Cow::Borrowed(module)), out, work)?;
            work.append(out, b":")?;
            leaf(diagnostic::Term::Atom(Cow::Borrowed(function)), out, work)?;
            work.append(out, format!("/{arity}").as_bytes())
        }
    }
}

// The reusable native map implementation has complete binary-key ordering.
// Other large maps depend on atom indices and runtime hashing profiles which
// a static operator snapshot does not supply. That is an explicit extension
// boundary, not a guessed Rust insertion/sorted order.
pub(super) fn map_order(
    rows: &[(Term, Term)],
    traversal: Traversal,
    work: &mut Work,
) -> Result<Vec<usize>, Error> {
    work.charge(
        rows.len(),
        rows.len().saturating_mul(std::mem::size_of::<usize>()),
    )?;
    if let Some(keys) = rows
        .iter()
        .map(|(key, _)| key.binary())
        .collect::<Option<Vec<_>>>()
    {
        let bytes = keys.iter().try_fold(0usize, |sum, key| {
            sum.checked_add(key.len()).ok_or(Error::Limit)
        })?;
        work.charge(0, bytes)?;
        return binary_indices(
            &keys,
            traversal,
            Limits {
                max_nodes: MAX_NODES,
                max_bytes: MAX_BYTES,
                max_depth: MAX_DEPTH,
            },
        )
        .map_err(|_| Error::Limit);
    }
    if rows.len() > 32 {
        return Err(Error::UnsupportedExpansion(
            "typed map runtime hash profile",
        ));
    }
    let mut order: Vec<usize> = Vec::with_capacity(rows.len());
    // Bounded insertion sorting permits comparison failures to propagate.
    for index in 0..rows.len() {
        let mut at = order.len();
        while at > 0 && compare(&rows[index].0, &rows[order[at - 1]].0, work, 0)? == Ordering::Less
        {
            at -= 1
        }
        order.insert(at, index);
    }
    Ok(order)
}
fn rank(term: &Term) -> u8 {
    match term {
        Term::Integer(_) => 0,
        Term::Float(_) => 1,
        Term::Atom(_) => 2,
        Term::ExternalFun { .. } => 3,
        Term::Tuple(_) => 4,
        Term::Map(_) => 5,
        Term::List(rows) if rows.is_empty() => 6,
        Term::List(_) | Term::Improper(_, _) => 7,
        Term::Bits { .. } => 8,
    }
}
fn compare(a: &Term, b: &Term, work: &mut Work, depth: usize) -> Result<Ordering, Error> {
    work.visit(depth)?;
    // Exact map-key ordering separates integer and float types, recursively.
    let order = rank(a).cmp(&rank(b));
    if order != Ordering::Equal {
        return Ok(order);
    }
    Ok(match (a, b) {
        (Term::Integer(a), Term::Integer(b)) => a.cmp(b),
        (Term::Float(a), Term::Float(b)) => f64::from_bits(*a)
            .partial_cmp(&f64::from_bits(*b))
            .ok_or(Error::Setup("nonfinite map key"))?,
        (Term::Atom(a), Term::Atom(b)) => a.cmp(b),
        (
            Term::Bits {
                bytes: a,
                length: x,
            },
            Term::Bits {
                bytes: b,
                length: y,
            },
        ) => a.cmp(b).then_with(|| x.cmp(y)),
        (
            Term::ExternalFun {
                module: a,
                function: b,
                arity: c,
            },
            Term::ExternalFun {
                module: x,
                function: y,
                arity: z,
            },
        ) => a.cmp(x).then_with(|| b.cmp(y)).then_with(|| c.cmp(z)),
        (Term::Tuple(a), Term::Tuple(b)) => {
            let order = a.len().cmp(&b.len());
            if order != Ordering::Equal {
                order
            } else {
                sequence(a, b, work, depth + 1)?
            }
        }
        (Term::List(a), Term::List(b)) => sequence(a, b, work, depth + 1)?,
        (Term::Map(a), Term::Map(b)) => {
            let order = a.len().cmp(&b.len());
            if order != Ordering::Equal {
                return Ok(order);
            }
            let ai = map_order(a, Traversal::TermSorted, work)?;
            let bi = map_order(b, Traversal::TermSorted, work)?;
            for (&i, &j) in ai.iter().zip(&bi) {
                let order = compare(&a[i].0, &b[j].0, work, depth + 1)?;
                if order != Ordering::Equal {
                    return Ok(order);
                }
            }
            for (&i, &j) in ai.iter().zip(&bi) {
                let order = compare(&a[i].1, &b[j].1, work, depth + 1)?;
                if order != Ordering::Equal {
                    return Ok(order);
                }
            }
            Ordering::Equal
        }
        (Term::Improper(_, _), _) | (_, Term::Improper(_, _)) => list_order(a, b, work, depth + 1)?,
        _ => return Err(Error::Setup("map key comparison")),
    })
}
fn sequence(a: &[Term], b: &[Term], work: &mut Work, depth: usize) -> Result<Ordering, Error> {
    for (a, b) in a.iter().zip(b) {
        let order = compare(a, b, work, depth)?;
        if order != Ordering::Equal {
            return Ok(order);
        }
    }
    Ok(a.len().cmp(&b.len()))
}

fn list_order(a: &Term, b: &Term, work: &mut Work, depth: usize) -> Result<Ordering, Error> {
    fn parts(term: &Term) -> (&[Term], Option<&Term>) {
        match term {
            Term::List(rows) => (rows, None),
            Term::Improper(rows, tail) => (rows, Some(tail)),
            _ => unreachable!("list rank"),
        }
    }
    let (a, at) = parts(a);
    let (b, bt) = parts(b);
    let n = a.len().min(b.len());
    for (a, b) in a[..n].iter().zip(&b[..n]) {
        let result = compare(a, b, work, depth)?;
        if result != Ordering::Equal {
            return Ok(result);
        }
    }
    fn remainder(
        rows: &[Term],
        tail: Option<&Term>,
        work: &mut Work,
        depth: usize,
    ) -> Result<Term, Error> {
        if rows.is_empty() {
            return tail.map_or_else(|| Ok(Term::List(Vec::new())), |v| work.copy(v, depth));
        }
        let rows = rows
            .iter()
            .map(|v| work.copy(v, depth))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(match tail {
            None => Term::List(rows),
            Some(tail) => Term::Improper(rows, Box::new(work.copy(tail, depth)?)),
        })
    }
    let a = remainder(&a[n..], at, work, depth)?;
    let b = remainder(&b[n..], bt, work, depth)?;
    compare(&a, &b, work, depth + 1)
}
// A literal map can be retained without invoking an order-dependent operation.
// Float byte-lists are excluded because setup_lib:is_string accepts them but
// the following native iolist_to_binary raises badarg.
pub(super) fn inert(term: &Term) -> bool {
    match term {
        Term::Tuple(rows) if matches!(rows.as_slice(), [tag, text] if matches!(tag.atom(), Some("$value" | "$string" | "$binary")) && super::dollar_prefix(text)) => {
            false
        }
        Term::Bits { bytes, length } if length.is_multiple_of(8) => !bytes.contains(&b'$'),
        Term::List(rows) if byte_string(rows) => rows.iter().all(|v| {
            v.integer()
                .and_then(ToPrimitive::to_u8)
                .is_some_and(|b| b != b'$')
        }),
        Term::List(rows) | Term::Tuple(rows) => rows.iter().all(inert),
        Term::Map(rows) => rows.iter().all(|(k, v)| inert(k) && inert(v)),
        _ => true,
    }
}

#[cfg(test)]
pub(super) fn literal(term: &Term) -> Result<String, Error> {
    let mut work = Work::default();
    work.inspect(term, 0)?;
    let mut out = Vec::new();
    write(term, &mut out, &mut work, 0)?;
    String::from_utf8(out).map_err(|_| Error::Encoding)
}
