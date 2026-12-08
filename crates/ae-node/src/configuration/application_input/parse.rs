use super::{Error, Term};
use crate::configuration::{MAX_BYTES, MAX_DEPTH, MAX_NODES, MAX_NUMBER};
use num_bigint::BigInt;
use num_traits::{One, ToPrimitive};

#[derive(Clone, Default)]
pub(super) struct Budget {
    nodes: usize,
    bytes: usize,
}
impl Budget {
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
    pub(super) fn equal(&mut self, a: &Term, b: &Term) -> Result<bool, Error> {
        self.charge(1, 0)?;
        match (a, b) {
            (Term::List(a), Term::List(b)) | (Term::Tuple(a), Term::Tuple(b)) => {
                if a.len() != b.len() {
                    return Ok(false);
                }
                for (a, b) in a.iter().zip(b) {
                    if !self.equal(a, b)? {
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
                    if !self.equal(a, b)? {
                        return Ok(false);
                    }
                }
                self.equal(x, y)
            }
            (Term::Map(a), Term::Map(b)) => {
                if a.len() != b.len() {
                    return Ok(false);
                }
                let mut used = vec![false; b.len()];
                for (key, value) in a {
                    let mut found = None;
                    for (i, (other, other_value)) in b.iter().enumerate() {
                        self.charge(1, 0)?;
                        if !used[i] && self.equal(key, other)? && self.equal(value, other_value)? {
                            found = Some(i);
                            break;
                        }
                    }
                    let Some(i) = found else {
                        return Ok(false);
                    };
                    used[i] = true;
                }
                Ok(true)
            }
            (Term::Atom(a), Term::Atom(b)) => {
                self.charge(0, a.len().min(b.len()))?;
                Ok(a == b)
            }
            (Term::Integer(a), Term::Integer(b)) => {
                self.charge(0, (a.bits().min(b.bits()) / 8 + 1) as usize)?;
                Ok(a == b)
            }
            (
                Term::Bits {
                    bytes: a,
                    length: x,
                },
                Term::Bits {
                    bytes: b,
                    length: y,
                },
            ) => {
                self.charge(0, a.len().min(b.len()))?;
                Ok(x == y && a == b)
            }
            _ => Ok(a == b),
        }
    }
}
pub(super) fn parse(text: &str, budget: &mut Budget) -> Result<Term, Error> {
    let mut p = Parser {
        text,
        at: 0,
        budget,
    };
    let value = p.term(0)?;
    p.expect(".")?;
    p.trailing_space();
    if p.at != text.len() {
        return Err(p.error());
    }
    Ok(value)
}
pub(super) fn argument(text: &str, budget: &mut Budget) -> Result<Term, Error> {
    // make_term appends a dot token after scanning the complete argument. A
    // trailing comment cannot consume that virtual token.
    let mut p = Parser {
        text,
        at: 0,
        budget,
    };
    let value = p.term(0)?;
    p.space();
    if p.at != text.len() {
        return Err(p.error());
    }
    Ok(value)
}
struct Parser<'a, 'b> {
    text: &'a str,
    at: usize,
    budget: &'b mut Budget,
}
fn lower(c: char) -> bool {
    c.is_ascii_lowercase() || ('ß'..='ÿ').contains(&c) && c != '÷'
}
fn letter(c: char) -> bool {
    lower(c) || c.is_ascii_uppercase() || ('À'..='Þ').contains(&c) && c != '×'
}
fn reserved(s: &str) -> bool {
    matches!(
        s,
        "after"
            | "begin"
            | "case"
            | "try"
            | "cond"
            | "catch"
            | "andalso"
            | "orelse"
            | "end"
            | "fun"
            | "if"
            | "let"
            | "of"
            | "receive"
            | "when"
            | "bnot"
            | "not"
            | "div"
            | "rem"
            | "band"
            | "and"
            | "bor"
            | "bxor"
            | "bsl"
            | "bsr"
            | "or"
            | "xor"
    )
}
impl Parser<'_, '_> {
    fn error(&self) -> Error {
        Error::Syntax { offset: self.at }
    }
    fn peek(&self) -> Option<char> {
        self.text[self.at..].chars().next()
    }
    fn next(&mut self) -> Option<char> {
        let c = self.peek()?;
        self.at += c.len_utf8();
        Some(c)
    }
    fn space(&mut self) {
        loop {
            while self
                .peek()
                .is_some_and(|c| c <= ' ' || ('\u{80}'..='\u{a0}').contains(&c))
            {
                self.next();
            }
            if self.peek() != Some('%') {
                break;
            }
            while self.next().is_some_and(|c| c != '\n') {}
        }
    }
    fn trailing_space(&mut self) {
        loop {
            while self.peek().is_some_and(|c| c <= ' ') {
                self.next();
            }
            if self.peek() != Some('%') {
                break;
            }
            while self.next().is_some_and(|c| c != '\n') {}
        }
    }
    fn eat(&mut self, s: &str) -> bool {
        self.space();
        if self.text[self.at..].starts_with(s) {
            self.at += s.len();
            true
        } else {
            false
        }
    }
    fn expect(&mut self, s: &str) -> Result<(), Error> {
        if self.eat(s) {
            Ok(())
        } else {
            Err(self.error())
        }
    }
    fn atom(&mut self, allow_fun: bool) -> Result<String, Error> {
        self.space();
        let quoted = self.peek() == Some('\'');
        let s = if quoted {
            self.quoted('\'')?
        } else {
            let begin = self.at;
            if !self.peek().is_some_and(lower) {
                return Err(self.error());
            }
            self.next();
            while self
                .peek()
                .is_some_and(|c| letter(c) || c.is_ascii_digit() || matches!(c, '_' | '@'))
            {
                self.next();
            }
            self.text[begin..self.at].to_owned()
        };
        if !quoted && reserved(&s) && !(allow_fun && s == "fun") {
            return Err(self.error());
        }
        if s.chars().count() > 255 {
            return Err(Error::Limit);
        }
        self.budget.charge(0, s.len())?;
        Ok(s)
    }
    fn unicode(&self, c: char) -> Result<char, Error> {
        if matches!(c, '\u{fffe}' | '\u{ffff}') {
            Err(self.error())
        } else {
            Ok(c)
        }
    }
    fn quoted(&mut self, delimiter: char) -> Result<String, Error> {
        if self.next() != Some(delimiter) {
            return Err(self.error());
        }
        let mut s = String::new();
        loop {
            match self.next() {
                Some(c) if c == delimiter => return Ok(s),
                Some('\\') => s.push(self.escape()?),
                Some(c) => s.push(self.unicode(c)?),
                None => return Err(self.error()),
            }
            if s.len() > MAX_BYTES {
                return Err(Error::Limit);
            }
        }
    }
    fn escape(&mut self) -> Result<char, Error> {
        let c = self.next().ok_or_else(|| self.error())?;
        let value = match c {
            'n' => '\n',
            'r' => '\r',
            't' => '\t',
            'v' => '\u{b}',
            'b' => '\u{8}',
            'f' => '\u{c}',
            'e' => '\u{1b}',
            's' => ' ',
            'd' => '\u{7f}',
            '^' => {
                let c = self.next().ok_or_else(|| self.error())?;
                match c {
                    '?' => '\u{7f}',
                    '@'..='_' | 'a'..='z' => char::from_u32(c as u32 & 31).unwrap(),
                    _ => return Err(self.error()),
                }
            }
            'x' => {
                let braced = self.peek() == Some('{');
                if braced {
                    self.next();
                }
                let mut value = 0u32;
                let mut n = 0;
                while self.peek().is_some_and(|c| c.is_ascii_hexdigit()) && (braced || n < 2) {
                    value = value
                        .checked_mul(16)
                        .and_then(|v| v.checked_add(self.next()?.to_digit(16)?))
                        .ok_or(Error::Limit)?;
                    n += 1;
                }
                if n == 0 || (!braced && n != 2) || (braced && self.next() != Some('}')) {
                    return Err(self.error());
                }
                char::from_u32(value).ok_or_else(|| self.error())?
            }
            '0'..='7' => {
                let mut value = c.to_digit(8).unwrap();
                for _ in 0..2 {
                    if let Some(v) = self.peek().and_then(|c| c.to_digit(8)) {
                        self.next();
                        value = value * 8 + v;
                    } else {
                        break;
                    }
                }
                char::from_u32(value).ok_or_else(|| self.error())?
            }
            other => other,
        };
        self.unicode(value)
    }
    fn term(&mut self, depth: usize) -> Result<Term, Error> {
        self.tagged(depth).map(|(term, _)| term)
    }
    fn tagged(&mut self, depth: usize) -> Result<(Term, bool), Error> {
        if depth >= MAX_DEPTH {
            return Err(Error::Limit);
        }
        self.space();
        if self.eat("(") {
            self.budget.charge(1, 0)?;
            let value = self.tagged(depth + 1)?;
            self.expect(")")?;
            return Ok(value);
        }
        let string = self.peek() == Some('"');
        Ok((self.ungrouped(depth)?, string))
    }
    fn ungrouped(&mut self, depth: usize) -> Result<Term, Error> {
        if depth >= MAX_DEPTH {
            return Err(Error::Limit);
        }
        self.space();
        self.budget.charge(1, 0)?;
        if self.eat("#{") {
            return self.map(depth + 1);
        }
        if self.eat("<<") {
            return self.bits(depth + 1);
        }
        if self.eat("{") {
            return Ok(Term::Tuple(self.sequence("}", depth + 1)?));
        }
        if self.eat("[") {
            let mut values = Vec::new();
            if self.eat("]") {
                return Ok(Term::List(values));
            }
            loop {
                values.push(self.term(depth + 1)?);
                if self.eat("]") {
                    return Ok(Term::List(values));
                }
                if self.eat("|") {
                    let tail = self.term(depth + 1)?;
                    self.expect("]")?;
                    return Ok(match tail {
                        Term::List(mut tail) => {
                            values.append(&mut tail);
                            Term::List(values)
                        }
                        Term::Improper(mut tail, end) => {
                            values.append(&mut tail);
                            Term::Improper(values, end)
                        }
                        tail => Term::Improper(values, Box::new(tail)),
                    });
                }
                self.expect(",")?;
            }
        }
        match self.peek() {
            Some('"') => {
                let mut values = Vec::new();
                while self.peek() == Some('"') {
                    let s = self.quoted('"')?;
                    self.budget.charge(s.chars().count(), s.len())?;
                    values.extend(s.chars().map(|c| Term::Integer(BigInt::from(c as u32))));
                    self.space();
                }
                Ok(Term::List(values))
            }
            Some('$') => {
                self.next();
                let c = match self.next() {
                    Some('\\') => self.escape()?,
                    Some(c) => c,
                    None => return Err(self.error()),
                };
                Ok(Term::Integer(BigInt::from(self.unicode(c)? as u32)))
            }
            Some(c) if c.is_ascii_digit() || c == '+' || c == '-' => self.number(),
            Some('\'') => self.atom(false).map(Term::Atom),
            Some(c) if lower(c) => {
                let name = self.atom(true)?;
                if name != "fun" {
                    if reserved(&name) {
                        return Err(self.error());
                    }
                    return Ok(Term::Atom(name));
                }
                let module = self.atom(false)?;
                self.expect(":")?;
                let function = self.atom(false)?;
                self.expect("/")?;
                self.space();
                if !self.peek().is_some_and(|c| c.is_ascii_digit()) {
                    return Err(self.error());
                }
                let arity = self
                    .number()?
                    .integer()
                    .and_then(ToPrimitive::to_u8)
                    .ok_or_else(|| self.error())?;
                Ok(Term::ExternalFun {
                    module,
                    function,
                    arity,
                })
            }
            _ => Err(self.error()),
        }
    }
    fn sequence(&mut self, end: &str, depth: usize) -> Result<Vec<Term>, Error> {
        let mut values = Vec::new();
        if self.eat(end) {
            return Ok(values);
        }
        loop {
            values.push(self.term(depth)?);
            if self.eat(end) {
                return Ok(values);
            }
            self.expect(",")?;
        }
    }
    fn digits(&mut self, base: u32) -> Result<String, Error> {
        let mut result = String::new();
        let mut digit = false;
        loop {
            if self
                .peek()
                .is_some_and(|c| c.is_ascii() && c.is_digit(base))
            {
                result.push(self.next().unwrap());
                digit = true;
            } else if self.peek() == Some('_') {
                if !digit {
                    return Err(self.error());
                }
                self.next();
                digit = false;
            } else {
                break;
            }
            if result.len() > MAX_NUMBER {
                return Err(Error::Limit);
            }
        }
        if !digit {
            return Err(self.error());
        }
        Ok(result)
    }
    fn number(&mut self) -> Result<Term, Error> {
        self.space();
        let negative = self.eat("-");
        if !negative {
            self.eat("+");
        }
        self.space();
        if self.peek() == Some('$') {
            self.next();
            let c = match self.next() {
                Some('\\') => self.escape()?,
                Some(c) => c,
                None => return Err(self.error()),
            };
            let n = BigInt::from(self.unicode(c)? as u32);
            return Ok(Term::Integer(if negative { -n } else { n }));
        }
        let mut text = self.digits(10)?;
        if self.peek() == Some('#') {
            self.next();
            let base = text
                .parse::<u32>()
                .ok()
                .filter(|b| (2..=36).contains(b))
                .ok_or_else(|| self.error())?;
            text = self.digits(base)?;
            self.budget.charge(0, text.len())?;
            let n = BigInt::parse_bytes(text.as_bytes(), base).ok_or_else(|| self.error())?;
            return Ok(Term::Integer(if negative { -n } else { n }));
        }
        let floating = self.peek() == Some('.')
            && self.text[self.at + 1..]
                .chars()
                .next()
                .is_some_and(|c| c.is_ascii_digit());
        if floating {
            self.next();
            text.push('.');
            text.push_str(&self.digits(10)?);
            if self.peek().is_some_and(|c| c == 'e' || c == 'E') {
                text.push(self.next().unwrap());
                if self.peek().is_some_and(|c| c == '+' || c == '-') {
                    text.push(self.next().unwrap());
                }
                text.push_str(&self.digits(10)?);
            }
        }
        if text.len() > MAX_NUMBER {
            return Err(Error::Limit);
        }
        self.budget.charge(0, text.len())?;
        if floating {
            let f = text
                .parse::<f64>()
                .ok()
                .filter(|f| f.is_finite())
                .ok_or_else(|| self.error())?;
            Ok(Term::Float((if negative { -f } else { f }).to_bits()))
        } else {
            let n = BigInt::parse_bytes(text.as_bytes(), 10).ok_or_else(|| self.error())?;
            Ok(Term::Integer(if negative { -n } else { n }))
        }
    }
    fn map(&mut self, depth: usize) -> Result<Term, Error> {
        let mut entries: Vec<(Term, Term)> = Vec::new();
        if self.eat("}") {
            return Ok(Term::Map(entries));
        }
        loop {
            let key = self.term(depth)?;
            self.expect("=>")?;
            let value = self.term(depth)?;
            let mut found = None;
            for (i, (old, _)) in entries.iter().enumerate() {
                if self.budget.equal(old, &key)? {
                    found = Some(i);
                    break;
                }
            }
            if let Some(i) = found {
                entries[i].1 = value;
            } else {
                entries.push((key, value));
            }
            if self.eat("}") {
                return Ok(Term::Map(entries));
            }
            self.expect(",")?;
        }
    }
    fn bits(&mut self, depth: usize) -> Result<Term, Error> {
        let mut bytes = Vec::new();
        let mut length = 0usize;
        if self.eat(">>") {
            return Ok(Term::Bits { bytes, length });
        }
        loop {
            self.space();
            // Parentheses preserve the string AST tag. A list with the same
            // integers is not a literal string segment in native eval_bits.
            let (value, string) = self.tagged(depth)?;
            let size = if self.eat(":") {
                self.space();
                // A direct unary sign is not bit_size_expr/expr_max. A
                // grouped static integer is supported without evaluation.
                if self.peek().is_some_and(|c| matches!(c, '+' | '-')) {
                    return Err(self.error());
                }
                Some(
                    self.term(depth)?
                        .integer()
                        .and_then(ToPrimitive::to_usize)
                        .ok_or_else(|| self.error())?,
                )
            } else {
                None
            };
            let kind = if self.eat("/") {
                self.atom(false)?
            } else {
                "integer".into()
            };
            // Explicitly bounded static subset. Other Erlang bit-syntax type,
            // unit, signedness and endian specifiers are not evaluated here.
            if self.peek() == Some('-') {
                return Err(Error::Unsupported("bit syntax specifiers"));
            }
            if !matches!(
                kind.as_str(),
                "integer" | "utf8" | "binary" | "bytes" | "bitstring" | "bits"
            ) {
                return Err(Error::Unsupported("bit syntax type"));
            }
            if kind == "utf8" && size.is_some() {
                return Err(self.error());
            }
            if string && matches!(kind.as_str(), "binary" | "bytes" | "bitstring" | "bits") {
                return Err(self.error());
            }
            if size.is_some_and(|s| s > MAX_BYTES * 8) {
                return Err(Error::Limit);
            }
            let values = if string {
                value.list().unwrap().to_vec()
            } else {
                vec![value]
            };
            for value in values {
                match kind.as_str() {
                    "integer" => {
                        let n = value.integer().ok_or_else(|| self.error())?;
                        let width = size.unwrap_or(8);
                        if width > MAX_BYTES * 8 {
                            return Err(Error::Limit);
                        }
                        if width != 0 {
                            let modulus = BigInt::one() << width;
                            let n = ((n % &modulus) + &modulus) % &modulus;
                            let (_, raw) = n.to_bytes_be();
                            for offset in (0..width).rev() {
                                let bit = raw
                                    .len()
                                    .checked_sub(offset / 8 + 1)
                                    .is_some_and(|i| (raw[i] >> (offset % 8)) & 1 != 0);
                                self.bit(&mut bytes, &mut length, bit)?;
                            }
                        }
                    }
                    "utf8" if size.is_none() => {
                        let c = value
                            .integer()
                            .and_then(ToPrimitive::to_u32)
                            .and_then(char::from_u32)
                            .ok_or_else(|| self.error())?;
                        let mut raw = [0u8; 4];
                        for b in c.encode_utf8(&mut raw).bytes() {
                            for offset in (0..8).rev() {
                                self.bit(&mut bytes, &mut length, b >> offset & 1 != 0)?;
                            }
                        }
                    }
                    "binary" | "bytes" | "bitstring" | "bits" => {
                        let Term::Bits {
                            bytes: raw,
                            length: available,
                        } = value
                        else {
                            return Err(self.error());
                        };
                        let unit = if matches!(kind.as_str(), "binary" | "bytes") {
                            8
                        } else {
                            1
                        };
                        let width = size
                            .map(|s| s.checked_mul(unit).ok_or(Error::Limit))
                            .transpose()?
                            .unwrap_or(available);
                        if width > available || (unit == 8 && !width.is_multiple_of(8)) {
                            return Err(self.error());
                        }
                        for i in 0..width {
                            self.bit(&mut bytes, &mut length, raw[i / 8] >> (7 - i % 8) & 1 != 0)?;
                        }
                    }
                    _ => return Err(Error::Unsupported("bit syntax type")),
                }
            }
            if self.eat(">>") {
                return Ok(Term::Bits { bytes, length });
            }
            self.expect(",")?;
        }
    }
    fn bit(&mut self, bytes: &mut Vec<u8>, length: &mut usize, set: bool) -> Result<(), Error> {
        if length.is_multiple_of(8) {
            self.budget.charge(0, 1)?;
            bytes.push(0);
        }
        if set {
            let last = bytes.last_mut().unwrap();
            *last |= 1 << (7 - *length % 8);
        }
        *length += 1;
        Ok(())
    }
}
