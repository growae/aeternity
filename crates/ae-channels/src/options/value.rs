// Bounded Rust operational values for cached channel connection options.
// This encoding is local storage, not Erlang ETF or a client wire protocol.
use num_bigint::BigInt;
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    Capacity,
    Malformed,
}
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum Value {
    Atom(String),
    Integer(BigInt),
    Binary(Vec<u8>),
    List(Vec<Value>),
    Tuple(Vec<Value>),
    Map(BTreeMap<Value, Value>),
}
const MAGIC: &[u8] = b"AEO\x01";
const BYTES: usize = 64 << 10;
const ITEMS: usize = 8192;
const DEPTH: usize = 16;
impl Value {
    pub fn atom(name: &str) -> Self {
        Self::Atom(name.into())
    }
    pub fn integer(n: impl Into<BigInt>) -> Self {
        Self::Integer(n.into())
    }
    pub fn text(text: &str) -> Self {
        Self::List(text.chars().map(|c| Self::integer(u32::from(c))).collect())
    }
    pub fn validate(&self) -> Result<(), Error> {
        fn visit(
            value: &Value,
            depth: usize,
            items: &mut usize,
            bytes: &mut usize,
        ) -> Result<(), Error> {
            if depth > DEPTH || *items == 0 {
                return Err(Error::Capacity);
            }
            *items -= 1;
            *bytes = bytes.checked_sub(5).ok_or(Error::Capacity)?;
            let length = match value {
                Value::Atom(s) if s.len() <= 1024 => s.len(),
                Value::Atom(_) => return Err(Error::Capacity),
                Value::Integer(n) if n.bits() <= 4096 * 8 => (n.bits() / 8 + 1) as usize,
                Value::Integer(_) => return Err(Error::Capacity),
                Value::Binary(b) => b.len(),
                Value::List(v) | Value::Tuple(v) => {
                    if v.len() > *items {
                        return Err(Error::Capacity);
                    }
                    for item in v {
                        visit(item, depth + 1, items, bytes)?;
                    }
                    0
                }
                Value::Map(v) => {
                    if v.len() > *items / 2 {
                        return Err(Error::Capacity);
                    }
                    for (key, value) in v {
                        visit(key, depth + 1, items, bytes)?;
                        visit(value, depth + 1, items, bytes)?;
                    }
                    0
                }
            };
            *bytes = bytes.checked_sub(length).ok_or(Error::Capacity)?;
            Ok(())
        }
        let mut items = ITEMS;
        let mut bytes = BYTES - MAGIC.len();
        visit(self, 0, &mut items, &mut bytes)
    }
    pub fn encode(&self) -> Result<Vec<u8>, Error> {
        self.validate()?;
        fn header(out: &mut Vec<u8>, tag: u8, n: usize) {
            out.push(tag);
            out.extend_from_slice(&(n as u32).to_be_bytes());
        }
        fn put(value: &Value, out: &mut Vec<u8>) {
            match value {
                Value::Atom(v) => {
                    header(out, 0, v.len());
                    out.extend_from_slice(v.as_bytes());
                }
                Value::Integer(v) => {
                    let raw = v.to_signed_bytes_be();
                    header(out, 1, raw.len());
                    out.extend_from_slice(&raw);
                }
                Value::Binary(v) => {
                    header(out, 2, v.len());
                    out.extend_from_slice(v);
                }
                Value::List(v) | Value::Tuple(v) => {
                    header(
                        out,
                        if matches!(value, Value::List(_)) {
                            3
                        } else {
                            4
                        },
                        v.len(),
                    );
                    for item in v {
                        put(item, out);
                    }
                }
                Value::Map(v) => {
                    header(out, 5, v.len());
                    for (key, value) in v {
                        put(key, out);
                        put(value, out);
                    }
                }
            }
        }
        let mut raw = MAGIC.to_vec();
        put(self, &mut raw);
        Ok(raw)
    }
    pub fn decode(raw: &[u8]) -> Result<Self, Error> {
        if raw.len() > BYTES {
            return Err(Error::Capacity);
        }
        fn take<'a>(input: &mut &'a [u8], n: usize) -> Result<&'a [u8], Error> {
            let value = input.get(..n).ok_or(Error::Malformed)?;
            *input = &input[n..];
            Ok(value)
        }
        fn get(input: &mut &[u8], depth: usize, items: &mut usize) -> Result<Value, Error> {
            if depth > DEPTH || *items == 0 {
                return Err(Error::Capacity);
            }
            *items -= 1;
            let header = take(input, 5)?;
            let n = u32::from_be_bytes(header[1..].try_into().unwrap()) as usize;
            Ok(match header[0] {
                0 => {
                    if n > 1024 {
                        return Err(Error::Capacity);
                    }
                    Value::Atom(
                        std::str::from_utf8(take(input, n)?)
                            .map_err(|_| Error::Malformed)?
                            .into(),
                    )
                }
                1 => {
                    if n > 4097 {
                        return Err(Error::Capacity);
                    }
                    let raw = take(input, n)?;
                    let value = BigInt::from_signed_bytes_be(raw);
                    if value.bits() > 4096 * 8 || value.to_signed_bytes_be() != raw {
                        return Err(Error::Malformed);
                    }
                    Value::Integer(value)
                }
                2 => Value::Binary(take(input, n)?.to_vec()),
                3 | 4 => {
                    if n > *items {
                        return Err(Error::Capacity);
                    }
                    let values = (0..n)
                        .map(|_| get(input, depth + 1, items))
                        .collect::<Result<_, _>>()?;
                    if header[0] == 3 {
                        Value::List(values)
                    } else {
                        Value::Tuple(values)
                    }
                }
                5 => {
                    if n > *items / 2 {
                        return Err(Error::Capacity);
                    }
                    let mut values = BTreeMap::new();
                    for _ in 0..n {
                        let key = get(input, depth + 1, items)?;
                        if values.last_key_value().is_some_and(|(old, _)| old >= &key) {
                            return Err(Error::Malformed);
                        }
                        values.insert(key, get(input, depth + 1, items)?);
                    }
                    Value::Map(values)
                }
                _ => return Err(Error::Malformed),
            })
        }
        let mut input = raw.strip_prefix(MAGIC).ok_or(Error::Malformed)?;
        let mut items = ITEMS;
        let value = get(&mut input, 0, &mut items)?;
        if !input.is_empty() {
            return Err(Error::Malformed);
        }
        value.validate()?;
        Ok(value)
    }
}
