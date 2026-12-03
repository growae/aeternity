use super::*;

#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub query_bytes: usize,
    pub pairs: usize,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            query_bytes: 16 << 10,
            pairs: 128,
        }
    }
}

#[derive(Clone)]
pub struct Params(BTreeMap<Vec<u8>, Value>);
impl std::fmt::Debug for Params {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Params([REDACTED])")
    }
}
impl Params {
    // cow_qs:parse_qs followed by maps:from_list: bytes, flags and last duplicate.
    // Resource limits belong to this frontend, not to native validity rules.
    pub fn parse(query: &[u8], limits: Limits) -> Result<Self> {
        if query.len() > limits.query_bytes {
            return Err(Failure::Capacity);
        }
        let mut values = BTreeMap::new();
        for (pairs, part) in query
            .split(|b| *b == b'&')
            .filter(|part| !part.is_empty())
            .enumerate()
        {
            if pairs == limits.pairs {
                return Err(Failure::Capacity);
            }
            let split = part.iter().position(|b| *b == b'=');
            let name = decode(&part[..split.unwrap_or(part.len())])?;
            if name.is_empty() {
                return Err(Failure::MalformedQuery);
            }
            let value = match split {
                Some(i) => Value::Binary(decode(&part[i + 1..])?),
                None => Value::atom("true"),
            };
            values.insert(name, value);
        }
        Ok(Self(values))
    }
    pub(super) fn get(&self, name: &str) -> Option<&Value> {
        self.0.get(name.as_bytes())
    }
    pub(super) fn read(
        &self,
        key: &str,
        field: &str,
        kind: Kind,
        mandatory: bool,
    ) -> std::result::Result<Option<Value>, Error> {
        let Some(value) = self.get(key) else {
            return if mandatory {
                Err(Error::field(field, "missing"))
            } else {
                Ok(None)
            };
        };
        let invalid = || Error::field(field, "invalid");
        let Value::Binary(bytes) = value else {
            return Err(invalid());
        };
        let value = match kind {
            Kind::Integer => {
                let text = std::str::from_utf8(bytes).map_err(|_| invalid())?;
                let digits = text.strip_prefix(['+', '-']).unwrap_or(text);
                if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
                    return Err(invalid());
                }
                Value::Integer(text.parse().map_err(|_| invalid())?)
            }
            Kind::Boolean => match bytes.as_slice() {
                b"true" => Value::atom("true"),
                b"false" => Value::atom("false"),
                _ => return Err(Error::atom("not_bool")),
            },
            // binary_to_list preserves each byte; it does not decode UTF-8.
            Kind::String => Value::List(bytes.iter().copied().map(Value::integer).collect()),
            Kind::Hash(kind) => Value::Binary(
                std::str::from_utf8(bytes)
                    .ok()
                    .and_then(|s| api::decode_as(kind, s).ok())
                    .ok_or_else(|| Error::field(field, "broken_encoding"))?,
            ),
            Kind::Enum(choices) => {
                let text = std::str::from_utf8(bytes).map_err(|_| invalid())?;
                if !choices.contains(&text) {
                    return Err(invalid());
                }
                Value::atom(text)
            }
        };
        Ok(Some(value))
    }
    pub(super) fn role(&self, mandatory: bool) -> std::result::Result<Option<Role>, Error> {
        self.read(
            "role",
            "role",
            Kind::Enum(&["initiator", "responder"]),
            mandatory,
        )
        .map(|v| {
            v.map(|v| {
                if v == Value::atom("initiator") {
                    Role::Initiator
                } else {
                    Role::Responder
                }
            })
        })
    }
    pub(super) fn token(&self) -> std::result::Result<Token, Error> {
        match self.get("existing_fsm_id") {
            None => Err(Error::field("existing_fsm_id_wrapper", "missing")),
            Some(Value::Binary(b)) => std::str::from_utf8(b)
                .ok()
                .and_then(|s| Token::from_client(s).ok())
                .ok_or_else(|| Error::atom("invalid_fsm_id")),
            _ => Err(Error::field("existing_fsm_id_wrapper", "invalid")),
        }
    }
    pub(super) fn put(
        &self,
        map: &mut Map,
        name: &str,
        kind: Kind,
        mandatory: bool,
    ) -> std::result::Result<(), Error> {
        if let Some(value) = self.read(name, name, kind, mandatory)? {
            map.insert(name.into(), value);
        }
        Ok(())
    }
    pub(super) fn nested(
        &self,
        map: &mut Map,
        group: &str,
        prefix: &str,
        names: &[&str],
        kind: Kind,
    ) -> std::result::Result<(), Error> {
        let mut values = BTreeMap::new();
        for name in names {
            if let Some(value) = self.read(&format!("{prefix}_{name}"), name, kind, false)? {
                values.insert(Value::atom(name), value);
            }
        }
        if !values.is_empty() {
            map.insert(group.into(), Value::Map(values));
        }
        Ok(())
    }
}

fn decode(bytes: &[u8]) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(bytes.len());
    let mut iter = bytes.iter().copied();
    while let Some(b) = iter.next() {
        out.push(match b {
            b'+' => b' ',
            b'%' => {
                let hi = iter.next().and_then(hex).ok_or(Failure::MalformedQuery)?;
                let lo = iter.next().and_then(hex).ok_or(Failure::MalformedQuery)?;
                hi << 4 | lo
            }
            b => b,
        });
    }
    Ok(out)
}
fn hex(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}
