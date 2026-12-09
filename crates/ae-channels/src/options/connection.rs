use super::{Connection, Error, Value};

impl Connection {
    // enoise:create_hstate reads the first prologue property, defaulting to
    // the empty binary. Read it at connection time, leaving cached terms intact.
    pub(crate) fn outgoing_prologue(&self) -> Result<&[u8], Error> {
        let properties = match &self.noise {
            None => return Ok(&[]),
            Some(Value::List(properties)) => properties,
            _ => return Err(Error::Malformed),
        };
        for property in properties {
            match property {
                Value::Atom(key) if key == "prologue" => return Err(Error::Malformed),
                Value::Tuple(fields) if matches!(fields.first(), Some(Value::Atom(key)) if key == "prologue") =>
                {
                    // proplists:get_value stops at this key even when its tuple
                    // is not a pair; in that case it returns the default.
                    if fields.len() != 2 {
                        return Ok(&[]);
                    }
                    return match &fields[1] {
                        Value::Binary(bytes) if bytes.len() <= crate::noise::MAX_PROLOGUE => {
                            Ok(bytes)
                        }
                        Value::Binary(_) => Err(Error::Capacity),
                        _ => Err(Error::Malformed),
                    };
                }
                _ => {}
            }
        }
        Ok(&[])
    }
}
