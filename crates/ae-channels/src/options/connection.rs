use super::{Connection, Error, Value};
use num_traits::ToPrimitive;
use std::time::Duration;
mod tcp;
pub(crate) use tcp::TcpOptions;

impl Connection {
    // enoise:create_hstate reads the first prologue property, defaulting to
    // the empty binary. Read it at connection time, leaving cached terms intact.
    pub(crate) fn outgoing_prologue(&self) -> Result<&[u8], Error> {
        match self.noise_property("prologue")? {
            None => Ok(&[]),
            Some(Value::Binary(bytes)) if bytes.len() <= crate::noise::MAX_PROLOGUE => Ok(bytes),
            Some(Value::Binary(_)) => Err(Error::Capacity),
            _ => Err(Error::Malformed),
        }
    }

    // enoise uses this allowance for each receive, including partial records.
    // The enclosing connection owner supplies the separate overall deadline.
    pub(crate) fn outgoing_receive_timeout(&self) -> Result<Option<Duration>, Error> {
        match self.noise_property("timeout")? {
            None => Ok(None),
            Some(Value::Atom(value)) if value == "infinity" => Ok(None),
            Some(Value::Integer(value)) => value
                .to_u32()
                .map(|milliseconds| Some(Duration::from_millis(u64::from(milliseconds))))
                .ok_or(Error::Malformed),
            _ => Err(Error::Malformed),
        }
    }

    fn noise_property(&self, name: &str) -> Result<Option<&Value>, Error> {
        let properties = match &self.noise {
            None => return Ok(None),
            Some(Value::List(properties)) => properties,
            _ => return Err(Error::Malformed),
        };
        for property in properties {
            match property {
                Value::Atom(key) if key == name => return Err(Error::Malformed),
                Value::Tuple(fields) if matches!(fields.first(), Some(Value::Atom(key)) if key == name) =>
                {
                    // proplists:get_value stops at this key even when its tuple
                    // is not a pair; in that case it returns the default.
                    if fields.len() != 2 {
                        return Ok(None);
                    }
                    return Ok(Some(&fields[1]));
                }
                _ => {}
            }
        }
        Ok(None)
    }
}
