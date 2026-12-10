use super::{Connection, Error, Value};
use crate::noise::watermarks::Watermarks;
use num_traits::ToPrimitive;
mod binding;
pub(crate) use binding::Binding;

#[derive(Debug, Clone)]
pub(crate) struct TcpOptions {
    pub reuseaddr: bool,
    pub nodelay: bool,
    pub keepalive: bool,
    pub send_buffer: Option<u32>,
    pub receive_buffer: Option<u32>,
    pub binding: Binding,
    pub watermarks: Watermarks,
}
impl Default for TcpOptions {
    fn default() -> Self {
        Self {
            reuseaddr: true,
            nodelay: false,
            keepalive: false,
            send_buffer: None,
            receive_buffer: None,
            binding: Binding::default(),
            watermarks: Watermarks::default(),
        }
    }
}
impl Connection {
    pub(crate) fn outgoing_tcp(&self) -> Result<TcpOptions, Error> {
        let mut options = TcpOptions {
            binding: Binding::for_host(self.host.as_ref()),
            ..Default::default()
        };
        let properties = match &self.noise {
            None => return Ok(options),
            Some(Value::List(values)) => values,
            _ => return Err(Error::Malformed),
        };
        // aesc_session_noise uses lists:keyfind: the first TCP tuple wins.
        // Binding options retain their inet parsing order; driver options are
        // deduplicated and prepended by inet:add_opt before being applied.
        let Some(fields) = properties.iter().find_map(|property| match property {
            Value::Tuple(fields) if matches!(fields.first(), Some(Value::Atom(key)) if key == "tcp") => {
                Some(fields)
            }
            _ => None,
        }) else {
            return Ok(options);
        };
        let [_, Value::List(values)] = fields.as_slice() else {
            return Err(Error::Malformed);
        };
        let mut binding = binding::Builder::new(options.binding);
        let mut linger_enabled = false;
        let mut high = None;
        let mut low = None;
        for (index, value) in values.iter().enumerate() {
            if binding.family_option(value)? {
                continue;
            }
            if matches!(value, Value::Atom(mode) if mode == "binary") {
                continue;
            }
            let Value::Tuple(fields) = value else {
                return Err(Error::Malformed);
            };
            let [Value::Atom(key), value] = fields.as_slice() else {
                return Err(Error::Malformed);
            };
            if binding.address_option(key, value)? {
                continue;
            }
            match key.as_str() {
                "reuseaddr" => options.reuseaddr = boolean(value)?,
                "nodelay" => options.nodelay = boolean(value)?,
                "keepalive" => options.keepalive = boolean(value)?,
                "sndbuf" => options.send_buffer = Some(number(value)?),
                "recbuf" => options.receive_buffer = Some(number(value)?),
                "high_watermark" => high = Some((index, watermark(value)?)),
                "low_watermark" => low = Some((index, watermark(value)?)),
                "linger" => {
                    let Value::Tuple(fields) = value else {
                        return Err(Error::Malformed);
                    };
                    let [enabled, seconds] = fields.as_slice() else {
                        return Err(Error::Malformed);
                    };
                    number(seconds)?;
                    linger_enabled = boolean(enabled)?;
                }
                // These are the framing/delivery modes enoise accepts. Tokio
                // supplies raw binary reads without Erlang mailbox delivery.
                "mode" if matches!(value, Value::Atom(mode) if mode == "binary") => {}
                "active" if matches!(value, Value::Atom(mode) if mode == "true" || mode == "once") =>
                    {}
                "packet" if matches!(value, Value::Atom(mode) if mode == "raw") => {}
                "packet" | "header" | "packet_size" if number(value)? == 0 => {}
                // Additional platform/driver options need explicit consumers;
                // retaining a cached term is not equivalent to applying it.
                _ => return Err(Error::Malformed),
            }
        }
        // Positive linger needs an owned close implementation: setting it on
        // Tokio's stream can block the executor when a connection is dropped.
        // A newly created socket already has linger disabled.
        if linger_enabled {
            return Err(Error::Malformed);
        }
        // Each final driver option is applied in reverse order of its last
        // occurrence. High and low can adjust one another, so order matters.
        match (high, low) {
            (Some((h, high)), Some((l, low))) if h > l => {
                options.watermarks.set_high(high);
                options.watermarks.set_low(low);
            }
            (Some((_, high)), Some((_, low))) => {
                options.watermarks.set_low(low);
                options.watermarks.set_high(high);
            }
            (Some((_, high)), None) => options.watermarks.set_high(high),
            (None, Some((_, low))) => options.watermarks.set_low(low),
            (None, None) => {}
        }
        options.binding = binding.finish()?;
        Ok(options)
    }
}
fn watermark(value: &Value) -> Result<u32, Error> {
    let Value::Integer(value) = value else {
        return Err(Error::Malformed);
    };
    // prim_inet encodes integer options in 32 bits; inet_drv interprets them
    // as signed and clamps negative watermarks to zero before adjusting the
    // other watermark. This conversion also applies to arbitrary integers.
    let bits = (value & num_bigint::BigInt::from(u32::MAX))
        .to_u32()
        .ok_or(Error::Malformed)?;
    Ok((bits as i32).max(0) as u32)
}
fn boolean(value: &Value) -> Result<bool, Error> {
    super::super::boolean(value).ok_or(Error::Malformed)
}
fn number(value: &Value) -> Result<u32, Error> {
    match value {
        Value::Integer(value) => value.to_u32().ok_or(Error::Malformed),
        _ => Err(Error::Malformed),
    }
}
