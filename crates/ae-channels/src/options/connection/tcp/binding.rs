use super::{Error, Value, number};
use num_traits::ToPrimitive;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

#[derive(Debug, Clone, Copy)]
enum Family {
    V4,
    V6,
}
impl Family {
    fn of_term(value: &Value) -> Self {
        if matches!(value, Value::Tuple(fields) if fields.len() == 8) {
            Self::V6
        } else {
            Self::V4
        }
    }
    fn accepts(self, address: SocketAddr) -> bool {
        matches!(
            (self, address),
            (Self::V4, SocketAddr::V4(_)) | (Self::V6, SocketAddr::V6(_))
        )
    }
}
#[derive(Debug, Clone, Copy)]
enum Address {
    Any,
    Loopback,
    Ip(IpAddr),
}
#[derive(Debug, Clone, Default)]
pub(crate) struct Binding {
    explicit_family: Option<Family>,
    inferred_family: Option<Family>,
    address: Option<Address>,
    port: Option<u16>,
}
impl Binding {
    pub(super) fn for_host(host: Option<&Value>) -> Self {
        Self {
            inferred_family: host.map(Family::of_term),
            ..Default::default()
        }
    }
    pub(crate) fn accepts(&self, peer: SocketAddr) -> bool {
        self.explicit_family
            .or(self.inferred_family)
            .is_none_or(|family| family.accepts(peer))
    }
    pub(crate) fn local_address(&self, peer: SocketAddr) -> Result<Option<SocketAddr>, Error> {
        if !self.accepts(peer) {
            return Err(Error::Malformed);
        }
        // inet:open leaves an absent/default address unbound when the source
        // port is zero, allowing connect to choose the originating endpoint.
        if self.address.is_none() && self.port.unwrap_or(0) == 0 {
            return Ok(None);
        }
        let ip = match (self.address.unwrap_or(Address::Any), peer.is_ipv4()) {
            (Address::Any, true) => IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            (Address::Any, false) => IpAddr::V6(Ipv6Addr::UNSPECIFIED),
            (Address::Loopback, true) => IpAddr::V4(Ipv4Addr::LOCALHOST),
            (Address::Loopback, false) => IpAddr::V6(Ipv6Addr::LOCALHOST),
            (Address::Ip(ip), _) if ip.is_ipv4() == peer.is_ipv4() => ip,
            _ => return Err(Error::Malformed),
        };
        Ok(Some(SocketAddr::new(ip, self.port.unwrap_or(0))))
    }
}

pub(super) struct Builder<'a> {
    binding: Binding,
    address: Option<&'a Value>,
    port: Option<&'a Value>,
}
impl<'a> Builder<'a> {
    pub(super) fn new(binding: Binding) -> Self {
        Self {
            binding,
            address: None,
            port: None,
        }
    }
    pub(super) fn family_option(&mut self, value: &Value) -> Result<bool, Error> {
        let family = match value {
            Value::Atom(name) if name == "inet" => Family::V4,
            Value::Atom(name) if name == "inet6" => Family::V6,
            Value::Atom(name) if name == "local" && self.binding.explicit_family.is_some() => {
                return Ok(true);
            }
            Value::Tuple(fields) if matches!(fields.first(), Some(Value::Atom(key)) if key == "tcp_module") => {
                match fields.as_slice() {
                    [_, _] if self.binding.explicit_family.is_some() => return Ok(true),
                    [_, Value::Atom(module)] if module == "inet_tcp" => Family::V4,
                    [_, Value::Atom(module)] if module == "inet6_tcp" => Family::V6,
                    _ => return Err(Error::Malformed),
                }
            }
            _ => return Ok(false),
        };
        // inet:mod keeps the first explicit family/module selection and does
        // not inspect a later unused module value.
        self.binding.explicit_family.get_or_insert(family);
        Ok(true)
    }
    pub(super) fn address_option(&mut self, key: &str, value: &'a Value) -> Result<bool, Error> {
        match key {
            "ip" | "ifaddr" => {
                if key == "ifaddr" {
                    if let Value::Map(fields) = value {
                        internet_sockaddr(fields)?;
                    }
                    self.address = Some(value);
                } else if !matches!(self.address, Some(Value::Map(_))) {
                    self.address = Some(value);
                }
                // Once the address is a map, ip updates its addr field. It does
                // not replace the map; only another ifaddr can do that.
                // The last raw address option also replaces the family hint,
                // even when it is the family-neutral atom any or loopback.
                self.binding.inferred_family = Some(Family::of_term(value));
            }
            "port" => {
                // Native con_opt keeps a separate scalar port. A port update
                // while the address is a map belongs only to that map and is
                // discarded if a later ifaddr replaces it with a scalar.
                if !matches!(self.address, Some(Value::Map(_))) {
                    self.port = Some(value);
                }
            }
            _ => return Ok(false),
        }
        Ok(true)
    }
    pub(super) fn finish(mut self) -> Result<Binding, Error> {
        // con_opt retains raw scalar bindings until all overrides have been
        // applied. Only the effective address and port reach the socket.
        // Native inet_tcp/inet6_tcp connect/4 reject a final map for a scalar
        // destination. A later scalar ifaddr must replace it before connecting.
        self.binding.address = match self.address {
            Some(Value::Atom(name)) if name == "undefined" => None,
            value => value.map(address).transpose()?,
        };
        self.binding.port = self
            .port
            .map(|value| number(value)?.try_into().map_err(|_| Error::Malformed))
            .transpose()?;
        Ok(self.binding)
    }
}

#[cfg(test)]
mod tests;

fn internet_sockaddr(fields: &std::collections::BTreeMap<Value, Value>) -> Result<(), Error> {
    let keys: &[&str] = match fields.get(&Value::atom("family")) {
        Some(Value::Atom(family)) if family == "inet" => &["family", "addr", "port"],
        Some(Value::Atom(family)) if family == "inet6" => {
            &["family", "addr", "port", "flowinfo", "scope_id"]
        }
        _ => return Err(Error::Malformed),
    };
    // ensure_sockaddr checks keys immediately, but field values are retained
    // until the socket consumes them. Do not reject an unused field value.
    if fields
        .keys()
        .all(|key| matches!(key, Value::Atom(name) if keys.contains(&name.as_str())))
    {
        Ok(())
    } else {
        Err(Error::Malformed)
    }
}
fn address(value: &Value) -> Result<Address, Error> {
    match value {
        Value::Atom(name) if name == "any" => Ok(Address::Any),
        Value::Atom(name) if name == "loopback" => Ok(Address::Loopback),
        Value::Tuple(fields) if fields.len() == 4 => {
            let mut octets = [0; 4];
            for (out, value) in octets.iter_mut().zip(fields) {
                *out = number(value)?.try_into().map_err(|_| Error::Malformed)?;
            }
            Ok(Address::Ip(Ipv4Addr::from(octets).into()))
        }
        Value::Tuple(fields) if fields.len() == 8 => {
            let mut segments = [0; 8];
            for (out, value) in segments.iter_mut().zip(fields) {
                let Value::Integer(value) = value else {
                    return Err(Error::Malformed);
                };
                *out = value.to_u16().ok_or(Error::Malformed)?;
            }
            Ok(Address::Ip(Ipv6Addr::from(segments).into()))
        }
        _ => Err(Error::Malformed),
    }
}
