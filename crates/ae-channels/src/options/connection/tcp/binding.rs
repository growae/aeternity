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
    pub(super) fn family_option(&mut self, value: &Value) -> Result<bool, Error> {
        let family = match value {
            Value::Atom(name) if name == "inet" => Family::V4,
            Value::Atom(name) if name == "inet6" => Family::V6,
            Value::Tuple(fields) if matches!(fields.first(), Some(Value::Atom(key)) if key == "tcp_module") => {
                match fields.as_slice() {
                    [_, Value::Atom(module)] if module == "inet_tcp" => Family::V4,
                    [_, Value::Atom(module)] if module == "inet6_tcp" => Family::V6,
                    _ => return Err(Error::Malformed),
                }
            }
            _ => return Ok(false),
        };
        // inet:mod keeps the first explicit family/module selection.
        self.explicit_family.get_or_insert(family);
        Ok(true)
    }
    pub(super) fn address_option(&mut self, key: &str, value: &Value) -> Result<bool, Error> {
        match key {
            "ip" | "ifaddr" => {
                self.address = Some(address(value)?);
                // The last raw address option also replaces the family hint,
                // even when it is the family-neutral atom any or loopback.
                self.inferred_family = Some(Family::of_term(value));
            }
            "port" => {
                self.port = Some(number(value)?.try_into().map_err(|_| Error::Malformed)?);
            }
            _ => return Ok(false),
        }
        Ok(true)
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
        if self.address.is_none() && self.port.is_none() {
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
