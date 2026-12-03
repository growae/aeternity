// aesc_checks:port, aesc_limits:get_limit, aesc_listeners:start_listeners,
// aeternity fa2a6d7. Copyright (c) Aeternity developers; ISC notice: LICENSE.
use super::{resolution::Resolved, schema_default};
use ae_channels::startup::init::Ports;
use num_bigint::{BigInt, Sign};
use num_traits::ToPrimitive;
use serde_json::Value;
use std::net::SocketAddr;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

#[derive(Clone)]
pub struct Live {
    client: super::updates::Client,
    enabled: Arc<AtomicBool>,
}
impl Live {
    pub fn new(client: super::updates::Client) -> Self {
        Self {
            client,
            enabled: Arc::new(AtomicBool::new(true)),
        }
    }
    pub(crate) fn set_enabled(&self, enabled: bool) {
        self.enabled.store(enabled, Ordering::Release);
    }
    pub(crate) fn client(&self) -> Option<&super::updates::Client> {
        self.enabled.load(Ordering::Acquire).then_some(&self.client)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    Configuration,
    Capacity,
}
#[derive(Debug, Clone)]
pub struct Policy {
    pub max_count: BigInt,
    pub ports: Ports,
}
impl Policy {
    pub fn resolve(resolved: &Resolved<'_>) -> Result<Self, Error> {
        Self::from_user(resolved.user_map())
    }
    pub(crate) fn from_user(user: &Value) -> Result<Self, Error> {
        let value = |field| {
            user.get("channels")
                .and_then(|v| v.get(field))
                .or_else(|| schema_default(&["channels", field]))
        };
        let max_count = integer(value("max_count").ok_or(Error::Configuration)?)?;
        let ad_hoc = value("ad_hoc_listen_ports")
            .and_then(Value::as_bool)
            .ok_or(Error::Configuration)?;
        let listeners = match value("listeners") {
            None => Vec::new(),
            Some(list) => list
                .as_array()
                .ok_or(Error::Configuration)?
                .iter()
                .map(|l| integer(l.get("port").ok_or(Error::Configuration)?))
                .collect::<Result<Vec<_>, _>>()?,
        };
        Ok(Self {
            max_count,
            ports: Ports {
                ad_hoc,
                listeners: Some(listeners),
            },
        })
    }
    pub fn limit(&self) -> usize {
        if self.max_count.sign() == Sign::Minus {
            0
        } else {
            self.max_count.to_usize().unwrap_or(usize::MAX)
        }
    }
}
#[derive(Debug, Clone)]
pub struct Plan {
    pub policy: Policy,
    pub listeners: Vec<(SocketAddr, usize)>,
}
impl Plan {
    pub fn resolve(resolved: &Resolved<'_>) -> Result<Self, Error> {
        let policy = Policy::resolve(resolved)?;
        let mut listeners = Vec::new();
        if let Some(list) = resolved
            .get(&["channels", "listeners"])
            .map_err(|_| Error::Configuration)?
        {
            let list = list.as_array().ok_or(Error::Configuration)?;
            if list.len() > 64 {
                return Err(Error::Capacity);
            }
            for item in list {
                let port = integer(item.get("port").ok_or(Error::Configuration)?)?
                    .to_u16()
                    .ok_or(Error::Configuration)?;
                let acceptors = match item.get("acceptors") {
                    Some(n) => {
                        let n = integer(n)?;
                        if n.sign() == Sign::Minus {
                            0
                        } else {
                            n.to_usize().ok_or(Error::Configuration)?
                        }
                    }
                    None => 1,
                };
                if acceptors > 4096
                    || listeners
                        .iter()
                        .any(|(old, _): &(SocketAddr, usize)| old.port() == port)
                {
                    return Err(Error::Configuration);
                }
                listeners.push((SocketAddr::from(([0, 0, 0, 0], port)), acceptors));
            }
        }
        Ok(Self { policy, listeners })
    }
}
fn integer(value: &Value) -> Result<BigInt, Error> {
    value
        .as_number()
        .and_then(|v| v.to_string().parse().ok())
        .ok_or(Error::Configuration)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::configuration::{
        Configuration,
        resolution::{Context, Directories},
    };
    use serde_json::json;
    #[test]
    fn native_nonpositive_acceptors_bind_without_accepting_and_policy_keeps_wide_limits() {
        let rows: Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/erlang_channel_acceptors.json"
        ))
        .unwrap();
        let context = Context::new(Directories {
            home: "/release".into(),
            data: "data".into(),
            log: "log".into(),
        })
        .unwrap();
        for row in rows.as_array().unwrap() {
            let configuration = Configuration::from_value(
                json!({"channels":{"listeners":[{"port":0,"acceptors":row[0]}]}}),
            )
            .unwrap();
            let plan = Plan::resolve(&configuration.resolve(&context).unwrap()).unwrap();
            assert_eq!(plan.listeners[0].1, row[1].as_u64().unwrap() as usize);
        }
        for value in [
            json!(-1),
            json!(0),
            json!(10),
            serde_json::from_str("184467440737095516160").unwrap(),
        ] {
            let configuration = Configuration::from_value(
                json!({"channels":{"max_count":value,"ad_hoc_listen_ports":false}}),
            )
            .unwrap();
            let policy = Policy::resolve(&configuration.resolve(&context).unwrap()).unwrap();
            assert_eq!(policy.max_count.to_string(), value.to_string());
            assert!(!policy.ports.allows(&0.into()));
        }
    }
}
