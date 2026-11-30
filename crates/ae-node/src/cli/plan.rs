// aecli action arguments at fa2a6d7; ISC: repository LICENSE.
use super::*;
use ae_types::{Hash256, PeerPublicKey};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Plan {
    Reply(&'static str),
    Exit,
    Status,
    Peers(Peers),
    Forks(ae_chain::repository::forks::Request),
    PoolSummary,
    PoolSize,
    GasPrice,
    Inspect(Hash256),
    PeerAdd {
        host: String,
        port: u32,
        key: PeerPublicKey,
        trusted: bool,
    },
    PeerRemove(PeerPublicKey),
    PeerBlock(PeerPublicKey),
    PeerUnblock(PeerPublicKey),
    GasSet(u64),
    Delete(Hash256),
}
impl Plan {
    pub fn mutates(&self) -> bool {
        matches!(
            self,
            Self::PeerAdd { .. }
                | Self::PeerRemove(_)
                | Self::PeerBlock(_)
                | Self::PeerUnblock(_)
                | Self::GasSet(_)
                | Self::Delete(_)
        )
    }
    pub fn success_message(&self) -> Option<&'static str> {
        Some(match self {
            Self::PeerAdd { .. } => "Peer added",
            Self::PeerRemove(_) => "Peer removed",
            Self::PeerBlock(_) => "Peer blocked",
            Self::PeerUnblock(_) => "Peer unblocked",
            Self::GasSet(_) => "Gas price updated",
            Self::Delete(_) => "Tx deleted from the pool",
            _ => return None,
        })
    }
}
pub fn plan(line: &str) -> Result<Plan, Error> {
    let parsed = match parse(line) {
        Ok(p) => p,
        Err(Error::Message(message)) => return Ok(Plan::Reply(message)),
        Err(e) => return Err(e),
    };
    let parameters = parsed.parameters;
    let invalid = Plan::Reply("Command not understood");
    Ok(match parsed.action {
        None => Plan::Reply("Incomplete command"),
        Some(Action::Exit) => Plan::Exit,
        Some(Action::Status) => Plan::Status,
        Some(Action::Peers(which)) => Plan::Peers(which),
        Some(Action::PoolSummary) => Plan::PoolSummary,
        Some(Action::PoolSize) => Plan::PoolSize,
        Some(Action::GasPrice) => Plan::GasPrice,
        Some(Action::Forks) => {
            let mut request = ae_chain::repository::forks::Request::default();
            for parameter in parameters {
                let Some(Value::Integer(value)) = parameter.value else {
                    return Ok(Plan::Reply("Error executing command"));
                };
                match parameter.name {
                    "top" => request.top = Some(value as u32),
                    "depth" => request.depth = value as u32,
                    _ => unreachable!("fixed schema"),
                }
            }
            Plan::Forks(request)
        }
        Some(Action::PoolInspect | Action::PoolDelete) => match parameters.as_slice() {
            [
                Item {
                    name: "hash",
                    value: Some(Value::Binary(hash)),
                },
            ] => {
                if parsed.action == Some(Action::PoolInspect) {
                    Plan::Inspect(Hash256(*hash))
                } else {
                    Plan::Delete(Hash256(*hash))
                }
            }
            _ => invalid,
        },
        Some(Action::GasSet) => match parameters.as_slice() {
            [
                Item {
                    name: "minimum_gas_price",
                    value: Some(Value::Integer(price)),
                },
            ] => Plan::GasSet(*price),
            _ => invalid,
        },
        Some(Action::PeerRemove | Action::PeerBlock | Action::PeerUnblock) => {
            match parameters.as_slice() {
                [
                    Item {
                        name: "pubkey",
                        value: Some(Value::Binary(key)),
                    },
                ] => match parsed.action {
                    Some(Action::PeerRemove) => Plan::PeerRemove(PeerPublicKey(*key)),
                    Some(Action::PeerBlock) => Plan::PeerBlock(PeerPublicKey(*key)),
                    _ => Plan::PeerUnblock(PeerPublicKey(*key)),
                },
                _ => invalid,
            }
        }
        Some(Action::PeerAdd) => {
            let (mut host, mut port, mut key, mut trusted) = (None, None, None, Some(false));
            for parameter in parameters {
                let Some(value) = parameter.value else {
                    return Ok(Plan::Reply("Error executing command"));
                };
                match (parameter.name, value) {
                    ("host", Value::Text(h)) => host = Some(h),
                    ("port", Value::Integer(p)) => port = Some(p as u32),
                    ("pubkey", Value::Binary(k)) => key = Some(PeerPublicKey(k)),
                    ("trusted", Value::Boolean(b)) => trusted = Some(b),
                    ("trusted", Value::Text(_)) => trusted = None,
                    _ => unreachable!("fixed schema"),
                }
            }
            match (host, port, key, trusted) {
                (Some(host), Some(port), Some(key), Some(trusted)) => Plan::PeerAdd {
                    host,
                    port,
                    key,
                    trusted,
                },
                _ => Plan::Reply("Missing parameter, peer not added"),
            }
        }
    })
}
