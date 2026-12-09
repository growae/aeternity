use super::*;
use crate::configuration::application_input::{Environment, Term};
use num_traits::ToPrimitive;
use std::sync::Arc;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Input {
    Json(Value),
    Captured(Captured),
}
// Each selected expansion has the existing MAX_BYTES/MAX_NODES/MAX_DEPTH bound.
// Seven results are retained at most. Copies share both result and environment;
// no whole snapshot is cloned for a field or an operational policy copy.
#[derive(Clone, Debug)]
pub(super) struct Captured {
    environment: Arc<Environment>,
    key: &'static str,
    expanded: Result<Arc<Term>, resolution::Error>,
}
impl PartialEq for Captured {
    fn eq(&self, other: &Self) -> bool {
        self.environment.get("aecore", self.key) == other.environment.get("aecore", other.key)
            && self.expanded == other.expanded
    }
}
impl Eq for Captured {}
impl Input {
    pub(super) fn captured(
        environment: Arc<Environment>,
        key: &'static str,
        expanded: Result<Term, resolution::Error>,
    ) -> Self {
        Self::Captured(Captured {
            environment,
            key,
            expanded: expanded.map(Arc::new),
        })
    }
    pub(super) fn u64(&self) -> Result<u64, ReadError> {
        match self {
            Self::Json(v) => v.as_u64().ok_or(ReadError::Value),
            Self::Captured(v) => match v.expanded.as_deref().map_err(|_| ReadError::Expansion)? {
                Term::Integer(n) => n.to_u64().ok_or(ReadError::Value),
                _ => Err(ReadError::Value),
            },
        }
    }
    pub(super) fn unsigned(&self) -> Result<Unsigned, ReadError> {
        match self {
            Self::Json(v) => v
                .as_number()
                .ok_or(ReadError::Value)
                .and_then(|n| Unsigned::from_decimal(n.as_str()).map_err(|_| ReadError::Value)),
            Self::Captured(v) => match v.expanded.as_deref().map_err(|_| ReadError::Expansion)? {
                Term::Integer(n) => {
                    Unsigned::from_decimal(&n.to_string()).map_err(|_| ReadError::Value)
                }
                _ => Err(ReadError::Value),
            },
        }
    }
    pub(super) fn reflected(&self) -> Result<Value, resolution::Error> {
        match self {
            Self::Json(v) => Ok(v.clone()),
            Self::Captured(v) => match v.expanded.as_deref().map_err(Clone::clone)? {
                Term::Integer(n) => n
                    .to_string()
                    .parse::<serde_json::Number>()
                    .map(Value::Number)
                    .map_err(|_| resolution::Error::Encoding),
                _ => Err(resolution::Error::Setup(
                    "connection input requires coherent context replacement",
                )),
            },
        }
    }
}
