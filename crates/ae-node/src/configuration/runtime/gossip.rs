use super::*;
use crate::configuration::application_input::Term;
use ae_mempool::gossip::{Capacity, CapacityReadError, CapacitySource, CapacityUnavailable};
use num_bigint::BigInt;
use std::sync::Arc;

#[derive(Clone, Debug)]
pub(crate) enum Policy {
    Integer(Arc<BigInt>),
    Captured(Arc<resolution::Context>),
}
impl PartialEq for Policy {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Integer(a), Self::Integer(b)) => a == b,
            (Self::Captured(a), Self::Captured(b)) => {
                Arc::ptr_eq(a, b)
                    || (a
                        .operator_environment()
                        .and_then(|e| e.get("aecore", "cache_size"))
                        == b.operator_environment()
                            .and_then(|e| e.get("aecore", "cache_size"))
                        && a.gossip_capacity_value() == b.gossip_capacity_value())
            }
            _ => false,
        }
    }
}
impl Eq for Policy {}
impl Policy {
    pub(crate) fn resolve(r: &Resolved<'_>) -> Result<Self, Error> {
        // Preserve the existing eager user/JSON embedding domain and precedence.
        // A captured value is retained without evaluating an unused callback.
        if r.get(&["mempool", "cache_size"])?.is_some()
            || r.raw_application("aecore", "cache_size").is_some()
        {
            return signed(
                &r.user_or_application(
                    &["mempool", "cache_size"],
                    "aecore",
                    "cache_size",
                    &json!(200),
                )?,
                "cache_size",
            )
            .map(|v| Self::Integer(Arc::new(v)));
        }
        Ok(r.captured_gossip_context()
            .map_or_else(|| Self::Integer(Arc::new(200.into())), Self::Captured))
    }
    fn read(&self) -> Result<Capacity, resolution::Error> {
        match self {
            Self::Integer(value) => Ok(Capacity::integer(value.clone())),
            Self::Captured(context) => {
                // Every managed membership call performs this bounded expansion,
                // even if the hash is already present. No result is cached here.
                match context.gossip_capacity_value()? {
                    Term::Integer(value) => Ok(Capacity::from(value)),
                    Term::Float(bits) => Capacity::float(f64::from_bits(bits))
                        .ok_or(resolution::Error::Setup("nonfinite number")),
                    _ => Ok(Capacity::non_numeric()),
                }
            }
        }
    }
    pub(crate) fn integer(&self) -> Result<BigInt, Error> {
        self.read()?
            .as_integer()
            .cloned()
            .ok_or(Error::Field("cache_size"))
    }
}
impl CapacitySource for Policy {
    fn capacity(&self) -> Result<Arc<BigInt>, CapacityUnavailable> {
        match self {
            Self::Integer(value) => Ok(value.clone()),
            Self::Captured(_) => self
                .integer()
                .map(Arc::new)
                .map_err(|_| CapacityUnavailable),
        }
    }
    fn threshold(&self) -> Result<Arc<Capacity>, CapacityReadError> {
        self.read()
            .map(Arc::new)
            .map_err(|_| CapacityReadError::Expansion)
    }
}
#[cfg(test)]
mod tests;
