use super::*;
use ae_p2p::registry::configuration::Operational;
use ae_sync::analytics::{NATIVE_CONNECTION_LIMIT, NetworkLimits};
use std::sync::Arc;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Policy {
    pub normal: Arc<Operational>,
    pub analytics: Arc<Operational>,
    pub user_limits: NetworkLimits,
}
impl Policy {
    pub fn resolve(r: &Resolved<'_>) -> Result<Self, Error> {
        let peers = peers(r)?;
        let user_limits = user_limits(r)?;
        let normal = Operational {
            analytics: optional::peer_analytics(r)?,
            maximum_inbound: peers.maximum_inbound,
            maximum_outbound: peers.maximum_outbound,
            maximum_probes: peers.maximum_probes,
            ping_interval: peers.ping_interval,
            unblock_interval: peers.unblock_interval,
            single_outbound_per_group: peers.single_outbound_per_group,
            resolver_retries: peers.resolver_retries,
            resolver_backoff: peers.resolver_backoff,
        };
        Ok(Self::new(normal, user_limits))
    }
    pub fn new(normal: Operational, user_limits: NetworkLimits) -> Self {
        let mut analytics = normal.clone();
        analytics.maximum_inbound = user_limits
            .inbound
            .clone()
            .unwrap_or_else(|| NATIVE_CONNECTION_LIMIT.into());
        analytics.maximum_outbound = user_limits
            .outbound
            .clone()
            .unwrap_or_else(|| NATIVE_CONNECTION_LIMIT.into());
        Self {
            normal: Arc::new(normal),
            analytics: Arc::new(analytics),
            user_limits,
        }
    }
}

pub(super) fn unblock(value: &Value) -> ae_p2p::registry::unblock::Interval {
    use ae_p2p::registry::unblock::Interval;
    if let Some(number) = value.as_number() {
        if let Ok(integer) = number.as_str().parse::<num_bigint::BigInt>() {
            return integer.into();
        }
        if let Some(float) = number.as_f64().and_then(Interval::float) {
            return float;
        }
    }
    Interval::non_numeric()
}

// application:get_env returns this value without setup expansion. Capture
// already bounded its integer text; preserve the deferred arithmetic category.
pub(super) fn captured_unblock(
    term: Option<&super::super::application_input::Term>,
) -> ae_p2p::registry::unblock::Interval {
    use super::super::application_input::Term;
    use ae_p2p::registry::unblock::Interval;
    match term {
        None => 900000u64.into(),
        Some(Term::Integer(value)) => value.clone().into(),
        Some(Term::Float(bits)) => {
            Interval::float(f64::from_bits(*bits)).unwrap_or_else(Interval::non_numeric)
        }
        Some(_) => Interval::non_numeric(),
    }
}
