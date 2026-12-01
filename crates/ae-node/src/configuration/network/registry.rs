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
            maximum_inbound: peers.maximum_inbound,
            maximum_outbound: peers.maximum_outbound,
            maximum_probes: peers.maximum_probes,
            ping_interval: peers.ping_interval,
            single_outbound_per_group: peers.single_outbound_per_group,
            resolver_retries: peers.resolver_retries,
            resolver_backoff: peers.resolver_backoff,
        };
        Ok(Self::new(normal, user_limits))
    }
    pub fn new(normal: Operational, user_limits: NetworkLimits) -> Self {
        let mut analytics = normal.clone();
        analytics.maximum_inbound = user_limits.inbound.unwrap_or(NATIVE_CONNECTION_LIMIT);
        analytics.maximum_outbound = user_limits.outbound.unwrap_or(NATIVE_CONNECTION_LIMIT);
        Self {
            normal: Arc::new(normal),
            analytics: Arc::new(analytics),
            user_limits,
        }
    }
}
