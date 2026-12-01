use super::Config;
use std::sync::Arc;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Operational {
    pub analytics: bool,
    pub maximum_inbound: crate::registry::limit::Limit,
    pub maximum_outbound: crate::registry::limit::Limit,
    pub maximum_probes: crate::registry::limit::Limit,
    pub ping_interval: u64,
    pub unblock_interval: super::unblock::Interval,
    pub single_outbound_per_group: bool,
    pub resolver_retries: u64,
    pub resolver_backoff: Vec<u64>,
}
impl From<&Config> for Operational {
    fn from(c: &Config) -> Self {
        Self {
            analytics: c.analytics,
            maximum_inbound: c.maximum_inbound.clone(),
            maximum_outbound: c.maximum_outbound.clone(),
            maximum_probes: c.maximum_probes.clone(),
            ping_interval: c.ping_interval,
            unblock_interval: c.unblock_interval.clone(),
            single_outbound_per_group: c.single_outbound_per_group,
            resolver_retries: c.resolver_retries,
            resolver_backoff: c.resolver_backoff.clone(),
        }
    }
}
impl Operational {
    pub(super) fn apply(&self, c: &mut Config) {
        c.analytics = self.analytics;
        c.maximum_inbound = self.maximum_inbound.clone();
        c.maximum_outbound = self.maximum_outbound.clone();
        c.maximum_probes = self.maximum_probes.clone();
        c.ping_interval = self.ping_interval;
        c.unblock_interval = self.unblock_interval.clone();
        c.single_outbound_per_group = self.single_outbound_per_group;
        c.resolver_retries = self.resolver_retries;
        c.resolver_backoff.clone_from(&self.resolver_backoff);
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Unavailable;
pub trait Source: Send + Sync {
    // Analytics setup changes application defaults while user overrides win.
    fn read(&self, analytics_defaults: bool) -> Result<Arc<Operational>, Unavailable>;
}
