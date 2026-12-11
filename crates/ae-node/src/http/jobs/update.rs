// One named update queue, separate from both http_read and local work quotas.
use super::{Handle, Lease, Operation, Owner, Policy, Response, failure};
use crate::configuration::resolution::Resolved;
use std::time::Duration;

pub(crate) fn resolve(resolved: &Resolved<'_>) -> Result<Policy, super::Error> {
    let policy = Policy::resolve_named(resolved, "http_update")?;
    Owner::new(policy.clone(), Default::default())?;
    Ok(policy)
}

// Body validation and commitment parsing run in their owned workers. Deletion
// also owns its mutation acknowledgement there. They acquire at those seams.
pub(in crate::http) fn in_transport(operation: &Operation) -> bool {
    !super::is_read(operation)
        && !matches!(
            operation,
            Operation::Specification
                | Operation::Rosetta(_)
                | Operation::PostTransaction { .. }
                | Operation::PostKeyBlock { .. }
                | Operation::Construction { .. }
                | Operation::DryRun { .. }
                | Operation::DeleteTransaction(_)
                | Operation::Internal {
                    operation: crate::http::internal::Operation::Commitment,
                    ..
                }
        )
}

#[derive(Clone)]
pub(in crate::http) struct Admission {
    handle: Handle,
    metrics: Option<super::metrics::Binding>,
    #[cfg(feature = "test-support")]
    probe: crate::http::test_support::UpdateProbe,
}
impl Admission {
    pub(in crate::http) fn new(handle: Handle, config: &crate::http::Config) -> Self {
        #[cfg(feature = "test-support")]
        config.update_probe.bind(handle.clone());
        let _ = config;
        Self {
            handle,
            metrics: None,
            #[cfg(feature = "test-support")]
            probe: config.update_probe.clone(),
        }
    }
    pub(in crate::http) fn bind_metrics(&mut self, parent: &crate::runtime::Handle) {
        self.metrics = super::metrics::Binding::for_parent(parent, super::metrics::Queue::Update);
    }
    pub(in crate::http) async fn acquire(
        &self,
        check: impl Fn() -> Result<(), Response>,
    ) -> Result<Lease, Response> {
        check()?;
        let waiting = super::metrics::ask(&self.handle, self.metrics.as_ref());
        tokio::pin!(waiting);
        let lease = loop {
            tokio::select! {
                result = &mut waiting => break result.map_err(failure)?,
                _ = tokio::time::sleep(Duration::from_millis(10)) => { check()?; }
            }
        };
        check()?;
        #[cfg(feature = "test-support")]
        {
            let observed = self.probe.after_admit();
            tokio::pin!(observed);
            loop {
                tokio::select! {
                    _ = &mut observed => break,
                    _ = tokio::time::sleep(Duration::from_millis(10)) => { check()?; }
                }
            }
            check()?;
        }
        Ok(lease)
    }
    // Observation only after a real mutation ticket exists. A disconnected
    // caller cannot detach that callback. Its ordinary acknowledgement deadline
    // still applies: expiry can leave the underlying mutation outcome unknown.
    // The existing blocking owner joins the callback on shutdown.
    #[cfg(feature = "test-support")]
    pub(in crate::http) async fn submitted(&self, deadline: tokio::time::Instant) {
        let _ = tokio::time::timeout_at(deadline, self.probe.after_submit()).await;
    }
}

#[cfg(test)]
mod tests;
