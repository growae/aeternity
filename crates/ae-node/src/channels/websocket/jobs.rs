// sc_ws_handlers policy: aec_jobs_queues.erl at fa2a6d7; queue semantics from
// jobs 0.9.0 (jobs_server.erl and jobs_queue.erl, Ulf Wiger, Apache-2.0).
// This owns one frontend queue, not the native global jobs server/samplers.
use crate::configuration::{resolution::Resolved, schema_default};
pub use ae_sync::jobs::{Error, Handle, Lease, Limits, Status};
use num_bigint::BigInt;
use num_traits::Zero;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Policy {
    pub counter: Option<BigInt>,
    pub rate: Option<BigInt>,
    pub max_size: Option<BigInt>,
    pub max_time_ms: Option<BigInt>,
}
impl Default for Policy {
    fn default() -> Self {
        Self {
            counter: Some(10.into()),
            rate: None,
            max_size: Some(5.into()),
            max_time_ms: None,
        }
    }
}
impl Policy {
    pub fn resolve(resolved: &Resolved<'_>) -> Result<Self, Error> {
        Self::resolve_named(resolved, "sc_ws_handlers")
    }
    pub(crate) fn resolve_named(resolved: &Resolved<'_>, queue: &str) -> Result<Self, Error> {
        let parameter = |name| {
            let path = ["regulators", queue, name];
            // aec_jobs_queues:param ignores a field without a schema default.
            let Some(default) = schema_default(&path) else {
                return Ok(None);
            };
            let value = resolved
                .get(&path)
                .map_err(|_| Error::Configuration)?
                .unwrap_or(default);
            let integer: BigInt = value
                .as_number()
                .and_then(|n| n.to_string().parse().ok())
                .ok_or(Error::Configuration)?;
            Ok::<_, Error>((!integer.is_zero()).then_some(integer))
        };
        let counter = parameter("counter")?;
        let mut rate = parameter("rate")?;
        if counter.is_none() && rate.is_none() {
            rate = Some(10.into());
        }
        Ok(Self {
            counter,
            rate,
            max_size: parameter("max_size")?,
            max_time_ms: parameter("max_time")?,
        })
    }
}

impl Policy {
    pub(crate) fn parameters(self) -> ae_sync::jobs::Policy {
        ae_sync::jobs::Policy {
            counter: self.counter,
            rate: self.rate,
            max_size: self.max_size,
            max_time_ms: self.max_time_ms,
        }
    }
}
pub struct Owner(ae_sync::jobs::Owner);
impl Owner {
    pub fn new(policy: Policy, limits: Limits) -> Result<Self, Error> {
        ae_sync::jobs::Owner::new(policy.parameters(), limits).map(Self)
    }
    pub fn handle(&self) -> Handle {
        self.0.handle()
    }
    pub fn close(&self) {
        self.0.close();
    }
    pub async fn shutdown(self) {
        self.0.shutdown().await;
    }
    pub async fn finish(&self) {
        self.0.finish().await;
    }
}

#[cfg(test)]
mod tests;
