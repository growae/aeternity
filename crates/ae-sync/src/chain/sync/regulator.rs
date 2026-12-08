// aec_sync:delayed_run_job and aec_jobs_queues:run at fa2a6d7.
use crate::{
    jobs,
    observe::registry::{
        self, Value,
        queues::{self, Outcome, Queue},
    },
};
use std::{
    sync::{Arc, OnceLock},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

// This native continuation delay is independent of local capacity retries.
pub(super) const BREAK_DELAY: Duration = Duration::from_secs(5);

pub fn default_policy() -> jobs::Policy {
    jobs::Policy {
        counter: Some(10.into()),
        rate: None,
        max_size: None,
        max_time_ms: None,
    }
}
#[derive(Clone)]
pub struct Regulator {
    queue: jobs::Handle,
    metrics: Arc<OnceLock<registry::Client>>,
}
impl Regulator {
    pub fn new(queue: jobs::Handle) -> Self {
        Self {
            queue,
            metrics: Arc::new(OnceLock::new()),
        }
    }
    pub fn with_registry(self, client: registry::Client) -> Result<Self, super::Error> {
        self.bind_registry(client)?;
        Ok(self)
    }
    pub(crate) fn bind_registry(&self, client: registry::Client) -> Result<(), super::Error> {
        self.metrics
            .set(client)
            .map_err(|_| super::Error::Configuration)
    }
    pub fn handle(&self) -> jobs::Handle {
        self.queue.clone()
    }
    pub(super) async fn raw(&self) -> Result<jobs::Lease, super::Error> {
        self.queue.ask().await.map_err(super::Error::Regulator)
    }
    pub(super) async fn resume(&self) -> Result<jobs::Lease, super::Error> {
        delayed(&self.queue, microseconds, |outcome, wait| {
            if let Some(client) = self.metrics.get() {
                publish(outcome, wait, |name, value| client.update(name, value));
            }
        })
        .await
        .map_err(super::Error::Regulator)
    }
}
fn microseconds() -> i128 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(d) => d.as_micros() as i128,
        Err(e) => -(e.duration().as_micros() as i128),
    }
}
fn publish(
    outcome: Outcome,
    wait: i128,
    mut update: impl FnMut(&crate::routing::Name, &Value) -> Result<(), registry::Error>,
) {
    let _ = update(
        &queues::name(Queue::SyncTasks, outcome, true),
        &Value::Integer(wait.into()),
    );
    let _ = update(
        &queues::name(Queue::SyncTasks, outcome, false),
        &Value::Integer(1.into()),
    );
}
async fn delayed(
    handle: &jobs::Handle,
    now: impl Fn() -> i128,
    record: impl FnOnce(Outcome, i128),
) -> Result<jobs::Lease, jobs::Error> {
    // The timer is outside ask timing and queue occupancy. Dropping this future
    // during the delay creates no request or invented native outcome.
    tokio::time::sleep(BREAK_DELAY).await;
    observe(handle, now, record).await
}
async fn observe(
    handle: &jobs::Handle,
    now: impl Fn() -> i128,
    record: impl FnOnce(Outcome, i128),
) -> Result<jobs::Lease, jobs::Error> {
    let start = now();
    let result = handle.ask().await;
    let outcome = match &result {
        Ok(_) => Some(Outcome::Accepted),
        Err(jobs::Error::Rejected | jobs::Error::Timeout) => Some(Outcome::Rejected),
        Err(jobs::Error::Configuration | jobs::Error::Capacity | jobs::Error::Closed) => None,
    };
    if let Some(outcome) = outcome {
        record(outcome, now() - start);
    }
    result
}
#[cfg(test)]
mod tests;
