// aec_jobs_queues:run/log_outcome at fa2a6d7. Opt in only at HTTP wrapper
// boundaries: native WS and GC call jobs:ask directly and emit no outcomes.
use crate::{channels::websocket::jobs, runtime};
use ae_sync::{
    observe::registry::{self, Value, queues},
    routing::Name,
};
use queues::Outcome;
pub(crate) use queues::{entries, install};
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Clone, Copy)]
pub(crate) enum Queue {
    Read,
    Update,
}
fn name(queue: Queue, outcome: Outcome, wait: bool) -> Name {
    let queue = match queue {
        Queue::Read => queues::Queue::HttpRead,
        Queue::Update => queues::Queue::HttpUpdate,
    };
    queues::name(queue, outcome, wait)
}
#[derive(Clone)]
pub(crate) struct Binding {
    client: registry::Client,
    queue: Queue,
}
impl Binding {
    pub(crate) fn for_parent(parent: &runtime::Handle, queue: Queue) -> Option<Self> {
        parent
            .metrics()?
            .registry()
            .map(|client| Self { client, queue })
    }
}
fn microseconds() -> i128 {
    // Duration's u64 seconds fit i128 microseconds, including pre-epoch values.
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(duration) => duration.as_micros() as i128,
        Err(error) => -(error.duration().as_micros() as i128),
    }
}
fn publish(
    queue: Queue,
    outcome: Outcome,
    wait: i128,
    mut update: impl FnMut(&Name, &Value) -> Result<(), registry::Error>,
) {
    // Separate attempts, in native order. A refused histogram must not suppress
    // the counter, and neither refusal changes admission or its owned lease.
    let _ = update(&name(queue, outcome, true), &Value::Integer(wait.into()));
    let _ = update(&name(queue, outcome, false), &Value::Integer(1.into()));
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
        // These are local resource/lifetime failures, not native queue results.
        Err(jobs::Error::Capacity | jobs::Error::Closed | jobs::Error::Configuration) => None,
    };
    if let Some(outcome) = outcome {
        record(outcome, now() - start);
    }
    result
}
pub(crate) async fn ask(
    handle: &jobs::Handle,
    binding: Option<&Binding>,
) -> Result<jobs::Lease, jobs::Error> {
    if let Some(binding) = binding {
        observe(handle, microseconds, |outcome, wait| {
            publish(binding.queue, outcome, wait, |name, value| {
                binding.client.update(name, value)
            });
        })
        .await
    } else {
        handle.ask().await
    }
}

#[cfg(test)]
mod tests;
