// aec_jobs_queues:run/log_outcome and aec_sync:enqueue(tx) at fa2a6d7.
use crate::{
    jobs,
    observe::registry::{
        self, Value,
        queues::{self, Outcome, Queue},
    },
};
use std::sync::{Arc, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};

pub fn default_policy() -> jobs::Policy {
    jobs::Policy {
        counter: Some(5.into()),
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
    pub(super) async fn ask(&self) -> Result<jobs::Lease, super::Error> {
        observe(&self.queue, microseconds, |outcome, wait| {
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
        &queues::name(Queue::SyncGossip, outcome, true),
        &Value::Integer(wait.into()),
    );
    let _ = update(
        &queues::name(Queue::SyncGossip, outcome, false),
        &Value::Integer(1.into()),
    );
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
mod tests {
    use super::*;
    use std::{
        cell::{Cell, RefCell},
        task::Poll,
    };
    #[tokio::test(start_paused = true)]
    async fn actual_queue_results_preserve_signed_wait_order_refusal_and_cancellation() {
        let policy = jobs::Policy {
            counter: Some(1.into()),
            max_size: Some(1.into()),
            max_time_ms: Some(1.into()),
            ..default_policy()
        };
        let owner = jobs::Owner::new(policy, Default::default()).unwrap();
        let handle = owner.handle();
        let clock = Cell::new(8i128);
        let calls = RefCell::new(vec![]);
        let record = |outcome, wait| {
            publish(outcome, wait, |name, value| {
                calls.borrow_mut().push((name.clone(), value.clone()));
                Err(registry::Error::Busy)
            })
        };
        let lease = observe(
            &handle,
            || {
                let n = clock.get();
                clock.set(n - 5);
                n
            },
            record,
        )
        .await
        .unwrap();
        assert_eq!(
            *calls.borrow(),
            vec![
                (
                    queues::name(Queue::SyncGossip, Outcome::Accepted, true),
                    Value::Integer((-5).into())
                ),
                (
                    queues::name(Queue::SyncGossip, Outcome::Accepted, false),
                    Value::Integer(1.into())
                ),
            ]
        );
        assert_eq!(handle.status().active, 1);
        let cancelled = Cell::new(false);
        let mut waiting = Box::pin(observe(&handle, || 0, |_, _| cancelled.set(true)));
        assert!(
            std::future::poll_fn(|cx| Poll::Ready(std::future::Future::poll(waiting.as_mut(), cx)))
                .await
                .is_pending()
        );
        calls.borrow_mut().clear();
        assert!(matches!(
            observe(&handle, || 0, record).await,
            Err(jobs::Error::Rejected)
        ));
        assert_eq!(
            calls.borrow()[0].0,
            queues::name(Queue::SyncGossip, Outcome::Rejected, true)
        );
        assert_eq!(
            calls.borrow()[1].0,
            queues::name(Queue::SyncGossip, Outcome::Rejected, false)
        );
        drop(waiting);
        assert!(!cancelled.get());
        assert_eq!(handle.status().waiting, 0);
        calls.borrow_mut().clear();
        let mut timed = Box::pin(observe(&handle, || 0, record));
        assert!(
            std::future::poll_fn(|cx| Poll::Ready(std::future::Future::poll(timed.as_mut(), cx)))
                .await
                .is_pending()
        );
        tokio::time::advance(std::time::Duration::from_millis(2)).await;
        assert!(matches!(timed.await, Err(jobs::Error::Timeout)));
        assert_eq!(calls.borrow().len(), 2);
        assert_eq!(
            calls.borrow()[1].0,
            queues::name(Queue::SyncGossip, Outcome::Rejected, false)
        );
        owner.close();
        assert!(matches!(
            observe(
                &handle,
                || 0,
                |_, _| panic!("local close is no native result")
            )
            .await,
            Err(jobs::Error::Closed)
        ));
        drop(lease);
        owner.finish().await;
        assert_eq!(handle.status().active, 0);
    }
}
