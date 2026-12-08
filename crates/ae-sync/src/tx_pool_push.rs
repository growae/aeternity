// Ordinary Received cache misses only. Application queue/sampler ownership and
// votes are separate: callers inject the same queue handle when wiring services.
use crate::{
    blocking, jobs,
    observe::registry::{
        self, Value,
        queues::{self, Outcome, Queue},
    },
};
use ae_mempool::pool::Signed;
use ae_storage::pool::{Submission, worker};
use std::{
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::{
    runtime::Handle,
    sync::{oneshot, watch},
    task::JoinSet,
    time::Instant,
};
const CALLBACK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

#[derive(Clone)]
enum QueueHandle {
    Static(jobs::Handle),
    Feedback(jobs::feedback::Handle),
}
#[derive(Clone)]
pub struct Regulator {
    queue: QueueHandle,
    metrics: Arc<Mutex<Metrics>>,
}
#[derive(Default)]
struct Metrics {
    generation: u64,
    current: Option<registry::Client>,
}
// One connection generation owns this token. Late bind/drop from an old group
// cannot overwrite or clear a replacement's registry; queue ownership is separate.
pub(crate) struct RegistryBinding {
    state: Arc<Mutex<Metrics>>,
    generation: u64,
}
impl RegistryBinding {
    pub(crate) fn bind(&self, metrics: Option<registry::Client>) -> Result<(), Error> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.generation != self.generation {
            return Err(Error::Configuration);
        }
        state.current = metrics;
        Ok(())
    }
}
impl Drop for RegistryBinding {
    fn drop(&mut self) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.generation == self.generation {
            state.current = None;
        }
    }
}
impl Regulator {
    pub fn new(queue: jobs::Handle) -> Self {
        Self {
            queue: QueueHandle::Static(queue),
            metrics: Arc::new(Mutex::new(Metrics::default())),
        }
    }
    pub fn with_feedback(queue: jobs::feedback::Handle) -> Self {
        Self {
            queue: QueueHandle::Feedback(queue),
            metrics: Arc::new(Mutex::new(Metrics::default())),
        }
    }
    pub fn with_registry(self, metrics: registry::Client) -> Result<Self, Error> {
        self.bind_registry(metrics)?;
        Ok(self)
    }
    pub(crate) fn bind_registry(&self, metrics: registry::Client) -> Result<(), Error> {
        let mut current = self.metrics.lock().unwrap_or_else(|e| e.into_inner());
        if current.current.is_some() {
            return Err(Error::Configuration);
        }
        current.current = Some(metrics);
        Ok(())
    }
    pub(crate) fn registry_binding(&self) -> Result<RegistryBinding, Error> {
        let mut state = self.metrics.lock().unwrap_or_else(|e| e.into_inner());
        state.generation = state
            .generation
            .checked_add(1)
            .ok_or(Error::Configuration)?;
        Ok(RegistryBinding {
            state: self.metrics.clone(),
            generation: state.generation,
        })
    }
    async fn ask(&self) -> Result<jobs::Lease, Error> {
        let start = microseconds();
        let result = match &self.queue {
            QueueHandle::Static(queue) => queue.ask().await.map_err(Error::Regulator),
            QueueHandle::Feedback(queue) => queue.ask().await.map_err(|error| match error {
                jobs::feedback::Error::Queue(error) => Error::Regulator(error),
                error => Error::Feedback(error),
            }),
        };
        let outcome = match &result {
            Ok(_) => Some(Outcome::Accepted),
            Err(Error::Regulator(jobs::Error::Rejected | jobs::Error::Timeout)) => {
                Some(Outcome::Rejected)
            }
            Err(_) => None,
        };
        // Snapshot the current output owner after ask completes. No registry
        // lock spans queue waiting or either best-effort metrics call.
        let metrics = self
            .metrics
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .current
            .clone();
        if let (Some(metrics), Some(outcome)) = (metrics, outcome) {
            // Native log_outcome updates wait before counter, before callback.
            let _ = metrics.update(
                &queues::name(Queue::TxPoolPush, outcome, true),
                &Value::Integer((microseconds() - start).into()),
            );
            let _ = metrics.update(
                &queues::name(Queue::TxPoolPush, outcome, false),
                &Value::Integer(1.into()),
            );
        }
        result
    }
}
fn microseconds() -> i128 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(value) => value.as_micros() as i128,
        Err(error) => -(error.duration().as_micros() as i128),
    }
}
#[derive(Debug)]
pub enum Error {
    Configuration,
    Blocking(blocking::Error),
    Worker(worker::Error),
    Regulator(jobs::Error),
    Feedback(jobs::feedback::Error),
    Cancelled,
}
type Completion = std::result::Result<Submission, Error>;
type Deferred = blocking::Deferred<Completion>;
struct State {
    regulator: Regulator,
    stop: watch::Sender<bool>,
    tasks: Mutex<JoinSet<()>>,
}
#[derive(Clone)]
pub(crate) struct Driver(Arc<State>);
pub(crate) struct Owner(Driver);
impl Owner {
    pub(crate) fn new(regulator: Regulator) -> Self {
        Self(Driver(Arc::new(State {
            regulator,
            stop: watch::channel(false).0,
            tasks: Mutex::new(JoinSet::new()),
        })))
    }
    pub(crate) fn driver(&self) -> Driver {
        self.0.clone()
    }
    pub(crate) async fn finish(&self, jobs: &blocking::Pool) {
        self.0.0.stop.send_replace(true);
        // Deferred retains its original WorkGuard across queued admission and
        // accepted callback completion. No blocking worker waits on jobs:ask.
        jobs.drain().await;
        let mut tasks =
            std::mem::take(&mut *self.0.0.tasks.lock().unwrap_or_else(|e| e.into_inner()));
        while tasks.join_next().await.is_some() {}
    }
}
impl Drop for Owner {
    fn drop(&mut self) {
        self.0.0.stop.send_replace(true);
    }
}
pub(crate) struct Ticket {
    pending: blocking::Pending<Completion>,
    timeout: Option<oneshot::Receiver<()>>,
    cancelled: watch::Sender<bool>,
}
impl Future for Ticket {
    type Output = Completion;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Completion> {
        // Once the owner has selected timeout, later observer polling cannot
        // turn that callback outcome back into success. Ready receipts win in
        // the owner's biased selection before it sends this signal.
        if let Some(timeout) = &mut self.timeout {
            match Pin::new(timeout).poll(cx) {
                Poll::Ready(Ok(())) => {
                    return Poll::Ready(Err(Error::Worker(worker::Error::Timeout)));
                }
                Poll::Ready(Err(_)) => self.timeout = None,
                Poll::Pending => (),
            }
        }
        Pin::new(&mut self.pending)
            .poll(cx)
            .map(|result| result.map_err(Error::Blocking).and_then(|value| value))
    }
}
impl Drop for Ticket {
    fn drop(&mut self) {
        self.cancelled.send_replace(true);
    }
}
async fn cancelled(signal: &mut watch::Receiver<bool>) {
    while !*signal.borrow_and_update() {
        if signal.changed().await.is_err() {
            break;
        }
    }
}
impl Driver {
    pub(crate) fn submit(
        &self,
        reservation: blocking::Reservation,
        executor: blocking::Executor,
        client: worker::Client,
        transaction: Arc<Signed>,
    ) -> std::result::Result<Ticket, blocking::Error> {
        let runtime = Handle::current();
        let owner = self.clone();
        let (cancel, observer) = watch::channel(false);
        let (timed_out, timeout) = oneshot::channel();
        let pending = reservation.deferred(move |task| {
            if task.cancellation().cancelled() || *owner.0.stop.borrow() {
                task.complete(Err(Error::Cancelled));
                return;
            }
            match client.prepare_received(transaction) {
                Err(error) => task.complete(Err(Error::Worker(error))),
                Ok(worker::Received::Cached(ticket)) => owner.complete(&runtime, task, ticket, None),
                Ok(worker::Received::Miss(miss)) => {
                    let next = owner.clone();
                    let resume = runtime.clone();
                    owner.spawn(&runtime, async move {
                        let mut observer = observer;
                        let mut stop = next.0.stop.subscribe();
                        let lease = tokio::select! {
                            biased;
                            _ = cancelled(&mut stop) => { task.complete(Err(Error::Cancelled)); return; },
                            _ = cancelled(&mut observer) => { task.complete(Err(Error::Cancelled)); return; },
                            result = next.0.regulator.ask() => match result {
                                Ok(lease) => lease,
                                Err(error) => { task.complete(Err(error)); return; },
                            },
                        };
                        // Once admitted, the exact callback is owned independently
                        // of its observer, including encoding and local refusal.
                        task.schedule(&executor, move |task| {
                            let result = miss.prepare_call().and_then(worker::PreparedReceived::submit);
                            match result {
                                Ok(ticket) => {
                                    // The mailbox has accepted the exact mutation. Sample
                                    // the captured runtime clock after enqueue, not before
                                    // caller preflight and not when its observer polls.
                                    let submitted = { let _entered = resume.enter(); Instant::now() };
                                    next.complete_timed(&resume, task, ticket, Some(lease), Some((submitted, timed_out)));
                                },
                                Err(error) => { drop(lease); task.complete(Err(Error::Worker(error))); },
                            }
                        });
                    });
                },
            }
        })?;
        Ok(Ticket {
            pending,
            timeout: Some(timeout),
            cancelled: cancel,
        })
    }
    fn spawn(&self, runtime: &Handle, future: impl Future<Output = ()> + Send + 'static) {
        let mut tasks = self.0.tasks.lock().unwrap_or_else(|e| e.into_inner());
        // Completed handles do not accumulate with traffic. Live tasks are
        // bounded by original blocking reservations, never an extra inbox.
        while tasks.try_join_next().is_some() {}
        tasks.spawn_on(future, runtime);
    }
    fn complete(
        &self,
        runtime: &Handle,
        task: Deferred,
        ticket: impl Future<Output = std::result::Result<Submission, worker::Error>> + Send + 'static,
        lease: Option<jobs::Lease>,
    ) {
        self.complete_timed(runtime, task, ticket, lease, None);
    }
    fn complete_timed(
        &self,
        runtime: &Handle,
        task: Deferred,
        ticket: impl Future<Output = std::result::Result<Submission, worker::Error>> + Send + 'static,
        lease: Option<jobs::Lease>,
        timeout: Option<(Instant, oneshot::Sender<()>)>,
    ) {
        let custody = self.clone();
        self.spawn(runtime, async move {
            let mut ticket = std::pin::pin!(ticket);
            let result = if let Some((submitted, timed_out)) = timeout {
                tokio::select! {
                    biased;
                    result = &mut ticket => { drop(lease); result },
                    _ = tokio::time::sleep_until(submitted + CALLBACK_TIMEOUT) => {
                        // OTP performs a final receive0 after its timer fires.
                        // Poll once without waiting: a receipt may have become
                        // ready after select's first poll but before expiry.
                        let ready = std::future::poll_fn(|cx| Poll::Ready(ticket.as_mut().poll(cx))).await;
                        drop(lease);
                        match ready {
                            Poll::Ready(result) => result,
                            Poll::Pending => {
                                // Release only the jobs lease. The exact accepted
                                // receipt, Deferred credits and WorkGuard remain
                                // owned until the underlying mutation settles.
                                let _ = timed_out.send(());
                                ticket.await
                            },
                        }
                    },
                }
            } else {
                let result = ticket.await;
                drop(lease);
                result
            };
            // Unread normal responses retain original credits, never the lease.
            task.complete(result.map_err(Error::Worker));
            drop(custody);
        });
    }
}
#[cfg(test)]
mod tests;

// The same queue owner also covers both native vote origins.
pub(crate) mod votes;
