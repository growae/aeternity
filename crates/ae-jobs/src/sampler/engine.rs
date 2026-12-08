//! Private common scheduling and retained join custody; callers select callbacks.
use super::{Error, Subscription, Timing, subscription};
use crate::feedback;
use num_bigint::BigInt;
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{
    sync::{Mutex as AsyncMutex, mpsc, watch},
    task::JoinHandle,
    time::Instant,
};
mod delayed;

pub(super) trait Callback: Send + 'static {
    type Value: Clone + Send + 'static;
    type SampleError: Copy + Send + 'static;
    type Report: Clone + Default + Send + Sync + 'static;
    fn sample(&mut self) -> Result<(), Self::SampleError>;
    fn latest(&self) -> Option<&Self::Value>;
    fn history_len(&self) -> usize;
    fn report(&self) -> Self::Report;
    /// Native false/error calculation folds clear modified while retaining the
    /// prior report. Fixed public calculators always return Some, including
    /// after a failed sample; None is an internal control, not a plugin API.
    fn calculate(&self) -> Option<Self::Report> {
        Some(self.report())
    }
    fn publish(
        &self,
        feedback: &feedback::Handle,
        report: &Self::Report,
    ) -> Result<(), feedback::Error>;
}
#[derive(Clone, Debug)]
pub(super) struct Status<V, E, R = BigInt> {
    pub samples: u64,
    pub successful: u64,
    pub sample_errors: u64,
    pub reports: u64,
    pub redundant_reports: u64,
    pub history_len: usize,
    pub latest: Option<V>,
    pub report: R,
    pub modified: bool,
    pub last_sample_error: Option<E>,
    pub failure: Option<Error>,
    pub closed: bool,
    pub joined: bool,
}
impl<V, E, R: Default> Default for Status<V, E, R> {
    fn default() -> Self {
        Self {
            samples: 0,
            successful: 0,
            sample_errors: 0,
            reports: 0,
            redundant_reports: 0,
            history_len: 0,
            latest: None,
            report: R::default(),
            modified: false,
            last_sample_error: None,
            failure: None,
            closed: false,
            joined: false,
        }
    }
}
struct Shared<V, E, R> {
    closed: AtomicBool,
    stop: watch::Sender<bool>,
    status: Mutex<Status<V, E, R>>,
    subscriptions: Arc<subscription::Registry<R>>,
}
impl<V, E, R> Shared<V, E, R> {
    fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.status.lock().unwrap_or_else(|e| e.into_inner()).closed = true;
        self.subscriptions.close();
        self.stop.send_replace(true);
    }
    fn failed(&self, error: Error) {
        self.status
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .failure = Some(error);
        self.close();
    }
}
#[derive(Clone, Copy)]
enum Event {
    Sample,
    Report,
}
pub(super) struct Handle<V, E, R = BigInt> {
    sender: mpsc::Sender<Event>,
    shared: Arc<Shared<V, E, R>>,
}
impl<V: Clone, E: Copy, R: Clone> Clone for Handle<V, E, R> {
    fn clone(&self) -> Self {
        Self {
            sender: self.sender.clone(),
            shared: self.shared.clone(),
        }
    }
}
impl<V: Clone, E: Copy, R: Clone> Handle<V, E, R> {
    pub fn status(&self) -> Status<V, E, R> {
        self.shared
            .status
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
    /// Like an ordinary trigger_sample cast: admission means queued, not sampled.
    /// Close may discard queued events; finish joins all in-progress callbacks.
    pub fn trigger(&self) -> Result<(), Error> {
        if self.shared.closed.load(Ordering::Acquire) {
            return Err(Error::Closed);
        }
        self.sender.try_send(Event::Sample).map_err(|e| match e {
            mpsc::error::TrySendError::Full(_) => Error::Capacity,
            mpsc::error::TrySendError::Closed(_) => Error::Closed,
        })
    }
    pub fn subscribe(&self) -> Result<Subscription<R>, Error> {
        self.shared.subscriptions.subscribe()
    }
    pub fn close(&self) {
        self.shared.close();
    }
}
struct Tasks {
    ticker: JoinHandle<Result<(), Error>>,
    worker: JoinHandle<Result<(), Error>>,
    ticker_result: Option<Result<(), Error>>,
    worker_result: Option<Result<(), Error>>,
}
pub(super) struct Owner<
    V: Clone + Send + 'static,
    E: Copy + Send + 'static,
    R: Clone + Default + Send + Sync + 'static = BigInt,
> {
    handle: Handle<V, E, R>,
    tasks: AsyncMutex<Tasks>,
}
impl<
    V: Clone + Send + 'static,
    E: Copy + Send + 'static,
    R: Clone + Default + Send + Sync + 'static,
> Owner<V, E, R>
{
    pub(super) fn start<C: Callback<Value = V, SampleError = E, Report = R>>(
        runtime: tokio::runtime::Handle,
        callback: C,
        feedback: feedback::Handle,
        pending_events: usize,
        timing: Timing,
    ) -> Result<Self, Error> {
        let now = Instant::now();
        let period = timing.sample_interval();
        let delay = timing.update_delay();
        let first = now.checked_add(period).ok_or(Error::Clock)?;
        now.checked_add(delay).ok_or(Error::Clock)?;
        let (sender, receiver) = mpsc::channel(pending_events);
        let (stop, _) = watch::channel(false);
        let shared = Arc::new(Shared {
            closed: AtomicBool::new(false),
            stop,
            status: Mutex::new(Status::default()),
            subscriptions: Arc::new(subscription::Registry::new(pending_events)),
        });
        let (ticker, reports) = if delay.is_zero() {
            (
                runtime.spawn(tick(shared.clone(), sender.clone(), first, period)),
                None,
            )
        } else {
            let (reports, requests) = mpsc::channel(pending_events);
            (
                runtime.spawn(delayed::tick(
                    shared.clone(),
                    sender.clone(),
                    first,
                    period,
                    requests,
                )),
                Some((reports, delay)),
            )
        };
        let worker = runtime.spawn(work(
            shared.clone(),
            sender.clone(),
            receiver,
            callback,
            feedback,
            reports,
        ));
        Ok(Self {
            handle: Handle { sender, shared },
            tasks: AsyncMutex::new(Tasks {
                ticker,
                worker,
                ticker_result: None,
                worker_result: None,
            }),
        })
    }
    pub fn handle(&self) -> Handle<V, E, R> {
        self.handle.clone()
    }
    pub fn close(&self) {
        self.handle.close();
    }
    pub async fn finish(&self) -> Result<(), Error> {
        self.close();
        let mut tasks = self.tasks.lock().await;
        // Retain both JoinHandles across cancellation; attempt both joins even
        // if one task returned an error. The feedback gate remains caller-owned.
        if tasks.ticker_result.is_none() {
            tasks.ticker_result = Some(
                (&mut tasks.ticker)
                    .await
                    .map_err(|_| Error::Driver)
                    .and_then(|r| r),
            );
        }
        if tasks.worker_result.is_none() {
            tasks.worker_result = Some(
                (&mut tasks.worker)
                    .await
                    .map_err(|_| Error::Driver)
                    .and_then(|r| r),
            );
        }
        let result = tasks
            .worker_result
            .unwrap()
            .and(tasks.ticker_result.unwrap());
        let mut status = self
            .handle
            .shared
            .status
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        status.joined = true;
        if let Err(error) = result {
            status.failure = Some(error);
        }
        result
    }
}
impl<
    V: Clone + Send + 'static,
    E: Copy + Send + 'static,
    R: Clone + Default + Send + Sync + 'static,
> Drop for Owner<V, E, R>
{
    fn drop(&mut self) {
        self.close();
        let tasks = self.tasks.get_mut();
        tasks.ticker.abort();
        tasks.worker.abort();
    }
}

async fn tick<V: Clone + Send + 'static, E: Copy + Send + 'static, R: Clone + Send + 'static>(
    shared: Arc<Shared<V, E, R>>,
    sender: mpsc::Sender<Event>,
    mut next: Instant,
    period: Duration,
) -> Result<(), Error> {
    let mut stop = shared.stop.subscribe();
    loop {
        if shared.closed.load(Ordering::Acquire) {
            return Ok(());
        }
        tokio::select! {
            biased;
            _ = stop.changed() => return Ok(()),
            _ = tokio::time::sleep_until(next) => {},
        }
        if shared.closed.load(Ordering::Acquire) {
            return Ok(());
        }
        if let Err(error) = sender.try_send(Event::Sample) {
            let error = match error {
                mpsc::error::TrySendError::Full(_) => Error::Capacity,
                mpsc::error::TrySendError::Closed(_) => Error::Closed,
            };
            shared.failed(error);
            return Err(error);
        }
        next = match next.checked_add(period) {
            Some(next) => next,
            None => {
                shared.failed(Error::Clock);
                return Err(Error::Clock);
            }
        };
        // Absolute cadence: an overdue next deadline remains due. No skipped
        // samples or completion-relative rearming; exact native interleaving of
        // independently spawned trigger casts still requires runtime evidence.
        tokio::task::yield_now().await;
    }
}

async fn work<C: Callback>(
    shared: Arc<Shared<C::Value, C::SampleError, C::Report>>,
    sender: mpsc::Sender<Event>,
    mut receiver: mpsc::Receiver<Event>,
    mut callback: C,
    feedback: feedback::Handle,
    reports: Option<(mpsc::Sender<delayed::Report>, Duration)>,
) -> Result<(), Error> {
    let mut stop = shared.stop.subscribe();
    let mut modified = false;
    let mut report = C::Report::default();
    loop {
        if shared.closed.load(Ordering::Acquire) {
            return Ok(());
        }
        let event = tokio::select! {
            biased;
            _ = stop.changed() => return Ok(()),
            event = receiver.recv() => match event { Some(e) => e, None => return Ok(()) },
        };
        match event {
            Event::Sample => {
                // No sampler mutex is held while the supplied sampler callback runs.
                // A synchronous adapter must return for orderly shutdown to join.
                let result = callback.sample();
                modified = match callback.calculate() {
                    Some(next) => {
                        report = next;
                        true
                    }
                    None => false,
                };
                {
                    let mut status = shared.status.lock().unwrap_or_else(|e| e.into_inner());
                    status.samples = status.samples.saturating_add(1);
                    match result {
                        Ok(()) => {
                            status.successful = status.successful.saturating_add(1);
                            status.last_sample_error = None;
                        }
                        Err(e) => {
                            status.sample_errors = status.sample_errors.saturating_add(1);
                            status.last_sample_error = Some(e);
                        }
                    }
                    status.history_len = callback.history_len();
                    status.latest = callback.latest().cloned();
                    status.report = report.clone();
                    status.modified = modified;
                }
                if shared.closed.load(Ordering::Acquire) {
                    return Ok(());
                }
                if !modified {
                    continue;
                }
                // Each successful calculation creates its own later update. The
                // default path is unchanged; delayed updates reserve a slot in
                // this same event allowance without awaiting our own mailbox.
                let queued = match &reports {
                    Some((reports, delay)) => delayed::schedule(&sender, reports, *delay),
                    None => sender.try_send(Event::Report).map_err(|error| match error {
                        mpsc::error::TrySendError::Full(_) => Error::Capacity,
                        mpsc::error::TrySendError::Closed(_) => Error::Closed,
                    }),
                };
                if let Err(error) = queued {
                    shared.failed(error);
                    return Err(error);
                }
            }
            Event::Report => {
                if !modified {
                    let mut status = shared.status.lock().unwrap_or_else(|e| e.into_inner());
                    status.redundant_reports = status.redundant_reports.saturating_add(1);
                    continue;
                }
                modified = false;
                shared
                    .status
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .modified = false;
                // Serialize membership/closure with this synchronous commit.
                // Notifications become visible only after feedback and status;
                // no subscription lock spans an await or source callback.
                let result = shared.subscriptions.publish(&report, || {
                    callback
                        .publish(&feedback, &report)
                        .map_err(Error::Feedback)?;
                    let mut status = shared.status.lock().unwrap_or_else(|e| e.into_inner());
                    status.reports = status.reports.saturating_add(1);
                    Ok(())
                });
                if let Err(error) = result {
                    shared.failed(error);
                    return Err(error);
                }
            }
        }
    }
}
