use super::{Data, FIRST_UPDATE, Point, Probe, Statistics, TRIGGERS, UPDATE_INTERVAL};
use crate::observe::{registry, reporter};
use crate::routing::Name;
use num_bigint::BigInt;
use std::{
    collections::VecDeque,
    future::Future,
    pin::Pin,
    sync::{Arc, Condvar, Mutex, Weak},
    task::{Context, Poll},
    time::Instant,
};
use tokio::sync::oneshot;
mod owner;
use owner::Engine;
pub use owner::Owner;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceError {
    Unavailable,
    Invalid,
    Failed,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OutputError {
    Unavailable,
    Registry(registry::Error),
    Failed,
    Panicked,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    Closed,
    Busy,
    Limit,
    Spawn,
    Sequence,
    Panicked,
    Source(SourceError),
    Output(OutputError),
    Callback(super::Error),
}
impl From<super::Error> for Error {
    fn from(value: super::Error) -> Self {
        Self::Callback(value)
    }
}

/// Dropping a registration must release this owner's event subscription.
pub trait Registration: Send {}
impl<T: Send> Registration for T {}

/// Calls run on the owned callback thread. Implementations must be bounded and
/// must not synchronously wait for this thread's Client. Registration may post
/// events immediately; those events are queued until initialization finishes.
pub trait Source: Send + Sync {
    fn statistics(&self) -> Result<Statistics, SourceError>;
    fn register(
        &self,
        client: Client,
        triggers: &'static [(&'static str, Option<u64>)],
    ) -> Result<Box<dyn Registration>, SourceError>;
}
pub trait Output: Send + Sync {
    fn ensure(&self, name: &Name) -> Result<(), OutputError>;
    fn emit(&self, point: &Point, value: &BigInt) -> Result<(), OutputError>;
}

/// Gauge output does not retain the registry or register a synthetic probe.
/// The native `updates` atom is not a metric-name list; try_update ignores that
/// invalid name. Typed probe reads still expose the event counter explicitly.
pub struct RegistryOutput(Weak<registry::Store>);
impl RegistryOutput {
    pub fn new(store: &Arc<registry::Store>) -> Self {
        Self(Arc::downgrade(store))
    }
}
impl Output for RegistryOutput {
    fn ensure(&self, name: &Name) -> Result<(), OutputError> {
        self.0
            .upgrade()
            .ok_or(OutputError::Unavailable)?
            .ensure(name, registry::Kind::Gauge, true)
            .map_err(OutputError::Registry)
    }
    fn emit(&self, point: &Point, value: &BigInt) -> Result<(), OutputError> {
        let Point::List(name) = point else {
            return Ok(());
        };
        self.0
            .upgrade()
            .ok_or(OutputError::Unavailable)?
            .update(name, &registry::Value::Integer(value.clone()))
            .map_err(OutputError::Registry)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Info {
    pub running: bool,
    pub ready: bool,
    pub closing: bool,
    pub joined: bool,
    pub accepted: u64,
    pub completed: u64,
    pub rejected: u64,
    pub pending: usize,
    pub pending_bytes: usize,
    pub retained_bytes: usize,
    pub source_reads: u64,
    pub refreshes: u64,
    pub timer_fires: u64,
    pub timers_pending: usize,
    pub emitted: u64,
    pub output_errors: u64,
    pub last_output_error: Option<OutputError>,
    pub last_error: Option<Error>,
}
struct Credit {
    shared: Weak<Shared>,
    bytes: usize,
}
impl Drop for Credit {
    fn drop(&mut self) {
        if let Some(shared) = self.shared.upgrade() {
            let mut q = shared.lock();
            q.info.pending -= 1;
            q.info.pending_bytes -= self.bytes;
        }
    }
}
pub struct Ticket<T> {
    receiver: oneshot::Receiver<Result<T, Error>>,
    _credit: Arc<Credit>,
}
impl<T> Ticket<T> {
    pub fn blocking_wait(self) -> Result<T, Error> {
        struct WakeThread(std::thread::Thread);
        impl std::task::Wake for WakeThread {
            fn wake(self: Arc<Self>) {
                self.0.unpark();
            }
            fn wake_by_ref(self: &Arc<Self>) {
                self.0.unpark();
            }
        }
        // Work runs on its own OS thread; registry callers may also be inside
        // an async runtime, where oneshot::blocking_recv would panic.
        let waker = std::task::Waker::from(Arc::new(WakeThread(std::thread::current())));
        let mut context = Context::from_waker(&waker);
        let mut ticket = Box::pin(self);
        loop {
            match ticket.as_mut().poll(&mut context) {
                Poll::Ready(result) => return result,
                Poll::Pending => std::thread::park(),
            }
        }
    }
}
impl<T> Future for Ticket<T> {
    type Output = Result<T, Error>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.receiver)
            .poll(cx)
            .map(|r| r.unwrap_or(Err(Error::Closed)))
    }
}
type Completion = Box<dyn FnOnce() + Send>;
type Action = Box<dyn FnOnce(&mut Engine) -> (Completion, Option<Error>) + Send>;
struct Command {
    admitted: Instant,
    action: Action,
    _credit: Arc<Credit>,
}
struct Queue {
    commands: VecDeque<Command>,
    info: Info,
}
struct Shared {
    queue: Mutex<Queue>,
    wake: Condvar,
    limits: reporter::Limits,
    clock: Arc<dyn reporter::Clock>,
}
impl Shared {
    fn lock(&self) -> std::sync::MutexGuard<'_, Queue> {
        self.queue.lock().unwrap_or_else(|error| error.into_inner())
    }
}
#[derive(Clone)]
pub struct Client(Arc<Shared>);
impl Client {
    pub fn info(&self) -> Info {
        self.0.lock().info.clone()
    }
    pub fn shutdown(&self) {
        let mut q = self.0.lock();
        q.info.closing = true;
        q.info.ready = false;
        self.0.wake.notify_one();
    }
    /// Wake after advancing a supplied clock. The ordinary owner uses a real
    /// monotonic clock and also wakes at each pending deadline automatically.
    pub fn wake(&self) {
        let _q = self.0.lock();
        self.0.wake.notify_one();
    }
    fn points_bytes(&self, points: &[Point]) -> Result<usize, Error> {
        let limits = self.0.limits.report;
        if points.len() > limits.parts {
            return Err(Error::Limit);
        }
        let bytes = points
            .iter()
            .try_fold(32usize, |n, p| -> Result<usize, Error> {
                Ok(n.saturating_add(p.bytes(limits).map_err(|_| Error::Limit)?))
            })?;
        (bytes <= limits.bytes).then_some(bytes).ok_or(Error::Limit)
    }
    fn call<T: Send + 'static>(
        &self,
        input_bytes: usize,
        action: impl FnOnce(&mut Engine) -> Result<T, Error> + Send + 'static,
    ) -> Result<Ticket<T>, Error> {
        // Keep the entire possible response charged while a caller retains an
        // unread receipt. Queue removal alone does not return admission credit.
        let bytes = 128usize
            .saturating_add(input_bytes)
            .saturating_add(self.0.limits.report.bytes);
        let mut q = self.0.lock();
        if q.info.closing || !q.info.running {
            return Err(Error::Closed);
        }
        if q.info.pending >= self.0.limits.requests
            || bytes
                > self
                    .0
                    .limits
                    .pending_bytes
                    .saturating_sub(q.info.pending_bytes)
        {
            q.info.rejected = q.info.rejected.saturating_add(1);
            return Err(Error::Busy);
        }
        let admitted = self.0.clock.now().monotonic;
        let credit = Arc::new(Credit {
            shared: Arc::downgrade(&self.0),
            bytes,
        });
        let (reply, receiver) = oneshot::channel();
        q.commands.push_back(Command {
            admitted,
            _credit: credit.clone(),
            action: Box::new(move |engine| {
                let result = action(engine);
                let error = result.as_ref().err().cloned();
                (
                    Box::new(move || {
                        let _ = reply.send(result);
                    }),
                    error,
                )
            }),
        });
        q.info.accepted = q.info.accepted.saturating_add(1);
        q.info.pending += 1;
        q.info.pending_bytes += bytes;
        self.0.wake.notify_one();
        Ok(Ticket {
            receiver,
            _credit: credit,
        })
    }
    /// Public Exometer default expansion supplies (key,value) pairs as keys,
    /// which match no callback keys. Explicit reads use the original terms.
    pub fn get(&self, points: Option<&[Point]>) -> Result<Ticket<Data>, Error> {
        let bytes = points.map_or(Ok(0), |p| self.points_bytes(p))?;
        let points = points.map(<[Point]>::to_vec);
        self.call(bytes, move |engine| {
            points.map_or_else(
                || Ok(vec![]),
                |p| engine.probe.values(Some(&p)).map_err(Into::into),
            )
        })
    }
    pub fn datapoints(&self) -> Result<Ticket<Data>, Error> {
        self.call(0, |engine| Ok(engine.probe.datapoints()))
    }
    pub fn reset(&self) -> Result<Ticket<()>, Error> {
        self.call(0, Engine::reset)
    }
    pub fn monitor(&self, tag: &str) -> Result<Ticket<()>, Error> {
        let bytes = self.0.limits.atom(tag).map_err(|_| Error::Limit)?;
        let tag = tag.to_owned();
        self.call(bytes, move |engine| {
            engine.probe.monitor(&tag).map_err(Into::into)
        })
    }
    /// The callback's own `update` message, distinct from Exometer sample/update.
    pub fn refresh(&self) -> Result<Ticket<()>, Error> {
        self.call(0, Engine::refresh)
    }
    pub fn sample(&self) -> Result<Ticket<()>, Error> {
        self.call(0, |engine| {
            let _ = engine.probe.sample();
            Ok(())
        })
    }
    pub fn update(&self) -> Result<Ticket<()>, Error> {
        self.call(0, |engine| {
            let _ = engine.probe.update();
            Ok(())
        })
    }
    pub fn set_options(&self, points: &[Point]) -> Result<Ticket<()>, Error> {
        let bytes = self.points_bytes(points)?;
        self.call(bytes, |_| Ok(()))
    }
    /// Private synchronous framework option reply. It returns the filtered
    /// callback data while the original process loop retains its live state.
    pub fn synchronous_options_reply(&self, points: &[Point]) -> Result<Ticket<Data>, Error> {
        let bytes = self.points_bytes(points)?;
        let points = points.to_vec();
        self.call(bytes, move |engine| {
            let mut copy = engine.probe.clone();
            copy.set_datapoints(Some(&points))?;
            Ok(copy.datapoints())
        })
    }
}

#[cfg(test)]
mod tests;
