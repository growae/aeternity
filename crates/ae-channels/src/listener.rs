use crate::{
    codec::Limits,
    noise::{
        MAX_PROLOGUE, Role,
        connection::Connection,
        session::{Budget, Config as SessionConfig, Session},
    },
    routing::Router,
};
use std::{
    future::{Future, poll_fn},
    net::SocketAddr,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    net::{TcpListener, TcpSocket, TcpStream},
    sync::{OwnedSemaphorePermit, Semaphore, watch},
    task::JoinHandle,
    time::{Instant, timeout_at},
};

mod acceptors;
pub mod manager;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    Configuration,
    Requested,
    Aborted,
    Io(std::io::ErrorKind),
}
impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e.kind())
    }
}

#[derive(Clone)]
pub struct Intake(Arc<Semaphore>);
impl Intake {
    pub fn new(capacity: usize) -> Result<Self, Error> {
        if !(1..=65_536).contains(&capacity) {
            return Err(Error::Configuration);
        }
        Ok(Self(Arc::new(Semaphore::new(capacity))))
    }
    pub fn available(&self) -> usize {
        self.0.available_permits()
    }
}

#[derive(Debug, Clone)]
pub struct Config {
    pub acceptors: usize,
    pub pending_connections: usize,
    pub backlog: u32,
    pub handshake_timeout: Duration,
    pub first_message_timeout: Duration,
    pub route_timeout: Duration,
    pub prologue: Vec<u8>,
    pub limits: Limits,
    pub session: SessionConfig,
    pub diagnostics: Option<Arc<dyn crate::diagnostics::Output>>,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            acceptors: 1,
            pending_connections: 64,
            backlog: 128,
            handshake_timeout: Duration::from_secs(10),
            first_message_timeout: Duration::from_secs(120),
            route_timeout: Duration::from_secs(30),
            prologue: Vec::new(),
            limits: Limits::default(),
            session: SessionConfig::default(),
            diagnostics: None,
        }
    }
}
impl Config {
    fn validate(&self) -> Result<(), Error> {
        if self.acceptors > 4096
            || !(1..=65_536).contains(&self.pending_connections)
            || !(1..=4096).contains(&self.backlog)
            || self.prologue.len() > MAX_PROLOGUE
            || self.limits.message_bytes == 0
        {
            return Err(Error::Configuration);
        }
        for duration in [
            self.handshake_timeout,
            self.first_message_timeout,
            self.route_timeout,
        ] {
            if duration.is_zero() || Instant::now().checked_add(duration).is_none() {
                return Err(Error::Configuration);
            }
        }
        self.session.validate().map_err(|_| Error::Configuration)
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Stats {
    pub accepted: u64,
    pub handed_off: u64,
    pub rejected: u64,
    pub pending: usize,
    // Failed accepts do not count as accepted or rejected connections.
    pub accept_errors: u64,
    // Retired accept or handshake/routing futures; their siblings remain live.
    pub panics: u64,
    pub last_accept_error: Option<std::io::ErrorKind>,
}
struct Lifecycle {
    stats: Stats,
    worker_finished: Option<Error>,
}
struct Shared {
    address: SocketAddr,
    diagnostics: Option<Arc<dyn crate::diagnostics::Output>>,
    live: AtomicBool,
    stop: watch::Sender<bool>,
    terminal: watch::Sender<Option<Error>>,
    lifecycle: Mutex<Lifecycle>,
    changes: Option<watch::Sender<()>>,
}
impl Shared {
    fn observe(&self, event: &'static str, fields: impl FnOnce() -> serde_json::Value) {
        crate::diagnostics::observe(&self.diagnostics, "listener", event, fields);
    }
    fn finish(&self, state: &Lifecycle) {
        if state.stats.pending == 0
            && let Some(reason) = state.worker_finished
        {
            self.observe("finished", || {
                serde_json::json!({
                    "address":self.address.to_string(),"reason":format!("{reason:?}"),
                    "accepted":state.stats.accepted,"handed_off":state.stats.handed_off,
                    "rejected":state.stats.rejected,"pending":state.stats.pending,
                    "accept_errors":state.stats.accept_errors,"panics":state.stats.panics
                })
            });
            self.terminal.send_replace(Some(reason));
            self.changed();
        }
    }
    fn changed(&self) {
        if let Some(changes) = &self.changes {
            changes.send_replace(());
        }
    }
}

// This lease is shared with the session driver. Cancelling a routing future
// cannot return an intake slot while its aborted driver still owns resources.
struct Lease {
    accepted: u64,
    permit: Option<OwnedSemaphorePermit>,
    shared: Arc<Shared>,
    handed_off: bool,
}
impl Drop for Lease {
    fn drop(&mut self) {
        drop(self.permit.take());
        let mut state = self
            .shared
            .lifecycle
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        state.stats.pending -= 1;
        if self.handed_off {
            state.stats.handed_off = state.stats.handed_off.saturating_add(1);
        } else {
            state.stats.rejected = state.stats.rejected.saturating_add(1);
        }
        self.shared.observe("connection_released", || {
            serde_json::json!({
                "accepted":self.accepted,"handed_off":self.handed_off,"pending":state.stats.pending
            })
        });
        self.shared.finish(&state);
    }
}
type Gate = Arc<Mutex<Option<Lease>>>;

#[derive(Clone)]
pub struct Completion(watch::Receiver<Option<Error>>);
impl Completion {
    pub async fn wait(mut self) -> Error {
        loop {
            if let Some(reason) = *self.0.borrow() {
                return reason;
            }
            if self.0.changed().await.is_err() {
                return Error::Aborted;
            }
        }
    }
}
pub struct Listener {
    address: SocketAddr,
    shared: Arc<Shared>,
    task: Option<JoinHandle<Error>>,
}
pub(crate) struct Prepared {
    worker: Worker,
    address: SocketAddr,
    shared: Arc<Shared>,
    runtime: tokio::runtime::Handle,
}
impl Prepared {
    pub(crate) fn local_addr(&self) -> SocketAddr {
        self.address
    }
    pub(crate) fn start(self) -> Listener {
        let Self {
            worker,
            address,
            shared,
            runtime,
        } = self;
        shared.observe(
            "started",
            || serde_json::json!({"address":address.to_string()}),
        );
        let task = runtime.spawn(worker.run());
        Listener {
            address,
            shared,
            task: Some(task),
        }
    }
}
impl Listener {
    pub fn bind(
        address: SocketAddr,
        router: Router,
        budget: Budget,
        intake: Intake,
        config: Config,
    ) -> Result<Self, Error> {
        Self::prepare(address, router, budget, intake, config).map(Prepared::start)
    }
    // Preparing a socket does not spawn work. A rejected manager registration
    // drops this value and closes its socket synchronously, before returning.
    pub(crate) fn prepare(
        address: SocketAddr,
        router: Router,
        budget: Budget,
        intake: Intake,
        config: Config,
    ) -> Result<Prepared, Error> {
        Self::prepare_observed(address, router, budget, intake, config, None)
    }
    pub(crate) fn prepare_observed(
        address: SocketAddr,
        router: Router,
        budget: Budget,
        intake: Intake,
        config: Config,
        changes: Option<watch::Sender<()>>,
    ) -> Result<Prepared, Error> {
        config.validate()?;
        let runtime = tokio::runtime::Handle::try_current().map_err(|_| Error::Configuration)?;
        let mut pending = Vec::new();
        pending
            .try_reserve_exact(config.pending_connections)
            .map_err(|_| Error::Configuration)?;
        let socket = if address.is_ipv4() {
            TcpSocket::new_v4()?
        } else {
            TcpSocket::new_v6()?
        };
        socket.set_reuseaddr(true)?;
        socket.bind(address)?;
        let listener = socket.listen(config.backlog)?;
        let address = listener.local_addr()?;
        let (stop, stopping) = watch::channel(false);
        let shared = Arc::new(Shared {
            address,
            diagnostics: config.diagnostics.as_ref().map(|output| {
                output
                    .for_component("listener")
                    .unwrap_or_else(|| output.clone())
            }),
            live: AtomicBool::new(true),
            stop,
            terminal: watch::channel(None).0,
            lifecycle: Mutex::new(Lifecycle {
                stats: Stats::default(),
                worker_finished: None,
            }),
            changes,
        });
        shared.observe(
            "bound",
            || serde_json::json!({"address":address.to_string()}),
        );
        let listener = Arc::new(listener);
        let accepting = acceptors::Acceptors::new(config.acceptors, &listener);
        let worker = Worker {
            listener,
            accepting,
            pending,
            router,
            budget,
            intake,
            config: Arc::new(config),
            port: address.port(),
            stopping,
            shared: shared.clone(),
            terminal: Terminal {
                shared: shared.clone(),
                reason: Error::Aborted,
            },
        };
        Ok(Prepared {
            worker,
            address,
            shared,
            runtime,
        })
    }
    pub fn local_addr(&self) -> SocketAddr {
        self.address
    }
    pub fn stats(&self) -> Stats {
        self.shared
            .lifecycle
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .stats
    }
    pub fn is_running(&self) -> bool {
        self.shared.live.load(Ordering::Acquire)
    }
    pub fn status(&self) -> Option<Error> {
        *self.shared.terminal.borrow()
    }
    pub fn completion(&self) -> Completion {
        Completion(self.shared.terminal.subscribe())
    }
    pub fn close(&self) {
        let lifecycle = self
            .shared
            .lifecycle
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if self.shared.live.swap(false, Ordering::AcqRel) {
            self.shared.observe(
                "stop_requested",
                || serde_json::json!({"address":self.address.to_string()}),
            );
        }
        drop(lifecycle);
        self.shared.stop.send_replace(true);
        self.shared.changed();
    }
    pub async fn shutdown(mut self) -> Error {
        self.close();
        let _ = self.task.as_mut().expect("owned listener task").await;
        self.completion().wait().await
    }
}
impl Drop for Listener {
    fn drop(&mut self) {
        self.close();
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

struct Terminal {
    shared: Arc<Shared>,
    reason: Error,
}
impl Drop for Terminal {
    fn drop(&mut self) {
        self.shared.live.store(false, Ordering::Release);
        self.shared.changed();
        let mut state = self
            .shared
            .lifecycle
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        state.worker_finished = Some(self.reason);
        self.shared.finish(&state);
    }
}
type Pending = Pin<Box<dyn Future<Output = ()> + Send>>;
struct Worker {
    listener: Arc<TcpListener>,
    accepting: acceptors::Acceptors,
    pending: Vec<Pending>,
    router: Router,
    budget: Budget,
    intake: Intake,
    config: Arc<Config>,
    port: u16,
    stopping: watch::Receiver<bool>,
    shared: Arc<Shared>,
    // Last: publish completion only after the listener/futures have been dropped.
    terminal: Terminal,
}
impl Worker {
    async fn run(mut self) -> Error {
        let reason = self.run_inner().await;
        self.terminal.reason = reason;
        reason
    }
    async fn run_inner(&mut self) -> Error {
        loop {
            if !self.shared.live.load(Ordering::Acquire) {
                return Error::Requested;
            }
            tokio::select! {
                _ = self.stopping.changed() => return Error::Requested,
                panicked = poll_fn(|cx| poll_pending(&mut self.pending,cx)), if !self.pending.is_empty() => {
                    if panicked {
                        let mut state = self.shared.lifecycle.lock().unwrap_or_else(|e|e.into_inner());
                        state.stats.panics = state.stats.panics.saturating_add(1);
                    }
                },
                accepted = poll_fn(|cx| self.accepting.poll(&self.listener,cx)), if !self.accepting.is_empty() => {
                    let (socket,peer) = match accepted {
                        Ok(v)=>v,
                        Err(error)=> {
                            let mut state = self.shared.lifecycle.lock().unwrap_or_else(|e|e.into_inner());
                            match error {
                                acceptors::Failure::Io(kind) => {
                                    state.stats.accept_errors = state.stats.accept_errors.saturating_add(1);
                                    state.stats.last_accept_error = Some(kind);
                                }
                                acceptors::Failure::Panic => state.stats.panics = state.stats.panics.saturating_add(1),
                            }
                            continue;
                        }
                    };
                    if !self.shared.live.load(Ordering::Acquire) { return Error::Requested; }
                    let mut state = self.shared.lifecycle.lock().unwrap_or_else(|e|e.into_inner());
                    state.stats.accepted = state.stats.accepted.saturating_add(1);
                    let accepted = state.stats.accepted;
                    let permit = self.intake.0.clone().try_acquire_owned();
                    if state.stats.pending >= self.config.pending_connections || permit.is_err() {
                        state.stats.rejected = state.stats.rejected.saturating_add(1);
                        self.shared.observe("connection_accepted", || serde_json::json!({"accepted":accepted,"peer":peer.to_string(),"admitted":false,"pending":state.stats.pending}));
                        continue;
                    }
                    state.stats.pending += 1;
                    self.shared.observe("connection_accepted", || serde_json::json!({"accepted":accepted,"peer":peer.to_string(),"admitted":true,"pending":state.stats.pending}));
                    drop(state);
                    let gate = Arc::new(Mutex::new(Some(Lease { accepted,permit:Some(permit.expect("reserved intake")),shared:self.shared.clone(),handed_off:false })));
                    self.pending.push(Box::pin(incoming(socket,self.router.clone(),self.budget.clone(),self.config.clone(),self.port,gate)));
                }
            }
        }
    }
}
fn poll_pending(pending: &mut Vec<Pending>, cx: &mut Context<'_>) -> Poll<bool> {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    for i in 0..pending.len() {
        let panicked = match catch_unwind(AssertUnwindSafe(|| pending[i].as_mut().poll(cx))) {
            Ok(Poll::Pending) => continue,
            Ok(Poll::Ready(())) => false,
            Err(_) => true,
        };
        // Drop the failed connection, including its retained session/lease,
        // without terminating other handshakes or the listening socket.
        drop(pending.swap_remove(i));
        return Poll::Ready(panicked);
    }
    Poll::Pending
}
async fn incoming(
    socket: TcpStream,
    router: Router,
    budget: Budget,
    config: Arc<Config>,
    port: u16,
    gate: Gate,
) {
    let Some(deadline) = Instant::now().checked_add(config.handshake_timeout) else {
        return;
    };
    let Ok(mut connection) = Connection::handshake(
        socket,
        Role::Responder,
        &config.prologue,
        config.limits,
        deadline,
    )
    .await
    else {
        return;
    };
    connection.set_diagnostics(config.diagnostics.clone());
    let Ok(mut session) = Session::spawn_retained(
        connection,
        budget,
        config.session,
        Some(Box::new(gate.clone())),
    ) else {
        return;
    };
    let Some(deadline) = Instant::now().checked_add(config.first_message_timeout) else {
        return;
    };
    let Ok(Some(first)) = timeout_at(deadline, session.receive()).await else {
        return;
    };
    if Instant::now() >= deadline {
        return;
    }
    let Some(deadline) = Instant::now().checked_add(config.route_timeout) else {
        return;
    };
    if router.route(session, first, port, deadline).await.is_ok()
        && let Some(mut lease) = gate.lock().unwrap_or_else(|e| e.into_inner()).take()
    {
        lease.handed_off = true;
    }
}

#[cfg(test)]
mod tests;
