use super::*;
use crate::private_socket::{Bound, SocketPath, peer_uid};
use crate::runtime;
use ae_sync::blocking;
use std::{
    path::Path,
    sync::{Arc, Mutex, Weak},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{UnixListener, UnixStream},
    sync::watch,
    task::{JoinHandle, JoinSet},
};

mod modes;
mod state_scan;
use modes::Modes;
pub use modes::{MigrationRequest, ModeChange, RollbackRequest, TransitionRequest};

// Keep the socket and mode selection for the application lifetime. Other
// commands must be bound to the generation that accepted their connection.
struct Generation {
    parent: runtime::Handle,
    configuration: Option<crate::configuration::updates::Client>,
    plugins: Option<crate::plugins::Handle>,
    retire: watch::Sender<bool>,
    stopped: watch::Receiver<bool>,
}
impl Generation {
    fn new(
        parent: runtime::Handle,
        configuration: Option<crate::configuration::updates::Client>,
        plugins: Option<crate::plugins::Handle>,
    ) -> Arc<Self> {
        let (retire, stopped) = watch::channel(false);
        Arc::new(Self {
            parent,
            configuration,
            plugins,
            retire,
            stopped,
        })
    }
}
#[derive(Clone)]
struct Services {
    scans: blocking::Pool,
    logging: Option<crate::operational_log::Handle>,
    modes: Option<Modes>,
    rollbacks: bool,
    migrations: bool,
    generation: Arc<Mutex<Option<Arc<Generation>>>>,
}
pub struct Listener {
    mode_changes: bool,
    rollbacks: bool,
    migrations: bool,
    listener: UnixListener,
    path: SocketPath,
    cpu: blocking::Pool,
    scans: blocking::Pool,
    logging: Option<crate::operational_log::Handle>,
}
impl Listener {
    // Bind before opening the chain. Never remove an existing socket, file or
    // symlink. The private parent closes the bind-to-chmod access window.
    pub fn bind(path: &Path) -> io::Result<Self> {
        let Bound { listener, path } = Bound::bind(path)?;
        let cpu = blocking::Pool::named("ae-admin", 2, CLIENTS, 512 << 20)
            .map_err(|_| io::Error::other("cannot start admin preparation workers"))?;
        let scans = blocking::Pool::named("ae-admin-scan", 1, 1, 128 << 20)
            .map_err(|_| io::Error::other("cannot start database scan worker"))?;
        Ok(Self {
            listener,
            path,
            cpu,
            scans,
            logging: None,
            mode_changes: false,
            rollbacks: false,
            migrations: false,
        })
    }
    /// Bind the application-owned logger without transferring its shutdown owner.
    pub fn with_logging(mut self, logging: Option<crate::operational_log::Handle>) -> Self {
        self.logging = logging;
        self
    }
    /// Enable when the process owner polls next_mode_change or next_transition.
    pub fn with_mode_changes(mut self) -> Self {
        self.mode_changes = true;
        self
    }
    /// Also requires with_mode_changes and an owner polling next_transition.
    pub fn with_migrations(mut self) -> Self {
        self.migrations = true;
        self
    }
    /// Also requires with_mode_changes and an owner polling next_transition.
    pub fn with_rollbacks(mut self) -> Self {
        self.rollbacks = true;
        self
    }
    pub fn path(&self) -> &Path {
        &self.path.path
    }
    pub fn start(self, parent: runtime::Handle) -> Server {
        self.start_with_configuration(parent, None, None)
    }
    pub fn start_configured(
        self,
        parent: runtime::Handle,
        configuration: crate::configuration::updates::Client,
    ) -> Server {
        self.start_with_configuration(parent, Some(configuration), None)
    }
    pub fn start_with_plugins(
        self,
        parent: runtime::Handle,
        configuration: crate::configuration::updates::Client,
        plugins: crate::plugins::Handle,
    ) -> Server {
        self.start_with_configuration(parent, Some(configuration), Some(plugins))
    }
    fn start_with_configuration(
        self,
        parent: runtime::Handle,
        configuration: Option<crate::configuration::updates::Client>,
        plugins: Option<crate::plugins::Handle>,
    ) -> Server {
        let (stop, stopped) = watch::channel(false);
        let services = Services {
            scans: self.scans.clone(),
            logging: self.logging.clone(),
            modes: self.mode_changes.then(|| Modes::new(parent.mode())),
            rollbacks: self.mode_changes && self.rollbacks,
            migrations: self.mode_changes && self.migrations,
            generation: Arc::new(Mutex::new(Some(Generation::new(
                parent,
                configuration,
                plugins,
            )))),
        };
        Server {
            services: services.clone(),
            draining: None,
            stop,
            task: tokio::spawn(self.run(services, stopped)),
        }
    }
    async fn run(self, services: Services, mut stopped: watch::Receiver<bool>) -> io::Result<()> {
        let mut clients = JoinSet::new();
        let mut result = loop {
            tokio::select! {
                biased;
                _ = stopped.changed() => break Ok(()),
                result = clients.join_next(), if !clients.is_empty() => {
                    if result.is_some_and(|r| r.is_err()) {
                        break Err(io::Error::other("admin client task failed"));
                    }
                }
                accepted = self.listener.accept(), if clients.len() < CLIENTS => {
                    let (socket, _) = match accepted { Ok(s) => s, Err(e) => break Err(e) };
                    if !peer_uid(&socket).is_ok_and(|uid| uid == rustix::process::geteuid().as_raw()) {
                        continue;
                    }
                    let generation = services.generation.lock().unwrap().as_ref().map(Arc::downgrade).unwrap_or_default();
                    clients.spawn(serve(socket, generation, services.clone(), stopped.clone(), self.cpu.clone()));
                }
            }
        };
        // The application stops accepting before shutting down runtime owners,
        // then joins this service. Accepted worker tickets settle on their
        // original generation even after caller timeout or disconnection.
        if let Some(modes) = &services.modes {
            modes.close();
        }
        drop(self.listener);
        drop(self.path);
        self.cpu.stop();
        self.scans.stop();
        while let Some(joined) = clients.join_next().await {
            if joined.is_err() && result.is_ok() {
                result = Err(io::Error::other("admin client task failed"));
            }
        }
        self.cpu.join().await;
        self.scans.join().await;
        result
    }
}
pub struct Server {
    services: Services,
    draining: Option<watch::Sender<bool>>,
    stop: watch::Sender<bool>,
    task: JoinHandle<io::Result<()>>,
}
impl Server {
    pub async fn next_transition(&mut self) -> Option<TransitionRequest> {
        self.services.modes.as_ref()?.next_transition().await
    }
    pub async fn next_mode_change(&mut self) -> Option<ModeChange> {
        self.services.modes.as_ref()?.next().await
    }
    // Detach before runtime shutdown. Idle sockets carry only a Weak handle
    // and cannot submit an old request against the replacement.
    pub fn suspend(&mut self) {
        if let Some(generation) = self.services.generation.lock().unwrap().take() {
            if let Some(modes) = &self.services.modes {
                modes.suspend();
            }
            generation.retire.send_replace(true);
            self.draining = Some(generation.retire.clone());
        }
    }
    pub async fn drain(&mut self) {
        if let Some(retire) = &self.draining {
            retire.closed().await;
        }
        self.draining = None;
    }
    pub fn resume(&mut self, running: &crate::application::Running) {
        let mut generation = self.services.generation.lock().unwrap();
        assert!(generation.is_none() && self.draining.is_none());
        *generation = Some(Generation::new(
            running.handle(),
            Some(running.storage().configuration()),
            Some(running.plugins()),
        ));
        if let Some(modes) = &self.services.modes {
            modes.resume();
        }
    }
    pub fn stop_accepting(&self) {
        if let Some(modes) = &self.services.modes {
            modes.close();
        }
        self.stop.send_replace(true);
    }
    pub fn is_finished(&self) -> bool {
        self.task.is_finished()
    }
    pub async fn join(self) -> io::Result<()> {
        self.stop_accepting();
        self.task.await.map_err(io::Error::other)?
    }
}
async fn read_frame(socket: &mut UnixStream, maximum: usize) -> io::Result<Vec<u8>> {
    let length = socket.read_u32().await? as usize;
    if length > maximum {
        return Err(invalid("admin frame too large"));
    }
    let mut bytes = vec![0; length];
    socket.read_exact(&mut bytes).await?;
    Ok(bytes)
}
async fn write_frame(
    socket: &mut (impl tokio::io::AsyncWrite + Unpin),
    bytes: &[u8],
    maximum: usize,
) -> io::Result<()> {
    if bytes.len() > maximum {
        return Err(invalid("admin frame too large"));
    }
    socket.write_u32(bytes.len() as u32).await?;
    socket.write_all(bytes).await
}
async fn write_response(socket: &mut (impl tokio::io::AsyncWrite + Unpin), response: Response) {
    write_bounded_response(socket, response, RESPONSE_BYTES).await;
}
async fn write_bounded_response(
    socket: &mut (impl tokio::io::AsyncWrite + Unpin),
    response: Response,
    maximum: usize,
) {
    let _ = tokio::time::timeout(IO_TIMEOUT, async {
        socket.write_u8(u8::from(!response.success)).await?;
        write_frame(socket, response.text.as_bytes(), maximum).await
    })
    .await;
}
async fn serve(
    mut socket: UnixStream,
    generation: Weak<Generation>,
    services: Services,
    mut stopped: watch::Receiver<bool>,
    cpu: blocking::Pool,
) {
    if *stopped.borrow() {
        return;
    }
    let input = tokio::select! {
        biased;
        _ = stopped.changed() => return,
        input = tokio::time::timeout(IO_TIMEOUT, read_frame(&mut socket, FRAME_BYTES)) => input,
    };
    let bytes = match input {
        Ok(Ok(bytes)) => bytes,
        _ => return,
    };
    // The reservation covers JSON, API/RLP/state decoding, storage-record
    // preflight and retained output. Client capacity also retains raw frames.
    let received = tokio::time::Instant::now();
    let Services {
        rollbacks,
        migrations,
        logging,
        modes,
        scans,
        ..
    } = services;
    let selection = modes.clone();
    let lease = generation.upgrade();
    let bindings = lease.clone();
    let shutdown = stopped.clone();
    let job = cpu
        .reserve((64 << 20) + bytes.len() * 24)
        .and_then(|reservation| {
            reservation.submit(move |cancel| {
                let request = serde_json::from_slice::<Vec<String>>(&bytes)
                    .map_err(io::Error::from)
                    .and_then(Request::parse)
                    .map_err(|_| Response::error("Invalid admin request"))?;
                let unavailable = if matches!(request.operation, Operation::Recording(_)) {
                    "Channel tracing unavailable"
                } else if matches!(request.operation, Operation::Console(_)) {
                    "Console logging unavailable"
                } else if matches!(request.operation, Operation::Configuration(_)) {
                    "Configuration cache unavailable"
                } else if matches!(request.operation, Operation::Peer(_)) {
                    "Peer network unavailable"
                } else if matches!(
                    request.operation,
                    Operation::ModeStatus(_) | Operation::Switch(_)
                ) {
                    "Application mode unavailable"
                } else if matches!(request.operation, Operation::Migrate { .. }) {
                    "Migration owner unavailable"
                } else if matches!(request.operation, Operation::Rollback(_)) {
                    "Rollback owner unavailable"
                } else if matches!(request.operation, Operation::Status) {
                    "Status not available {error,unavailable}"
                } else if matches!(request.operation, Operation::SplitCheck(_)) {
                    "Split check unavailable"
                } else if matches!(request.operation, Operation::Scan(_)) {
                    "Database scan unavailable"
                } else if matches!(request.operation, Operation::Forks(_)) {
                    "Fork analysis unavailable"
                } else if matches!(request.operation, Operation::Whitelist(_)) {
                    "Block whitelist unavailable"
                } else {
                    "Transaction pool unavailable"
                };
                let outcome = request.operation.outcome();
                let mutates = request.operation.mutates();
                if *stopped.borrow() || cancel.cancelled() {
                    return Err(Response::error("Admin service stopped before submission"));
                }
                if let Some(selection) = &selection {
                    match request.operation {
                        Operation::Switch(target) => {
                            return Ok((
                                Pending::Switch(target),
                                request.timeout,
                                mutates,
                                outcome,
                            ));
                        }
                        Operation::ModeStatus(expected) => {
                            let text = if selection.selected() == expected {
                                "on\n"
                            } else {
                                "off\n"
                            };
                            return Ok((
                                Pending::Reply(Response::ok(text.into())),
                                request.timeout,
                                mutates,
                                outcome,
                            ));
                        }
                        _ => (),
                    }
                }
                let bindings = bindings.ok_or_else(|| Response::error(unavailable))?;
                let retired = &bindings.stopped;
                if *retired.borrow() {
                    return Err(Response::error(unavailable));
                }
                let parent = bindings.parent.clone();
                if let Operation::Scan(tree) = request.operation {
                    return Ok((Pending::Scan(tree), request.timeout, false, outcome));
                }
                let configuration = bindings.configuration.clone();
                let plugins = bindings.plugins.clone();
                if let Operation::Interactive(plan) = request.operation {
                    if *stopped.borrow() || cancel.cancelled() {
                        return Err(Response::error("Admin service stopped before submission"));
                    }
                    return interactive::submit(parent, plan, request.timeout)
                        .map(|pending| (pending, request.timeout, mutates, outcome));
                }
                if let Operation::Recording(operation) = request.operation {
                    // A stopped/unready runtime can still retain a completed
                    // trace. The channel owner itself fences new captures.
                    if *stopped.borrow() || cancel.cancelled() {
                        return Err(Response::error("Admin service stopped before submission"));
                    }
                    if request.timeout.is_zero() {
                        return Err(Response::error(if mutates {
                            "Admin request timed out before submission"
                        } else {
                            "Admin request timed out"
                        }));
                    }
                    return super::recording::submit(&parent, operation)
                        .map(|pending| (pending, request.timeout, mutates, outcome));
                }
                if *stopped.borrow() || !parent.status().ready || cancel.cancelled() {
                    return Err(Response::error(unavailable));
                }
                if let Operation::Migrate { silent } = request.operation {
                    return Ok((
                        Pending::Database(DatabaseCommand::Migrate { silent }),
                        request.timeout,
                        mutates,
                        outcome,
                    ));
                }
                if let Operation::Rollback(arguments) = request.operation {
                    return Ok((
                        Pending::Database(DatabaseCommand::Rollback(arguments)),
                        request.timeout,
                        mutates,
                        outcome,
                    ));
                }
                if let Operation::Switch(target) = request.operation {
                    return Ok((Pending::Switch(target), request.timeout, mutates, outcome));
                }
                if let Operation::ModeStatus(expected) = request.operation {
                    // Cached settings can change independently of a live generation.
                    let text = if parent.mode() == expected {
                        "on\n"
                    } else {
                        "off\n"
                    };
                    return Ok((
                        Pending::Reply(Response::ok(text.into())),
                        request.timeout,
                        mutates,
                        outcome,
                    ));
                }
                if let Operation::Console(filter) = request.operation {
                    if request.timeout.is_zero() {
                        return Err(Response::error("Admin request timed out before submission"));
                    }
                    return super::logging::submit(logging.as_ref(), filter)
                        .map(|pending| (pending, request.timeout, mutates, outcome));
                }
                if let Operation::Plugin(operation) = request.operation {
                    if request.timeout.is_zero() {
                        return Err(Response::error("Admin request timed out before submission"));
                    }
                    return super::plugins::submit(plugins.as_ref(), operation)
                        .map(|pending| (pending, request.timeout, mutates, outcome));
                }
                if let Operation::Configuration(operation) = request.operation {
                    if request.timeout.is_zero() {
                        return Err(Response::error("Admin request timed out before submission"));
                    }
                    return super::configuration::submit(configuration.as_ref(), operation, || {
                        !*stopped.borrow()
                            && !*retired.borrow()
                            && !cancel.cancelled()
                            && parent.status().ready
                    })
                    .map(|pending| (pending, request.timeout, mutates, outcome));
                }
                if matches!(request.operation, Operation::Status) {
                    if request.timeout.is_zero() {
                        return Err(Response::error("Admin request timed out"));
                    }
                    return status::Pending::submit(parent).map(|pending| {
                        (
                            Pending::Status(Box::new(pending)),
                            request.timeout,
                            false,
                            outcome,
                        )
                    });
                }
                if let Operation::SplitCheck(query) = request.operation {
                    if request.timeout.is_zero() {
                        return Err(Response::error("Admin request timed out"));
                    }
                    return split_check::Pending::submit(parent, query, request.timeout).map(
                        |pending| {
                            (
                                Pending::SplitCheck(Box::new(pending)),
                                request.timeout,
                                false,
                                outcome,
                            )
                        },
                    );
                }
                if let Operation::Whitelist(query) = request.operation {
                    return whitelist::Pending::submit(parent, query).map(|pending| {
                        (
                            Pending::Whitelist(Box::new(pending)),
                            request.timeout,
                            false,
                            outcome,
                        )
                    });
                }
                if let Operation::Forks(query) = request.operation {
                    if request.timeout.is_zero() {
                        return Err(Response::error("Admin request timed out"));
                    }
                    return forks::Pending::submit(parent, query).map(|pending| {
                        (
                            Pending::Forks(Box::new(pending)),
                            request.timeout,
                            false,
                            outcome,
                        )
                    });
                }
                if let Operation::Peer(operation) = request.operation {
                    let generation = parent
                        .connections()
                        .and_then(|h| h.current())
                        .ok_or_else(|| Response::error(unavailable))?;
                    let operation = peers::decode(operation)?;
                    if request.timeout.is_zero() {
                        return Err(Response::error(if mutates {
                            "Admin request timed out before submission"
                        } else {
                            "Admin request timed out"
                        }));
                    }
                    if *stopped.borrow() || cancel.cancelled() {
                        return Err(Response::error(unavailable));
                    }
                    return peers::Pending::submit(&generation.network, operation).map(|pending| {
                        (Pending::Peer(pending), request.timeout, mutates, outcome)
                    });
                }
                let pool = parent
                    .worker_bindings()
                    .and_then(|b| b.admission.current())
                    .ok_or_else(|| Response::error("Transaction pool unavailable"))?;
                let operation = admission::decode(request.operation)?;
                if request.timeout.is_zero() {
                    return Err(Response::error(if mutates {
                        "Admin request timed out before submission"
                    } else {
                        "Admin request timed out"
                    }));
                }
                if *stopped.borrow() || cancel.cancelled() {
                    return Err(Response::error("Transaction pool unavailable"));
                }
                Pending::submit(&pool.client, operation)
                    .map(|pending| (pending, request.timeout, mutates, outcome))
            })
        });
    let job = match job {
        Ok(job) => job,
        Err(_) => {
            write_response(&mut socket, Response::error("Admin request limit reached")).await;
            return;
        }
    };
    let prepared = match job.retained().await {
        Ok(prepared) => prepared,
        Err(error) => {
            write_response(
                &mut socket,
                Response::error(if error == blocking::Error::Stopped {
                    "Admin service stopped before submission"
                } else {
                    "Admin preparation failed; command outcome is unknown"
                }),
            )
            .await;
            return;
        }
    };
    // Explicitly retain preparation credit through the eventual worker result,
    // including socket timeout/disconnect. It must not end at CPU handoff.
    let _credits = prepared.credits;
    let (pending, timeout, mutates, outcome) = match prepared.value {
        Ok(value) => value,
        Err(response) => {
            write_response(&mut socket, response).await;
            return;
        }
    };
    if let Pending::Database(arguments) = pending {
        let enabled = match &arguments {
            DatabaseCommand::Rollback(_) => rollbacks,
            DatabaseCommand::Migrate { .. } => migrations,
        };
        let (reader, mut writer) = socket.into_split();
        let ticket = match (&modes, &lease) {
            (Some(owner), Some(generation)) if enabled => {
                owner.submit_database(arguments, &generation.stopped, reader, received + timeout)
            }
            _ => Err(arguments.unavailable()),
        };
        // A process-owner command can drain this very generation. The
        // waiter must not keep a lease, retire receiver or preparation credit.
        drop(lease);
        drop(_credits);
        let response = match ticket {
            Ok(waiter) => waiter.wait().await,
            Err(response) => response,
        };
        write_response(&mut writer, response).await;
        return;
    }
    if let Pending::Switch(target) = pending {
        // A mode waiter owns neither runtime work nor CPU preparation credit.
        drop(lease);
        drop(_credits);
        let response = match modes {
            Some(modes) => modes.request(target, timeout).await,
            None => modes::failed(),
        };
        write_response(&mut socket, response).await;
        return;
    }
    if let Pending::Scan(tree) = pending {
        drop(_credits);
        if let Some(generation) = lease {
            state_scan::serve(socket, generation, shutdown, &scans, tree, timeout).await;
        } else {
            write_response(&mut socket, Response::error("Database scan unavailable")).await;
        }
        return;
    }
    let maximum = if matches!(pending, Pending::Whitelist(_)) {
        whitelist::MAX_RESPONSE_BYTES
    } else {
        RESPONSE_BYTES
    };
    respond(
        socket,
        pending.finish(&cpu),
        timeout,
        mutates,
        outcome,
        maximum,
    )
    .await;
}
async fn respond<T: Into<Completed>>(
    mut socket: UnixStream,
    read: impl std::future::Future<Output = T>,
    timeout: Duration,
    mutates: bool,
    outcome: &'static str,
    maximum: usize,
) {
    tokio::pin!(read);
    match tokio::time::timeout(timeout, &mut read).await {
        Ok(response) => {
            let completed = response.into();
            write_bounded_response(&mut socket, completed.response, maximum).await;
            drop(completed._peers);
            drop(completed._chain);
            drop(completed._pool);
            drop(completed._plugin);
        }
        Err(_) => {
            write_response(
                &mut socket,
                Response::error(&if mutates {
                    format!("Admin request timed out; {outcome} outcome is unknown")
                } else {
                    "Admin request timed out".into()
                }),
            )
            .await;
            drop(socket);
            let _ = read.await;
        }
    }
}
pub async fn execute(arguments: Arguments) -> io::Result<Response> {
    let mut text = String::new();
    let mut response = execute_with_progress(arguments, |part| {
        text.push_str(part);
        Ok(())
    })
    .await?;
    if !text.is_empty() {
        text.push_str(&response.text);
        response.text = text;
    }
    Ok(response)
}
pub async fn execute_with_progress(
    arguments: Arguments,
    mut progress: impl FnMut(&str) -> io::Result<()>,
) -> io::Result<Response> {
    let timeout = arguments.request.timeout + IO_TIMEOUT;
    let mut attempted = false;
    let mutates = arguments.request.operation.mutates();
    let outcome = arguments.request.operation.outcome();
    let status = matches!(arguments.request.operation, Operation::Status);
    let maximum = if matches!(arguments.request.operation, Operation::Whitelist(_)) {
        whitelist::MAX_RESPONSE_BYTES
    } else {
        RESPONSE_BYTES
    };
    let result = tokio::time::timeout(timeout, async {
        let mut socket = UnixStream::connect(&arguments.socket).await?;
        if peer_uid(&socket)? != rustix::process::geteuid().as_raw() {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "admin socket belongs to a different user",
            ));
        }
        attempted = true;
        write_frame(
            &mut socket,
            &serde_json::to_vec(&arguments.request.arguments)?,
            FRAME_BYTES,
        )
        .await?;
        let mut remaining = maximum;
        let success = loop {
            match socket.read_u8().await? {
                0 => break true,
                1 => break false,
                state_scan::PROGRESS
                    if matches!(arguments.request.operation, Operation::Scan(_)) =>
                {
                    let part = read_frame(&mut socket, remaining).await?;
                    if part.is_empty() {
                        return Err(invalid("empty scan progress frame"));
                    }
                    remaining -= part.len();
                    progress(
                        std::str::from_utf8(&part)
                            .map_err(|_| invalid("invalid scan progress encoding"))?,
                    )?;
                }
                _ => return Err(invalid("invalid admin response status")),
            }
        };
        let text = String::from_utf8(read_frame(&mut socket, remaining).await?)
            .map_err(|_| invalid("invalid admin response encoding"))?;
        Ok(Response { success, text })
    })
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "admin socket timed out"))
    .and_then(|result| result);
    if status
        && !attempted
        && result.as_ref().is_err_and(|error| {
            matches!(
                error.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
            )
        })
    {
        return Ok(Response::error("Node is not running!"));
    }
    result.map_err(|error| {
        if mutates && attempted {
            io::Error::new(
                error.kind(),
                format!("Admin response unavailable; {outcome} outcome is unknown: {error}"),
            )
        } else {
            error
        }
    })
}

#[cfg(test)]
mod tests;
