use super::*;
use crate::private_socket::{Bound, SocketPath, peer_uid};
use crate::runtime;
use ae_sync::blocking;
use std::path::Path;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{UnixListener, UnixStream},
    sync::{mpsc, watch},
    task::{JoinHandle, JoinSet},
};

// The owner joins the outgoing admin listener during a switch. Transfer
// this one response socket to the owner so the listener can finish first.
pub struct ModeChange {
    pub target: crate::configuration::resolution::ApplicationMode,
    pub timeout: Duration,
    socket: UnixStream,
}
impl ModeChange {
    pub async fn respond(mut self, success: bool) {
        let response = if success {
            Response::ok(String::new())
        } else {
            Response::error("Application mode change failed")
        };
        write_response(&mut self.socket, response).await;
    }
    pub async fn timed_out(mut self) {
        write_response(
            &mut self.socket,
            Response::error("Mode change wait timed out. Check mode status before retrying."),
        )
        .await;
    }
}
#[derive(Clone)]
struct Services {
    logging: Option<crate::operational_log::Handle>,
    changes: Option<mpsc::Sender<ModeChange>>,
}
pub struct Listener {
    mode_changes: bool,
    listener: UnixListener,
    path: SocketPath,
    cpu: blocking::Pool,
    logging: Option<crate::operational_log::Handle>,
}
impl Listener {
    // Bind before opening the chain. Never remove an existing socket, file or
    // symlink. The private parent closes the bind-to-chmod access window.
    pub fn bind(path: &Path) -> io::Result<Self> {
        let Bound { listener, path } = Bound::bind(path)?;
        let cpu = blocking::Pool::named("ae-admin", 2, CLIENTS, 512 << 20)
            .map_err(|_| io::Error::other("cannot start admin preparation workers"))?;
        Ok(Self {
            listener,
            path,
            cpu,
            logging: None,
            mode_changes: false,
        })
    }
    /// Bind the application-owned logger without transferring its shutdown owner.
    pub fn with_logging(mut self, logging: Option<crate::operational_log::Handle>) -> Self {
        self.logging = logging;
        self
    }
    /// Only enable when the process owner polls Server::next_mode_change.
    pub fn with_mode_changes(mut self) -> Self {
        self.mode_changes = true;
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
        let (tx, changes) = mpsc::channel(1);
        let services = Services {
            logging: self.logging.clone(),
            changes: self.mode_changes.then_some(tx),
        };
        Server {
            changes,
            stop,
            task: tokio::spawn(self.run(parent, configuration, plugins, services, stopped)),
        }
    }
    async fn run(
        self,
        parent: runtime::Handle,
        configuration: Option<crate::configuration::updates::Client>,
        plugins: Option<crate::plugins::Handle>,
        services: Services,
        mut stopped: watch::Receiver<bool>,
    ) -> io::Result<()> {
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
                    clients.spawn(serve(socket, parent.clone(), configuration.clone(), plugins.clone(), services.clone(), stopped.clone(), self.cpu.clone()));
                }
            }
        };
        // The application stops accepting before shutting down runtime owners,
        // then joins this service. Accepted worker tickets settle on their
        // original generation even after caller timeout or disconnection.
        drop(self.listener);
        drop(self.path);
        self.cpu.stop();
        while let Some(joined) = clients.join_next().await {
            if joined.is_err() && result.is_ok() {
                result = Err(io::Error::other("admin client task failed"));
            }
        }
        self.cpu.join().await;
        result
    }
}
pub struct Server {
    changes: mpsc::Receiver<ModeChange>,
    stop: watch::Sender<bool>,
    task: JoinHandle<io::Result<()>>,
}
impl Server {
    pub async fn next_mode_change(&mut self) -> Option<ModeChange> {
        self.changes.recv().await
    }
    pub fn stop_accepting(&self) {
        self.stop.send_replace(true);
    }
    pub fn is_finished(&self) -> bool {
        self.task.is_finished()
    }
    pub async fn join(mut self) -> io::Result<()> {
        self.stop_accepting();
        self.changes.close();
        while let Some(change) = self.changes.recv().await {
            change.respond(false).await;
        }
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
async fn write_frame(socket: &mut UnixStream, bytes: &[u8], maximum: usize) -> io::Result<()> {
    if bytes.len() > maximum {
        return Err(invalid("admin frame too large"));
    }
    socket.write_u32(bytes.len() as u32).await?;
    socket.write_all(bytes).await
}
async fn write_response(socket: &mut UnixStream, response: Response) {
    write_bounded_response(socket, response, RESPONSE_BYTES).await;
}
async fn write_bounded_response(socket: &mut UnixStream, response: Response, maximum: usize) {
    let _ = tokio::time::timeout(IO_TIMEOUT, async {
        socket.write_u8(u8::from(!response.success)).await?;
        write_frame(socket, response.text.as_bytes(), maximum).await
    })
    .await;
}
async fn serve(
    mut socket: UnixStream,
    parent: runtime::Handle,
    configuration: Option<crate::configuration::updates::Client>,
    plugins: Option<crate::plugins::Handle>,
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
    let Services { logging, changes } = services;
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
                } else if matches!(request.operation, Operation::Status) {
                    "Status not available {error,unavailable}"
                } else if matches!(request.operation, Operation::SplitCheck(_)) {
                    "Split check unavailable"
                } else if matches!(request.operation, Operation::Forks(_)) {
                    "Fork analysis unavailable"
                } else if matches!(request.operation, Operation::Whitelist(_)) {
                    "Block whitelist unavailable"
                } else {
                    "Transaction pool unavailable"
                };
                let outcome = request.operation.outcome();
                let mutates = request.operation.mutates();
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
                        !*stopped.borrow() && !cancel.cancelled() && parent.status().ready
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
    if let Pending::Switch(target) = pending {
        let change = ModeChange {
            target,
            timeout,
            socket,
        };
        if let Some(changes) = changes {
            if let Err(error) = changes.try_send(change) {
                error.into_inner().respond(false).await;
            }
        } else {
            change.respond(false).await;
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
        let success = match socket.read_u8().await? {
            0 => true,
            1 => false,
            _ => return Err(invalid("invalid admin response status")),
        };
        let text = String::from_utf8(read_frame(&mut socket, maximum).await?)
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
