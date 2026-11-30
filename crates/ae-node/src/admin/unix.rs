use super::*;
use crate::runtime;
use ae_sync::blocking;
use std::{
    fs,
    os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt},
    path::Path,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{UnixListener, UnixStream},
    sync::watch,
    task::{JoinHandle, JoinSet},
};

struct SocketPath {
    path: PathBuf,
    device: u64,
    inode: u64,
}
impl Drop for SocketPath {
    fn drop(&mut self) {
        if fs::symlink_metadata(&self.path).is_ok_and(|m| {
            m.file_type().is_socket() && m.dev() == self.device && m.ino() == self.inode
        }) {
            let _ = fs::remove_file(&self.path);
        }
    }
}
pub struct Listener {
    listener: UnixListener,
    path: SocketPath,
    cpu: blocking::Pool,
}
impl Listener {
    // Bind before opening the chain. Never remove an existing socket, file or
    // symlink. The private parent closes the bind-to-chmod access window.
    pub fn bind(path: &Path) -> io::Result<Self> {
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let parent = fs::canonicalize(parent)?;
        let metadata = fs::metadata(&parent)?;
        if !metadata.is_dir()
            || metadata.mode() & 0o077 != 0
            || metadata.uid() != rustix::process::geteuid().as_raw()
        {
            return Err(invalid(
                "admin socket requires a private directory owned by the current user (mode 0700)",
            ));
        }
        let path = parent.join(
            path.file_name()
                .ok_or_else(|| invalid("invalid admin socket path"))?,
        );
        // Darwin bind follows a dangling filesystem symlink and creates its
        // target. Reject every existing directory entry before calling bind.
        match fs::symlink_metadata(&path) {
            Ok(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "admin socket path already exists",
                ));
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => (),
            Err(error) => return Err(error),
        }
        let listener = UnixListener::bind(&path)?;
        let metadata = fs::symlink_metadata(&path)?;
        if !metadata.file_type().is_socket()
            || metadata.uid() != rustix::process::geteuid().as_raw()
        {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "admin socket path changed during bind",
            ));
        }
        let guard = SocketPath {
            path,
            device: metadata.dev(),
            inode: metadata.ino(),
        };
        fs::set_permissions(&guard.path, fs::Permissions::from_mode(0o600))?;
        let cpu = blocking::Pool::named("ae-admin", 2, CLIENTS, 512 << 20)
            .map_err(|_| io::Error::other("cannot start admin preparation workers"))?;
        Ok(Self {
            listener,
            path: guard,
            cpu,
        })
    }
    pub fn path(&self) -> &Path {
        &self.path.path
    }
    pub fn start(self, parent: runtime::Handle) -> Server {
        let (stop, stopped) = watch::channel(false);
        Server {
            stop,
            task: tokio::spawn(self.run(parent, stopped)),
        }
    }
    async fn run(
        self,
        parent: runtime::Handle,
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
                    if !socket.peer_cred().is_ok_and(|c| c.uid() == rustix::process::geteuid().as_raw()) {
                        continue;
                    }
                    clients.spawn(serve(socket, parent.clone(), stopped.clone(), self.cpu.clone()));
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
    stop: watch::Sender<bool>,
    task: JoinHandle<io::Result<()>>,
}
impl Server {
    pub fn stop_accepting(&self) {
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
async fn write_frame(socket: &mut UnixStream, bytes: &[u8], maximum: usize) -> io::Result<()> {
    if bytes.len() > maximum {
        return Err(invalid("admin frame too large"));
    }
    socket.write_u32(bytes.len() as u32).await?;
    socket.write_all(bytes).await
}
async fn write_response(socket: &mut UnixStream, response: Response) {
    let _ = tokio::time::timeout(IO_TIMEOUT, async {
        socket.write_u8(u8::from(!response.success)).await?;
        write_frame(socket, response.text.as_bytes(), RESPONSE_BYTES).await
    })
    .await;
}
async fn serve(
    mut socket: UnixStream,
    parent: runtime::Handle,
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
    let job = cpu
        .reserve((64 << 20) + bytes.len() * 24)
        .and_then(|reservation| {
            reservation.submit(move |cancel| {
                let request = serde_json::from_slice::<Vec<String>>(&bytes)
                    .map_err(io::Error::from)
                    .and_then(Request::parse)
                    .map_err(|_| Response::error("Invalid admin request"))?;
                let unavailable = if matches!(request.operation, Operation::Peer(_)) {
                    "Peer network unavailable"
                } else if matches!(request.operation, Operation::Status) {
                    "Status not available {error,unavailable}"
                } else if matches!(request.operation, Operation::Forks(_)) {
                    "Fork analysis unavailable"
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
                if *stopped.borrow() || !parent.status().ready || cancel.cancelled() {
                    return Err(Response::error(unavailable));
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
    respond(socket, pending.finish(&cpu), timeout, mutates, outcome).await;
}
async fn respond<T: Into<Completed>>(
    mut socket: UnixStream,
    read: impl std::future::Future<Output = T>,
    timeout: Duration,
    mutates: bool,
    outcome: &'static str,
) {
    tokio::pin!(read);
    match tokio::time::timeout(timeout, &mut read).await {
        Ok(response) => {
            let completed = response.into();
            write_response(&mut socket, completed.response).await;
            drop(completed._peers);
            drop(completed._chain);
            drop(completed._pool);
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
    let result = tokio::time::timeout(timeout, async {
        let mut socket = UnixStream::connect(&arguments.socket).await?;
        if socket.peer_cred()?.uid() != rustix::process::geteuid().as_raw() {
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
        let text = String::from_utf8(read_frame(&mut socket, RESPONSE_BYTES).await?)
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
