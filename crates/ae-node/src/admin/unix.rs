use super::*;
use crate::runtime;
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
        Ok(Self {
            listener,
            path: guard,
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
                    clients.spawn(serve(socket, parent.clone(), stopped.clone()));
                }
            }
        };
        // The application stops accepting before shutting down runtime owners,
        // then joins this service. Accepted worker tickets settle on their
        // original generation even after caller timeout or disconnection.
        drop(self.listener);
        drop(self.path);
        while let Some(joined) = clients.join_next().await {
            if joined.is_err() && result.is_ok() {
                result = Err(io::Error::other("admin client task failed"));
            }
        }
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
async fn read_frame(socket: &mut UnixStream) -> io::Result<Vec<u8>> {
    let length = socket.read_u32().await? as usize;
    if length > FRAME_BYTES {
        return Err(invalid("admin frame too large"));
    }
    let mut bytes = vec![0; length];
    socket.read_exact(&mut bytes).await?;
    Ok(bytes)
}
async fn write_frame(socket: &mut UnixStream, bytes: &[u8]) -> io::Result<()> {
    if bytes.len() > FRAME_BYTES {
        return Err(invalid("admin frame too large"));
    }
    socket.write_u32(bytes.len() as u32).await?;
    socket.write_all(bytes).await
}
async fn write_response(socket: &mut UnixStream, response: Response) {
    let _ = tokio::time::timeout(IO_TIMEOUT, async {
        socket.write_u8(u8::from(!response.success)).await?;
        write_frame(socket, response.text.as_bytes()).await
    })
    .await;
}
async fn serve(
    mut socket: UnixStream,
    parent: runtime::Handle,
    mut stopped: watch::Receiver<bool>,
) {
    if *stopped.borrow() {
        return;
    }
    let input = tokio::select! {
        biased;
        _ = stopped.changed() => return,
        input = tokio::time::timeout(IO_TIMEOUT, read_frame(&mut socket)) => input,
    };
    let request = match input {
        Ok(Ok(bytes)) => serde_json::from_slice::<Vec<String>>(&bytes)
            .map_err(io::Error::from)
            .and_then(Request::parse),
        _ => return,
    };
    let request = match request {
        Ok(r) => r,
        Err(_) => {
            write_response(&mut socket, Response::error("Invalid admin request")).await;
            return;
        }
    };
    if *stopped.borrow() || !parent.status().ready {
        write_response(&mut socket, Response::error("Transaction pool unavailable")).await;
        return;
    }
    if request.timeout.is_zero() {
        write_response(&mut socket, Response::error("Admin request timed out")).await;
        return;
    }
    let Some(pool) = parent.worker_bindings().and_then(|b| b.admission.current()) else {
        write_response(&mut socket, Response::error("Transaction pool unavailable")).await;
        return;
    };
    let read = match Pending::submit(&pool.client, request.operation) {
        Ok(pending) => pending.finish(),
        Err(error) => {
            write_response(&mut socket, Response::failure(error)).await;
            return;
        }
    };
    tokio::pin!(read);
    match tokio::time::timeout(request.timeout, &mut read).await {
        Ok(response) => {
            write_response(&mut socket, response.unwrap_or_else(Response::failure)).await
        }
        Err(_) => {
            write_response(&mut socket, Response::error("Admin request timed out")).await;
            drop(socket);
            let _ = read.await;
        }
    }
}
pub async fn execute(arguments: Arguments) -> io::Result<Response> {
    let timeout = arguments.request.timeout + IO_TIMEOUT;
    tokio::time::timeout(timeout, async {
        let mut socket = UnixStream::connect(&arguments.socket).await?;
        if socket.peer_cred()?.uid() != rustix::process::geteuid().as_raw() {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "admin socket belongs to a different user",
            ));
        }
        write_frame(
            &mut socket,
            &serde_json::to_vec(&arguments.request.arguments)?,
        )
        .await?;
        let success = match socket.read_u8().await? {
            0 => true,
            1 => false,
            _ => return Err(invalid("invalid admin response status")),
        };
        let text = String::from_utf8(read_frame(&mut socket).await?)
            .map_err(|_| invalid("invalid admin response encoding"))?;
        Ok(Response { success, text })
    })
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "admin socket timed out"))?
}
