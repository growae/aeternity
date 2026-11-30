use super::*;
use crate::private_socket::{Bound, peer_uid};
use std::{
    fs::{File, OpenOptions},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::Path,
    process::{Child, Stdio},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
};

const HEADER: &[u8; 4] = b"AED1";

pub fn detach() -> io::Result<()> {
    rustix::process::setsid().map(|_| ()).map_err(Into::into)
}

pub struct Notification(UnixStream);
impl Notification {
    pub async fn connect(path: &Path) -> io::Result<Self> {
        let socket = UnixStream::connect(path).await?;
        if peer_uid(&socket)? != rustix::process::geteuid().as_raw() {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "startup socket belongs to another user",
            ));
        }
        Ok(Self(socket))
    }
    pub async fn ready(self) -> io::Result<()> {
        self.ready_with(Duration::from_secs(60)).await
    }
    async fn ready_with(mut self, timeout: Duration) -> io::Result<()> {
        tokio::time::timeout(timeout, async {
            self.0.write_all(HEADER).await?;
            self.0.write_all(crate::release::BUILD.as_bytes()).await?;
            self.0.write_u32(std::process::id()).await?;
            if self.0.read_u8().await? != 1 {
                return Err(invalid("invalid daemon startup acknowledgement"));
            }
            Ok(())
        })
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "daemon startup handoff timed out"))?
    }
}

struct Owned(Option<Child>);
impl Owned {
    fn child(&mut self) -> &mut Child {
        self.0.as_mut().unwrap()
    }
    async fn cancel_with(&mut self, grace: Duration) {
        if self.child().try_wait().ok().flatten().is_some() {
            return;
        }
        let pid = rustix::process::Pid::from_raw(self.child().id() as i32).unwrap();
        let _ = rustix::process::kill_process(pid, rustix::process::Signal::TERM);
        let _ = tokio::time::timeout(grace, async {
            loop {
                if self.child().try_wait()?.is_some() {
                    return Ok::<(), io::Error>(());
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
    }
}
impl Drop for Owned {
    fn drop(&mut self) {
        if let Some(mut child) = self.0.take() {
            if child.try_wait().ok().flatten().is_none() {
                let pid = rustix::process::Pid::from_raw(child.id() as i32).unwrap();
                if rustix::process::getpgid(Some(pid)).ok() == Some(pid) {
                    let _ = rustix::process::kill_process_group(pid, rustix::process::Signal::KILL);
                }
                let _ = child.kill();
            }
            let _ = child.wait();
        }
    }
}
fn log(path: &Path) -> io::Result<File> {
    let file = OpenOptions::new()
        .append(true)
        .create(true)
        .mode(0o600)
        .custom_flags((rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK).bits() as i32)
        .open(path)?;
    let metadata = file.metadata()?;
    if !metadata.is_file()
        || metadata.uid() != rustix::process::geteuid().as_raw()
        || metadata.mode() & 0o077 != 0
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "daemon log must be a private regular file owned by the current user",
        ));
    }
    Ok(file)
}

// Library callers retain the child handle and must reap it. The one-shot CLI
// exits immediately after the handoff, allowing the OS to adopt the daemon.
pub async fn launch(arguments: Arguments) -> io::Result<Child> {
    if arguments.timeout.is_zero() {
        return Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "daemon startup timeout before spawning",
        ));
    }
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
    let parent = arguments
        .runtime
        .control_socket
        .as_ref()
        .unwrap()
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let notification = parent.join(format!(".as-{:016x}", rand::random::<u64>()));
    let bound = Bound::bind(&notification)?;
    let log = log(&arguments.log)?;
    let mut command = std::process::Command::new(std::env::current_exe()?);
    command
        .arg(if arguments.supervised {
            "__supervisor-daemon"
        } else {
            "__daemon-child"
        })
        .arg("--notify")
        .arg(&bound.path.path)
        .args(&arguments.raw)
        .stdin(Stdio::null())
        .stdout(log.try_clone()?)
        .stderr(log);
    if arguments.supervised {
        command
            .arg("--startup-timeout")
            .arg(arguments.timeout.as_millis().to_string());
    }
    let mut owned = Owned(Some(command.spawn()?));
    let pid = owned.child().id();
    let result = tokio::time::timeout(arguments.timeout, async {
        tokio::select! {
            biased;
            _ = terminate.recv() => Err(io::Error::new(io::ErrorKind::Interrupted,"daemon startup interrupted")),
            _ = interrupt.recv() => Err(io::Error::new(io::ErrorKind::Interrupted,"daemon startup interrupted")),
            result = async {
                loop {
                    if let Some(status) = owned.child().try_wait()? { return Err(io::Error::other(format!("daemon exited before readiness: {status}"))); }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            } => result,
            result = async {
                let (mut socket,_) = bound.listener.accept().await?;
                if peer_uid(&socket)? != rustix::process::geteuid().as_raw() { return Err(io::Error::new(io::ErrorKind::PermissionDenied,"startup peer belongs to another user")); }
                let mut frame = [0;72]; socket.read_exact(&mut frame).await?;
                if &frame[..4] != HEADER || &frame[4..68] != crate::release::BUILD.as_bytes() || u32::from_be_bytes(frame[68..].try_into().unwrap()) != pid {
                    return Err(invalid("invalid daemon startup identity"));
                }
                socket.write_u8(1).await?;
                Ok(())
            } => result,
        }
    }).await.unwrap_or_else(|_| Err(io::Error::new(io::ErrorKind::TimedOut,"daemon startup timed out")));
    // No cancellation point between acknowledging and releasing ownership.
    match result {
        Ok(()) => Ok(owned.0.take().unwrap()),
        Err(error) => {
            owned.cancel_with(arguments.shutdown_grace).await;
            Err(io::Error::new(
                error.kind(),
                format!("{error}; inspect daemon log {}", arguments.log.display()),
            ))
        }
    }
}

#[cfg(test)]
mod tests;
