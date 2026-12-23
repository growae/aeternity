use super::*;
use crate::private_socket::{Bound, peer_uid};
use std::{io::Write, path::Path, process::ExitCode};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
    sync::watch,
    task::{JoinHandle, JoinSet},
};

const FRAME: usize = 512;
const IO_TIMEOUT: Duration = Duration::from_secs(10);
async fn read(socket: &mut UnixStream) -> io::Result<serde_json::Value> {
    let length = socket.read_u32().await? as usize;
    if length > FRAME {
        return Err(invalid("control frame too large"));
    }
    let mut bytes = vec![0; length];
    socket.read_exact(&mut bytes).await?;
    serde_json::from_slice(&bytes).map_err(Into::into)
}
async fn write(socket: &mut UnixStream, value: &serde_json::Value) -> io::Result<()> {
    let bytes = serde_json::to_vec(value)?;
    if bytes.len() > FRAME {
        return Err(invalid("control frame too large"));
    }
    socket.write_u32(bytes.len() as u32).await?;
    socket.write_all(&bytes).await
}
pub struct Server {
    stop: watch::Sender<bool>,
    task: Option<JoinHandle<io::Result<()>>>,
}
impl Server {
    pub fn bind(path: &Path, control: Handle) -> io::Result<Self> {
        Self::bind_endpoint(path, control)
    }
    pub(crate) fn bind_endpoint(path: &Path, control: impl Endpoint) -> io::Result<Self> {
        let bound = Bound::bind(path)?;
        let (stop, mut stopped) = watch::channel(false);
        let task = tokio::spawn(async move {
            let mut clients = JoinSet::new();
            let result = loop {
                tokio::select! {
                    biased;
                    _=stopped.changed()=>break Ok(()),
                    result=clients.join_next(), if !clients.is_empty()=> {
                        if result.is_some_and(|r|r.is_err()) { break Err(io::Error::other("control client task failed")); }
                    }
                    accepted=bound.listener.accept(), if clients.len()<16=> {
                        let (socket,_)=match accepted {Ok(v)=>v,Err(e)=>break Err(e)};
                        if !peer_uid(&socket).is_ok_and(|uid|uid==rustix::process::geteuid().as_raw()) { continue; }
                        clients.spawn(serve(socket,control.clone(),stopped.clone()));
                    }
                }
            };
            drop(bound);
            while let Some(result) = clients.join_next().await {
                result.map_err(io::Error::other)?;
            }
            result
        });
        Ok(Self {
            stop,
            task: Some(task),
        })
    }
    pub fn is_finished(&self) -> bool {
        self.task.as_ref().is_none_or(|t| t.is_finished())
    }
    pub async fn join(mut self) -> io::Result<()> {
        self.stop.send_replace(true);
        self.task.take().unwrap().await.map_err(io::Error::other)?
    }
}
impl Drop for Server {
    fn drop(&mut self) {
        self.stop.send_replace(true);
    }
}
async fn serve(mut socket: UnixStream, control: impl Endpoint, mut stopped: watch::Receiver<bool>) {
    if *stopped.borrow() {
        return;
    }
    let input = tokio::select! {
        biased;
        _=stopped.changed()=>return,
        value=tokio::time::timeout(IO_TIMEOUT,read(&mut socket))=>value,
    };
    let Ok(Ok(value)) = input else { return };
    let Some(values) = value.as_array().filter(|v| v.len() == 2 && v[0] == 1) else {
        return;
    };
    let Some(action) = values[1].as_str().and_then(Action::parse) else {
        return;
    };
    // A disconnected caller does not cancel a submitted process mutation.
    let response = tokio::select! {
        biased;
        response=control.request(action)=>response,
        _=stopped.changed()=>return,
    };
    let _ = tokio::time::timeout(IO_TIMEOUT, write(&mut socket, &response)).await;
}
// A submission is never retried: an I/O failure can hide an accepted mutation.
pub(crate) async fn exchange(path: &Path, action: Action) -> io::Result<serde_json::Value> {
    let timeout = if action == Action::Reload {
        Duration::from_secs(60)
    } else {
        IO_TIMEOUT
    };
    tokio::time::timeout(timeout, async {
        let mut socket = UnixStream::connect(path).await?;
        if peer_uid(&socket)? != rustix::process::geteuid().as_raw() {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "control peer uid mismatch",
            ));
        }
        write(&mut socket, &serde_json::json!([1, action.name()])).await?;
        let response = read(&mut socket).await?;
        if response["version"] != 1 || !response["ok"].is_boolean() {
            return Err(invalid("invalid control response"));
        }
        Ok(response)
    })
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "control exchange timed out"))?
}
async fn request(arguments: &Arguments) -> io::Result<()> {
    let mut attempted = false;
    let result = tokio::time::timeout(arguments.timeout, async {
        if arguments.timeout.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "release timeout before submission",
            ));
        }
        let mut socket = UnixStream::connect(&arguments.socket).await?;
        if peer_uid(&socket)? != rustix::process::geteuid().as_raw() {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "control socket belongs to a different user",
            ));
        }
        attempted = true;
        write(
            &mut socket,
            &serde_json::json!([1, arguments.action.name()]),
        )
        .await?;
        let response = read(&mut socket).await?;
        let pid = response["pid"]
            .as_u64()
            .filter(|n| *n > 0 && *n <= i32::MAX as u64)
            .ok_or_else(|| invalid("invalid control PID"))?;
        if response["version"] != 1 || !response["ok"].is_boolean() {
            return Err(invalid("invalid control response"));
        }
        if response["ok"] == false {
            attempted = false;
            return Err(io::Error::other(match response["result"].as_str() {
                Some("rejected") => "reload rejected; current runtime unchanged",
                Some("recovered") => "reload failed; previous configuration restored",
                Some("stopped") => "reload interrupted by shutdown",
                _ => "node control unavailable or transition already in progress",
            }));
        }
        if response["uncertain"] == true {
            return Err(io::Error::other("child acknowledgement was not received"));
        }
        match arguments.action {
            Action::Ping => writeln!(io::stdout().lock(), "pong")?,
            Action::Pid => writeln!(io::stdout().lock(), "{pid}")?,
            Action::Stop => {
                let pid = match response.get("supervisor_pid") {
                    Some(value) => value
                        .as_u64()
                        .filter(|n| *n > 0 && *n <= i32::MAX as u64)
                        .ok_or_else(|| invalid("invalid supervisor PID"))?,
                    None => pid,
                };
                // Linux terminates every process in a PID namespace when its
                // init exits. A client inside that container cannot outlive
                // PID 1 to observe its exit. Return on the owner's confirmed
                // stop acknowledgement and let the runtime reap the container.
                if cfg!(target_os = "linux") && pid == 1 {
                    return Ok(());
                }
                let pid = rustix::process::Pid::from_raw(pid as i32).unwrap();
                loop {
                    match rustix::process::test_kill_process(pid) {
                        Err(rustix::io::Errno::SRCH) => break,
                        Ok(()) => tokio::time::sleep(Duration::from_millis(10)).await,
                        Err(e) => return Err(e.into()),
                    }
                }
            }
            Action::Restart | Action::Reboot | Action::Reload => (),
        }
        Ok(())
    })
    .await
    .unwrap_or_else(|_| {
        Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "release command timed out",
        ))
    });
    result.map_err(|error| {
        if attempted && arguments.action.mutates() {
            io::Error::other(format!(
                "{error}; command outcome is unknown; do not retry automatically"
            ))
        } else {
            error
        }
    })
}

pub async fn execute(arguments: Arguments) -> ExitCode {
    match request(&arguments).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            if arguments.action == Action::Ping {
                let _ = writeln!(io::stdout().lock(), "Node is not running!");
            } else if arguments.action == Action::Pid {
                let _ = writeln!(io::stdout().lock());
            } else {
                let _ = writeln!(io::stderr().lock(), "{error}");
            }
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests;
