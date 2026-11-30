use super::*;
use crate::private_socket::{Bound, peer_uid};
use std::{path::Path, sync::Arc};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{UnixStream, unix::OwnedWriteHalf},
    sync::{Mutex, watch},
    task::{JoinHandle, JoinSet},
};

const HEADER: &[u8; 4] = b"AEH1";
const IO: Duration = Duration::from_secs(10);
#[derive(Clone, Debug)]
pub(super) struct Status {
    pub ready: u64,
    pub beat: Instant,
    pub orderly: bool,
}
pub struct Node {
    writer: Arc<Mutex<OwnedWriteHalf>>,
    lost: watch::Receiver<bool>,
    tasks: JoinSet<()>,
}
impl Node {
    pub async fn connect(path: &Path) -> io::Result<Self> {
        let socket = tokio::time::timeout(IO, async {
            let mut socket = UnixStream::connect(path).await?;
            if peer_uid(&socket)? != rustix::process::geteuid().as_raw() {
                return Err(invalid("supervisor uid mismatch"));
            }
            socket.write_all(HEADER).await?;
            socket.write_all(crate::release::BUILD.as_bytes()).await?;
            socket.write_u32(std::process::id()).await?;
            if socket.read_u8().await? != 1 {
                return Err(invalid("invalid supervisor acknowledgement"));
            }
            Ok(socket)
        })
        .await
        .map_err(|_| {
            io::Error::new(io::ErrorKind::TimedOut, "supervisor connection timed out")
        })??;
        let (mut read, write) = socket.into_split();
        let writer = Arc::new(Mutex::new(write));
        let (lost, receiver) = watch::channel(false);
        let mut tasks = JoinSet::new();
        let disconnected = lost.clone();
        tasks.spawn(async move {
            let _ = read.read_u8().await;
            disconnected.send_replace(true);
        });
        let heartbeat = writer.clone();
        tasks.spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(250)).await;
                if !matches!(
                    tokio::time::timeout(IO, async { heartbeat.lock().await.write_u8(b'H').await })
                        .await,
                    Ok(Ok(()))
                ) {
                    lost.send_replace(true);
                    break;
                }
            }
        });
        Ok(Self {
            writer,
            lost: receiver,
            tasks,
        })
    }
    pub fn loss(&self) -> watch::Receiver<bool> {
        self.lost.clone()
    }
    pub async fn ready(&self) -> io::Result<()> {
        self.send(b'R').await
    }
    async fn send(&self, byte: u8) -> io::Result<()> {
        tokio::time::timeout(IO, async { self.writer.lock().await.write_u8(byte).await })
            .await
            .map_err(|_| {
                io::Error::new(io::ErrorKind::TimedOut, "supervisor notification timed out")
            })?
    }
    pub async fn finish(mut self, orderly: bool) -> io::Result<()> {
        let result = if orderly {
            self.send(b'O').await
        } else {
            Ok(())
        };
        self.tasks.abort_all();
        while self.tasks.join_next().await.is_some() {}
        result
    }
}
pub(super) fn observe(
    bound: Bound,
    pid: u32,
    timeout: Duration,
) -> (watch::Receiver<Status>, JoinHandle<io::Result<()>>) {
    let (status, receiver) = watch::channel(Status {
        ready: 0,
        beat: Instant::now(),
        orderly: false,
    });
    let task = tokio::spawn(async move {
        let mut socket = tokio::time::timeout(timeout, async {
            let (mut socket, _) = bound.listener.accept().await?;
            if peer_uid(&socket)? != rustix::process::geteuid().as_raw() {
                return Err(invalid("child uid mismatch"));
            }
            let mut frame = [0; 72];
            socket.read_exact(&mut frame).await?;
            if &frame[..4] != HEADER
                || &frame[4..68] != crate::release::BUILD.as_bytes()
                || u32::from_be_bytes(frame[68..].try_into().unwrap()) != pid
            {
                return Err(invalid("supervised child identity mismatch"));
            }
            socket.write_u8(1).await?;
            Ok(socket)
        })
        .await
        .map_err(|_| {
            io::Error::new(io::ErrorKind::TimedOut, "child monitor handshake timed out")
        })??;
        drop(bound);
        loop {
            let byte = match socket.read_u8().await {
                Ok(b) => b,
                Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => return Ok(()),
                Err(error) => return Err(error),
            };
            let mut next = status.borrow().clone();
            next.beat = Instant::now();
            match byte {
                b'H' => (),
                b'R' => {
                    next.ready = next
                        .ready
                        .checked_add(1)
                        .ok_or_else(|| io::Error::other("child generation exhausted"))?
                }
                b'O' => next.orderly = true,
                _ => return Err(invalid("invalid child heartbeat")),
            }
            if next.orderly && byte != b'O' {
                return Err(invalid("child sent data after orderly stop"));
            }
            status.send_replace(next);
            if byte == b'O' {
                return Ok(());
            }
        }
    });
    (receiver, task)
}

#[cfg(test)]
mod tests;
