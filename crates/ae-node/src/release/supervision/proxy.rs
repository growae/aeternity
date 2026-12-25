use super::*;
use crate::private_socket::{Bound, peer_uid};
use std::path::{Path, PathBuf};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use tokio::{
    net::UnixStream,
    sync::watch,
    task::{JoinHandle, JoinSet},
};

pub(super) struct Proxy {
    paused: Arc<AtomicBool>,
    stop: watch::Sender<bool>,
    task: Option<JoinHandle<io::Result<()>>>,
}
impl Proxy {
    pub fn bind(path: &Path, target: watch::Receiver<Option<PathBuf>>) -> io::Result<Self> {
        let bound = Bound::bind(path)?;
        let (stop, mut stopped) = watch::channel(false);
        let paused = Arc::new(AtomicBool::new(false));
        let gate = paused.clone();
        let task = tokio::spawn(async move {
            let mut clients = JoinSet::new();
            let result = loop {
                tokio::select! {
                    biased;
                    _=stopped.changed()=>break Ok(()),
                    result=clients.join_next(),if !clients.is_empty()=>{if result.is_some_and(|r|r.is_err()){break Err(io::Error::other("admin proxy task failed"));}},
                    accepted=bound.listener.accept(),if clients.len()<16=>{
                        let (mut client,_)=match accepted {Ok(v)=>v,Err(e)=>break Err(e)};
                        if !peer_uid(&client).is_ok_and(|uid|uid==rustix::process::geteuid().as_raw()) {continue;}
                        if gate.load(Ordering::Acquire) {continue;}
                        let mut target=target.clone();
                        let Some(path)=target.borrow_and_update().clone() else {continue;};
                        let mut stopped=stopped.clone();
                        clients.spawn(async move {
                            // The target is captured once. No bytes are replayed to a replacement.
                            tokio::select! {
                                biased;
                                _=stopped.changed()=>(),
                                _=target.changed()=>(),
                                _=relay(&mut client, path)=>(),
                            }
                        });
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
            paused,
            stop,
            task: Some(task),
        })
    }
    pub fn pause(&self, paused: bool) {
        self.paused.store(paused, Ordering::Release);
    }
    pub fn is_finished(&self) -> bool {
        self.task.as_ref().is_none_or(|t| t.is_finished())
    }
    pub async fn join(mut self) -> io::Result<()> {
        self.stop.send_replace(true);
        self.task.take().unwrap().await.map_err(io::Error::other)?
    }
}
impl Drop for Proxy {
    fn drop(&mut self) {
        self.stop.send_replace(true);
    }
}

// Read only enough of the first framed argv to recognize long-running
// commands from the release client. Forward the original bytes once. The
// child retains responsibility for parsing, limits and the request timer.
async fn relay(client: &mut UnixStream, path: PathBuf) -> io::Result<()> {
    let deadline = Instant::now() + Duration::from_secs(60);
    let (mut upstream, extended) = tokio::time::timeout_at(deadline, async {
        let mut upstream = UnixStream::connect(path).await?;
        if peer_uid(&upstream)? != rustix::process::geteuid().as_raw() {
            return Err(invalid("admin upstream uid mismatch"));
        }
        let extended = prefix(client, &mut upstream).await?;
        Ok::<_, io::Error>((upstream, extended))
    })
    .await??;
    if extended {
        tokio::time::timeout_at(
            deadline + Duration::from_secs(3600),
            responses(client, &mut upstream),
        )
        .await??;
    } else {
        tokio::time::timeout_at(
            deadline,
            tokio::io::copy_bidirectional(client, &mut upstream),
        )
        .await??;
    }
    Ok(())
}

// Only a child response may take the extended wait. Release the proxy
// slot on either disconnect, and bound the delivery of each progress chunk.
async fn responses(client: &mut UnixStream, upstream: &mut UnixStream) -> io::Result<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let (mut input, mut output) = client.split();
    let (mut reply, mut request) = upstream.split();
    let mut buf = [0; 8192];
    tokio::select! {
        sent = tokio::io::copy(&mut input, &mut request) => sent.map(|_| ()),
        result = async {
            loop {
                let n = reply.read(&mut buf).await?;
                if n == 0 {return Ok(());}
                tokio::time::timeout(Duration::from_secs(10),output.write_all(&buf[..n])).await??;
            }
        } => result
    }
}

async fn prefix(client: &mut UnixStream, upstream: &mut UnixStream) -> io::Result<bool> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    const SCAN: &[u8] = br#"["db_safe_access_scan""#;
    const ROLLBACK: &[u8] = br#"["db_rollback""#;
    let size = client.read_u32().await?;
    let mut bytes = [0; SCAN.len() + 1];
    let count = bytes.len().min(size as usize);
    let first = &mut bytes[..count];
    client.read_exact(first).await?;
    upstream.write_u32(size).await?;
    upstream.write_all(first).await?;
    Ok([SCAN, ROLLBACK]
        .iter()
        .any(|arg| first.starts_with(arg) && matches!(first.get(arg.len()), Some(b',' | b']'))))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn proxy_extends_only_database_operations_and_preserves_frames_and_eof() {
        for (argv, extended) in [
            (vec!["db_rollback", "-h", "10"], true),
            (vec!["db_safe_access_scan"], true),
            (vec!["db_safe_access_scan", "--tree", "calls"], true),
            (vec!["db_rollback_old", "-h", "1"], false),
            (vec!["help", "db_rollback"], false),
            (vec!["ping"], false),
        ] {
            let (mut caller, mut client) = UnixStream::pair().unwrap();
            let (mut upstream, mut child) = UnixStream::pair().unwrap();
            let data = serde_json::to_vec(&argv).unwrap();
            caller.write_u32(data.len() as u32).await.unwrap();
            caller.write_all(&data).await.unwrap();
            assert_eq!(prefix(&mut client, &mut upstream).await.unwrap(), extended);
            let task = tokio::spawn(async move { responses(&mut client, &mut upstream).await });
            assert_eq!(child.read_u32().await.unwrap(), data.len() as u32);
            let mut bytes = vec![0; data.len()];
            child.read_exact(&mut bytes).await.unwrap();
            assert_eq!(bytes, data);
            child.write_all(b"reply").await.unwrap();
            let mut reply = [0; 5];
            caller.read_exact(&mut reply).await.unwrap();
            assert_eq!(&reply, b"reply");
            if argv.len() == 1 {
                drop(child);
                tokio::time::timeout(Duration::from_secs(2), task)
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap();
                assert_eq!(caller.read(&mut reply).await.unwrap(), 0);
                continue;
            }
            drop(caller);
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(2), child.read_u8())
                    .await
                    .unwrap()
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::UnexpectedEof
            );
            drop(child);
            task.await.unwrap().unwrap();
        }
    }
}
