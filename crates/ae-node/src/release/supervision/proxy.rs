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

// Forward exactly one framed request. The admin worker and release client
// already enforce the parsed command timeout. Guessing it here from the
// first argument used to cut off migrations and long -t requests at 60 s.
async fn relay(client: &mut UnixStream, path: PathBuf) -> io::Result<()> {
    use crate::admin::{FRAME_BYTES, IO_TIMEOUT};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let mut upstream = tokio::time::timeout(IO_TIMEOUT, async {
        let mut upstream = UnixStream::connect(path).await?;
        if peer_uid(&upstream)? != rustix::process::geteuid().as_raw() {
            return Err(invalid("admin upstream uid mismatch"));
        }
        let size = client.read_u32().await?;
        if size as usize > FRAME_BYTES {
            return Err(invalid("admin frame too large"));
        }
        upstream.write_u32(size).await?;
        let mut frame = (&mut *client).take(u64::from(size));
        if tokio::io::copy(&mut frame, &mut upstream).await? != u64::from(size) {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        Ok::<_, io::Error>(upstream)
    })
    .await??;

    // Keep streaming progress without buffering the full reply. The
    // supervisor also drops this connection on a child change or stop.
    let (mut input, mut output) = client.split();
    let (mut reply, mut request) = upstream.split();
    let responses = async {
        let mut buf = [0; 8192];
        loop {
            let n = reply.read(&mut buf).await?;
            if n == 0 {
                return Ok(());
            }
            tokio::time::timeout(IO_TIMEOUT, output.write_all(&buf[..n])).await??;
        }
    };
    tokio::pin!(responses);
    tokio::select! {
        result = &mut responses => result,
        read = input.read_u8() => match read {
            Ok(_) => Err(invalid("unexpected second admin request")),
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
                // Let the child observe disconnect before it claims a
                // database operation. Preserve the reply for legacy callers
                // that close only the write half of an ordinary command.
                request.shutdown().await?;
                tokio::time::timeout(Duration::from_secs(60), responses).await?
            }
            Err(e) => Err(e),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_socket::Directory;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn elapse(seconds: u64) {
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(seconds)).await;
        tokio::time::sleep(Duration::from_millis(1)).await;
        tokio::time::resume();
    }

    async fn request(path: PathBuf, child: &Bound, bytes: Vec<u8>) -> (UnixStream, UnixStream) {
        let mut caller = UnixStream::connect(path).await.unwrap();
        let (mut target, _) = child.listener.accept().await.unwrap();
        let send = async {
            caller.write_u32(bytes.len() as u32).await.unwrap();
            for part in bytes.chunks(9001) {
                caller.write_all(part).await.unwrap();
            }
        };
        let receive = async {
            assert_eq!(target.read_u32().await.unwrap() as usize, bytes.len());
            let mut received = vec![0; bytes.len()];
            target.read_exact(&mut received).await.unwrap();
            assert_eq!(received, bytes);
        };
        tokio::join!(send, receive);
        (caller, target)
    }

    #[tokio::test]
    async fn delayed_replies_follow_the_child_deadline_on_the_original_connection() {
        let directory = Directory::new();
        let target = Directory::new();
        let child = Bound::bind(&target.path()).unwrap();
        let (_sender, watch) = watch::channel(Some(target.path()));
        let proxy = Proxy::bind(&directory.path(), watch).unwrap();
        for (argv, seconds) in [
            (&["db_migrate", "-s"][..], 3599),
            (&["db_rollback", "-h", "10"], 120),
            (&["db_safe_access_scan", "--tree", "calls"], 200),
            (&["offline", "on", "-t70000"], 65),
            (&["maintenance", "off", "-t120000"], 100),
            (&["tx_pool", "size", "-t90000"], 89),
            (&["peers", "list", "connected", "-t120000"], 119),
        ] {
            let (mut caller, mut upstream) =
                request(directory.path(), &child, serde_json::to_vec(argv).unwrap()).await;
            let progress = b"\x02\0\0\0\x01.";
            if argv[0] == "db_safe_access_scan" {
                upstream.write_all(progress).await.unwrap();
                let mut data = [0; 6];
                caller.read_exact(&mut data).await.unwrap();
                assert_eq!(&data, progress);
            }
            elapse(seconds).await;
            let reply = b"\0\0\0\0\x02ok";
            upstream.write_all(reply).await.unwrap();
            drop(upstream);
            let mut data = vec![];
            caller.read_to_end(&mut data).await.unwrap();
            assert_eq!(data, reply, "{argv:?}");
        }
        proxy.join().await.unwrap();
    }

    #[tokio::test]
    async fn target_replacement_and_stop_close_pending_calls_without_replay() {
        let directory = Directory::new();
        let first = Directory::new();
        let second = Directory::new();
        let a = Bound::bind(&first.path()).unwrap();
        let b = Bound::bind(&second.path()).unwrap();
        let (sender, watch) = watch::channel(Some(first.path()));
        let proxy = Proxy::bind(&directory.path(), watch).unwrap();
        let body =
            serde_json::to_vec(&["tx_pool", "push", &"x".repeat(512 << 10), "-t90000"]).unwrap();
        let (mut caller, mut old) = request(directory.path(), &a, body).await;
        sender.send_replace(Some(second.path()));
        let mut buf = [0; 1];
        assert_eq!(caller.read(&mut buf).await.unwrap(), 0);
        assert_eq!(old.read(&mut buf).await.unwrap(), 0);
        // The very first frame at the new child must be the new request.
        let (mut caller, mut new) = request(directory.path(), &b, br#"["status"]"#.to_vec()).await;
        proxy.join().await.unwrap();
        assert_eq!(caller.read(&mut buf).await.unwrap(), 0);
        assert_eq!(new.read(&mut buf).await.unwrap(), 0);
    }

    #[tokio::test]
    async fn relay_bounds_partial_and_oversize_requests_before_waiting_for_a_reply() {
        let directory = Directory::new();
        let target = Directory::new();
        let child = Bound::bind(&target.path()).unwrap();
        let (_sender, watch) = watch::channel(Some(target.path()));
        let proxy = Proxy::bind(&directory.path(), watch).unwrap();
        for size in [u32::MAX, 2048] {
            let mut caller = UnixStream::connect(directory.path()).await.unwrap();
            let (mut upstream, _) = child.listener.accept().await.unwrap();
            caller.write_u32(size).await.unwrap();
            if size == 2048 {
                caller.write_all(b"[").await.unwrap();
                assert_eq!(upstream.read_u32().await.unwrap(), size);
                assert_eq!(upstream.read_u8().await.unwrap(), b'[');
                elapse(11).await;
            }
            let mut buf = [0; 1];
            assert_eq!(upstream.read(&mut buf).await.unwrap(), 0);
            assert_eq!(caller.read(&mut buf).await.unwrap(), 0);
        }
        proxy.join().await.unwrap();
    }

    #[tokio::test]
    async fn caller_eof_reaches_the_owner_and_a_half_closed_reader_can_finish() {
        let directory = Directory::new();
        let target = Directory::new();
        let child = Bound::bind(&target.path()).unwrap();
        let (_sender, watch) = watch::channel(Some(target.path()));
        let proxy = Proxy::bind(&directory.path(), watch).unwrap();
        for name in ["status", "db_rollback", "db_migrate", "db_safe_access_scan"] {
            let (mut caller, mut upstream) = request(
                directory.path(),
                &child,
                serde_json::to_vec(&[name]).unwrap(),
            )
            .await;
            let mut buf = [0; 1];
            if name == "status" {
                caller.shutdown().await.unwrap();
                assert_eq!(upstream.read(&mut buf).await.unwrap(), 0);
                upstream.write_all(b"reply").await.unwrap();
                drop(upstream);
                let mut data = vec![];
                caller.read_to_end(&mut data).await.unwrap();
                assert_eq!(data, b"reply");
            } else {
                drop(caller);
                assert_eq!(upstream.read(&mut buf).await.unwrap(), 0);
            }
        }
        proxy.join().await.unwrap();
    }

    #[tokio::test]
    async fn supervised_release_client_keeps_its_deadline_and_reports_uncertain_mutations() {
        use crate::admin::{Arguments, execute};
        let directory = Directory::new();
        let target = Directory::new();
        let child = Bound::bind(&target.path()).unwrap();
        let (_sender, watch) = watch::channel(Some(target.path()));
        let proxy = Proxy::bind(&directory.path(), watch).unwrap();
        for (argv, wait, timely) in [
            (&["db_migrate", "-s"][..], 3599, true),
            (&["offline", "on", "-t90000"], 83, true),
            (&["maintenance", "off", "-t120000"], 90, true),
            (&["tx_pool", "size", "-t90000"], 75, true),
            (&["peers", "list", "connected", "-t200000"], 170, true),
            (&["tx_pool", "size", "-t90000"], 101, false),
            (&["db_migrate"], 3611, false),
        ] {
            let args = [
                OsString::from("--socket"),
                directory.path().into_os_string(),
            ]
            .into_iter()
            .chain(argv.iter().map(OsString::from));
            let pending = tokio::spawn(execute(Arguments::parse(args).unwrap()));
            let (mut owner, _) = child.listener.accept().await.unwrap();
            let len = owner.read_u32().await.unwrap();
            let mut frame = vec![0; len as usize];
            owner.read_exact(&mut frame).await.unwrap();
            assert_eq!(serde_json::from_slice::<Vec<String>>(&frame).unwrap(), argv);
            elapse(wait).await;
            if timely {
                owner.write_all(b"\0\0\0\0\x02ok").await.unwrap();
                let response = pending.await.unwrap().unwrap();
                assert!(response.success);
                assert_eq!(response.text, "ok");
            } else {
                let error = pending.await.unwrap().unwrap_err();
                assert_eq!(error.kind(), io::ErrorKind::TimedOut);
                assert_eq!(
                    error.to_string().contains("outcome is unknown"),
                    argv[0] == "db_migrate"
                );
                assert_eq!(
                    owner.read_u8().await.unwrap_err().kind(),
                    io::ErrorKind::UnexpectedEof
                );
            }
        }
        proxy.join().await.unwrap();
    }
}
