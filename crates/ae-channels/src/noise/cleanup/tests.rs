use super::*;
#[cfg(unix)]
use std::sync::atomic::{AtomicBool, Ordering};
#[cfg(unix)]
use tokio::time::Instant;
use tokio::{net::TcpSocket, time::timeout};

async fn completed(mut status: watch::Receiver<bool>) {
    timeout(Duration::from_secs(5), async {
        while !*status.borrow_and_update() {
            status.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn capacity_and_cancelled_finish_preserve_live_descriptor_custody() {
    let owner = Owner::new(2, 1).unwrap();
    let handle = owner.handle();
    let first = TcpSocket::new_v4().unwrap();
    let second = TcpSocket::new_v4().unwrap();
    let third = TcpSocket::new_v4().unwrap();
    let a = handle.register(&first).unwrap();
    let b = handle.register(&second).unwrap();
    assert!(
        matches!(handle.register(&third), Err(error) if error.kind() == io::ErrorKind::WouldBlock)
    );
    assert_eq!(handle.status().active, 2);
    let done = a.completion();
    drop(first);
    drop(a);
    completed(done).await;
    let c = handle.register(&third).unwrap();
    assert_eq!(handle.status().active, 2);
    assert!(
        timeout(Duration::from_millis(20), owner.finish())
            .await
            .is_err()
    );
    assert!(handle.status().closed);
    assert!(!handle.status().joined);
    assert!(
        matches!(handle.register(&second), Err(error) if error.kind() == io::ErrorKind::NotConnected)
    );
    drop(owner);
    let b_done = b.completion();
    let c_done = c.completion();
    drop(second);
    drop(b);
    drop(third);
    drop(c);
    completed(b_done).await;
    completed(c_done).await;
    timeout(Duration::from_secs(5), handle.finish())
        .await
        .unwrap();
    assert_eq!(
        handle.status(),
        Status {
            capacity: 2,
            active: 0,
            retiring: 0,
            workers: 0,
            closed: true,
            joined: true,
            failed: false
        }
    );
}

#[tokio::test]
async fn ready_socket_cleanup_preserves_release_order_across_slot_indices() {
    struct Record(usize, Arc<Mutex<Vec<usize>>>);
    impl Drop for Record {
        fn drop(&mut self) {
            self.1.lock().unwrap().push(self.0);
        }
    }
    struct Gate {
        started: std::sync::mpsc::Sender<()>,
        release: std::sync::mpsc::Receiver<()>,
        record: Record,
    }
    impl Drop for Gate {
        fn drop(&mut self) {
            let _ = self.started.send(());
            let _ = self.release.recv_timeout(Duration::from_secs(5));
            // The record field follows this guard's bounded wait.
            let _ = &self.record;
        }
    }
    let owner = Owner::new(3, 1).unwrap();
    let handle = owner.handle();
    let records = Arc::new(Mutex::new(Vec::new()));
    let mut sockets = Vec::new();
    let mut leases = Vec::new();
    for index in 0..3 {
        let socket = TcpSocket::new_v4().unwrap();
        let lease = handle.register(&socket).unwrap();
        assert_eq!(lease.index, index);
        sockets.push(socket);
        leases.push(Some(lease));
    }
    let (started, waiting) = std::sync::mpsc::channel();
    let (release, released) = std::sync::mpsc::channel();
    leases[2].as_ref().unwrap().retain(Box::new(Gate {
        started,
        release: released,
        record: Record(2, records.clone()),
    }));
    leases[1]
        .as_ref()
        .unwrap()
        .retain(Box::new(Record(1, records.clone())));
    leases[0]
        .as_ref()
        .unwrap()
        .retain(Box::new(Record(0, records.clone())));
    drop(sockets);
    drop(leases[2].take());
    timeout(Duration::from_secs(2), async {
        while waiting.try_recv().is_err() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    drop(leases[1].take());
    drop(leases[0].take());
    assert_eq!(handle.status().retiring, 3);
    release.send(()).unwrap();
    owner.finish().await;
    assert_eq!(*records.lock().unwrap(), [2, 1, 0]);
    assert!(handle.status().joined);
}

#[cfg(unix)]
struct Retained(Arc<AtomicBool>);
#[cfg(unix)]
impl Drop for Retained {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

#[cfg(unix)]
#[tokio::test]
async fn last_descriptor_close_and_retained_resources_do_not_block_the_executor() {
    use nix::sys::socket::{setsockopt, sockopt};
    let owner = Owner::new(1, 1).unwrap();
    let handle = owner.handle();
    let listener = TcpSocket::new_v4().unwrap();
    listener.set_recv_buffer_size(1024).unwrap();
    listener.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let listener = listener.listen(1).unwrap();
    let raw = TcpSocket::new_v4().unwrap();
    raw.set_send_buffer_size(1024).unwrap();
    let lease = handle.register(&raw).unwrap();
    let done = lease.completion();
    // This blocking control deliberately exercises an actual OS close wait.
    // Production leaves the descriptor nonblocking, like inet_drv.
    let ticks = if cfg!(target_vendor = "apple") {
        100
    } else {
        1
    };
    setsockopt(
        &raw,
        sockopt::Linger,
        &nix::libc::linger {
            l_onoff: 1,
            l_linger: ticks,
        },
    )
    .unwrap();
    let (stream, accepted) = tokio::join!(
        raw.connect(listener.local_addr().unwrap()),
        listener.accept()
    );
    let stream = stream.unwrap();
    let (mut peer, _) = accepted.unwrap();
    let payload = [42; 16384];
    let mut accepted_bytes = 0;
    let mut blocked = false;
    let end = Instant::now() + Duration::from_millis(300);
    while Instant::now() < end && accepted_bytes < 8 << 20 {
        match stream.try_write(&payload) {
            Ok(n) => {
                assert!(n > 0);
                accepted_bytes += n;
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                blocked = true;
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            result => panic!("local write: {result:?}"),
        }
    }
    assert!(blocked && accepted_bytes > 0 && accepted_bytes < 8 << 20);
    drop(stream);
    {
        let state = handle.0.state.lock().unwrap();
        let Slot::Live(job) = &state.slots[lease.index] else {
            panic!()
        };
        job.socket.set_nonblocking(false).unwrap();
    }
    let retired = Arc::new(AtomicBool::new(false));
    lease.retain(Box::new(Retained(retired.clone())));
    let started = Instant::now();
    drop(lease);
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(started.elapsed() < Duration::from_millis(300));
    assert!(!*done.borrow());
    assert!(!retired.load(Ordering::SeqCst));
    assert_eq!(handle.status().active, 1);
    assert_eq!(handle.status().retiring, 1);
    assert!(
        timeout(Duration::from_millis(20), owner.finish())
            .await
            .is_err()
    );
    completed(done).await;
    assert!(started.elapsed() >= Duration::from_millis(800));
    assert!(retired.load(Ordering::SeqCst));
    owner.finish().await;
    assert!(handle.status().joined);
    use tokio::io::AsyncReadExt;
    let mut actual = Vec::new();
    timeout(Duration::from_secs(5), peer.read_to_end(&mut actual))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(actual.len(), accepted_bytes);
    assert!(actual.iter().all(|byte| *byte == 42));
}
