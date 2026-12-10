use super::*;
use crate::noise::{
    cleanup,
    socket::{self, Linger, Socket},
    watermarks::Watermarks,
};
use std::sync::atomic::AtomicUsize;

struct Retained(Arc<AtomicUsize>);
impl Drop for Retained {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

async fn pair(owner: &cleanup::Owner, value: i32) -> (Connection, Connection) {
    let listener = TcpSocket::new_v4().unwrap();
    listener.set_recv_buffer_size(1024).unwrap();
    listener.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let listener = listener.listen(1).unwrap();
    let raw = TcpSocket::new_v4().unwrap();
    raw.set_send_buffer_size(1024).unwrap();
    let lease = owner.handle().register(&raw).unwrap();
    let close = socket::apply(
        &raw,
        Linger {
            enabled: true,
            value,
        },
    );
    assert_eq!(
        close.effective,
        Linger {
            enabled: true,
            value
        }
    );
    let (a, b) = tokio::join!(
        raw.connect(listener.local_addr().unwrap()),
        listener.accept()
    );
    let a = Socket::new(a.unwrap(), Some(lease), close);
    let (a, b) = tokio::join!(
        Connection::handshake_owned(a, Role::Initiator, &[], Limits::default(), None, deadline()),
        Connection::handshake(
            b.unwrap().0,
            Role::Responder,
            &[],
            Limits::default(),
            deadline()
        )
    );
    (a.unwrap(), b.unwrap())
}

#[tokio::test]
async fn positive_linger_port_wait_keeps_final_output_owned_until_readback() {
    let owner = cleanup::Owner::new(1, 1).unwrap();
    let (mut a, b) = pair(&owner, 1).await;
    a.set_watermarks(Watermarks {
        high: 2 << 20,
        low: 1 << 20,
    });
    let budget = Budget::new(MEMORY, MEMORY).unwrap();
    let retired = Arc::new(AtomicUsize::new(0));
    let a = Session::spawn_retained(
        a,
        budget.clone(),
        Config::default(),
        Some(Box::new(Retained(retired.clone()))),
    )
    .unwrap();
    let sender = a.sender();
    let final_status = a.status.clone();
    let end = Instant::now() + Duration::from_secs(10);
    let (tickets, expected) = super::native_close::enqueue(&sender, end);
    until(|| sender.queue.capacity() == Config::default().queued_messages).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(budget.available().1 < MEMORY);
    let started = Instant::now();
    let mut closing = a.begin_owner_shutdown_until(end);
    assert_eq!(
        closing
            .wait_logical_until(started + Duration::from_secs(2))
            .await,
        Some(LogicalExit::OwnerExited)
    );
    assert!((Duration::from_millis(800)..Duration::from_secs(2)).contains(&started.elapsed()));
    assert_eq!(*final_status.borrow(), None);
    assert_eq!(retired.load(Ordering::SeqCst), 0);
    assert!(budget.available().1 < MEMORY);
    assert_eq!(
        closing
            .wait_until(Instant::now() + Duration::from_millis(10))
            .await,
        None
    );
    let mut wait = Box::pin(closing.wait_until(end));
    poll_fn(|cx| {
        assert!(wait.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    drop(wait);
    let (reason, count) = tokio::join!(
        closing.join(),
        super::native_close::read_prefix(b, &expected, end)
    );
    assert_eq!(reason, Error::Requested);
    assert_eq!(count, 16);
    super::native_close::receipts(tickets, count).await;
    assert_eq!(retired.load(Ordering::SeqCst), 1);
    assert_eq!(*final_status.borrow(), Some(Error::Requested));
    assert_eq!(budget.available(), (MEMORY, MEMORY));
    owner.finish().await;
    assert!(owner.handle().status().joined);
}

#[tokio::test]
async fn zero_linger_discards_driver_output_at_normal_and_forced_logical_close() {
    for forced in [false, true] {
        let owner = cleanup::Owner::new(1, 1).unwrap();
        let (mut a, b) = pair(&owner, 0).await;
        if !forced {
            a.set_watermarks(Watermarks {
                high: 2 << 20,
                low: 1 << 20,
            });
        }
        let budget = Budget::new(MEMORY, MEMORY).unwrap();
        let retired = Arc::new(AtomicUsize::new(0));
        let a = Session::spawn_retained(
            a,
            budget.clone(),
            Config::default(),
            Some(Box::new(Retained(retired.clone()))),
        )
        .unwrap();
        let sender = a.sender();
        let final_status = a.status.clone();
        let end = Instant::now() + Duration::from_secs(15);
        let (tickets, _) = super::native_close::enqueue(&sender, end);
        if !forced {
            until(|| sender.queue.capacity() == Config::default().queued_messages).await;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(budget.available().1 < MEMORY);
        let started = Instant::now();
        let reason = if forced {
            // The session reaches its busy-send/terminate deadlines without
            // entering a normal port-wait callback. Zero still discards output.
            let mut logical = sender.shared.logical.subscribe();
            timeout_at(end, async {
                while logical.borrow_and_update().is_none() {
                    logical.changed().await.unwrap();
                }
            })
            .await
            .unwrap();
            assert_eq!(
                *logical.borrow(),
                Some(LogicalExit::Failed(Error::CallTimeout))
            );
            assert!(started.elapsed() >= Duration::from_millis(9800));
            a.shutdown_until(end).await
        } else {
            let mut closing = a.begin_owner_shutdown_until(end);
            assert_eq!(
                closing
                    .wait_logical_until(started + Duration::from_millis(500))
                    .await,
                Some(LogicalExit::OwnerExited)
            );
            closing.join().await
        };
        assert_eq!(
            reason,
            if forced {
                Error::CallTimeout
            } else {
                Error::Requested
            }
        );
        assert_eq!(*final_status.borrow(), Some(reason));
        let mut rejected = 0;
        for ticket in tickets {
            match ticket.wait().await {
                Ok(()) => (),
                Err(Error::Closed | Error::CallTimeout) => rejected += 1,
                other => panic!("zero linger receipt: {other:?}"),
            }
        }
        assert!(rejected > 0);
        assert_eq!(retired.load(Ordering::SeqCst), 1);
        assert_eq!(budget.available(), (MEMORY, MEMORY));
        drop(b);
        owner.finish().await;
        assert!(owner.handle().status().joined);
    }
}
