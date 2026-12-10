use super::*;
use std::sync::atomic::AtomicUsize;

struct Retained(Arc<AtomicUsize>);
impl Drop for Retained {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}
fn spawn(connection: Connection, budget: Budget, retired: &Arc<AtomicUsize>) -> Session {
    Session::spawn_retained(
        connection,
        budget,
        Config::default(),
        Some(Box::new(Retained(retired.clone()))),
    )
    .unwrap()
}

#[tokio::test]
async fn expired_and_cancelled_waits_keep_output_task_and_lease_owned_until_join() {
    let (a, b) = pair(true).await;
    let budget = Budget::new(MEMORY, MEMORY).unwrap();
    let retired = Arc::new(AtomicUsize::new(0));
    let a = spawn(a, budget.clone(), &retired);
    let sender = a.sender();
    let status = a.status.clone();
    let (mut socket, mut crypto, _) = b.into_parts().unwrap();
    let id = [6; 32];
    let payload = vec![42; MAX_PLAINTEXT - 35];
    let expected = message(&id, &payload).encode(Limits::default()).unwrap();
    let tickets: Vec<_> = (0..32)
        .map(|_| {
            sender
                .try_send(&message(&id, &payload), deadline())
                .unwrap()
        })
        .collect();
    let mut closing = a.begin_shutdown_until(deadline());
    assert!(!sender.is_running());
    assert!(matches!(
        sender.try_send(&message(&id, b"later"), deadline()),
        Err(Error::Closed)
    ));
    assert_eq!(
        closing
            .wait_until(Instant::now() + Duration::from_millis(20))
            .await,
        None
    );
    assert_eq!(*status.borrow(), None);
    assert_eq!(retired.load(Ordering::SeqCst), 0);
    assert!(budget.available().1 < MEMORY);
    let mut wait = Box::pin(closing.wait_until(deadline()));
    poll_fn(|cx| {
        assert!(wait.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    drop(wait);
    assert_eq!(*status.borrow(), None);
    assert_eq!(retired.load(Ordering::SeqCst), 0);
    let (reason, ()) = tokio::join!(closing.join(), async {
        for _ in 0..32 {
            assert_eq!(read_packet(&mut socket, &mut crypto).await, expected);
        }
        assert_eq!(
            timeout_at(deadline(), socket.read_u8())
                .await
                .unwrap()
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::UnexpectedEof
        );
    });
    assert_eq!(reason, Error::Requested);
    for ticket in tickets {
        ticket.wait().await.unwrap();
    }
    assert_eq!(*status.borrow(), Some(Error::Requested));
    assert_eq!(retired.load(Ordering::SeqCst), 1);
    assert_eq!(budget.available(), (MEMORY, MEMORY));
}

#[tokio::test]
async fn completed_closing_owner_releases_buffered_input_and_reuses_join_result() {
    let (a, mut b) = pair(false).await;
    let budget = Budget::new(MEMORY, MEMORY).unwrap();
    let retired = Arc::new(AtomicUsize::new(0));
    let a = spawn(a, budget.clone(), &retired);
    let status = a.status.clone();
    b.send(&message(&[6; 32], b"unread event"), deadline())
        .await
        .unwrap();
    until(|| a.events.len() == 1).await;
    assert!(budget.available().0 < MEMORY);
    let mut closing = a.begin_shutdown();
    assert_eq!(closing.wait_until(deadline()).await, Some(Error::Requested));
    assert_eq!(budget.available(), (MEMORY, MEMORY));
    assert_eq!(retired.load(Ordering::SeqCst), 1);
    assert_eq!(*status.borrow(), Some(Error::Requested));
    // An already-completed task is never polled again, even with an expired wait.
    assert_eq!(
        closing.wait_until(Instant::now()).await,
        Some(Error::Requested)
    );
    assert_eq!(closing.join().await, Error::Requested);
    assert!(b.receive(deadline()).await.is_err());
    assert_eq!(retired.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn closing_wait_deadline_does_not_replace_transport_deadline_or_terminal_cause() {
    let (a, _b) = pair(true).await;
    let budget = Budget::new(MEMORY, MEMORY).unwrap();
    let retired = Arc::new(AtomicUsize::new(0));
    let a = spawn(a, budget.clone(), &retired);
    let sender = a.sender();
    let status = a.status.clone();
    let reservation = sender.queue.clone().try_reserve_owned().unwrap();
    let drain = Instant::now() + Duration::from_millis(100);
    let mut closing = a.begin_shutdown_until(drain);
    assert_eq!(closing.wait_until(Instant::now()).await, None);
    assert_eq!(closing.wait_until(deadline()).await, Some(Error::Timeout));
    assert!(Instant::now() >= drain);
    assert_eq!(*status.borrow(), Some(Error::Timeout));
    assert_eq!(retired.load(Ordering::SeqCst), 1);
    drop(reservation);
    assert_eq!(closing.join().await, Error::Timeout);
    assert_eq!(budget.available(), (MEMORY, MEMORY));

    let (a, mut b) = pair(false).await;
    let mut a = spawn(a, budget.clone(), &retired);
    b.close();
    assert!(timeout_at(deadline(), a.receive()).await.unwrap().is_none());
    let mut closing = a.begin_shutdown_until(deadline());
    assert_eq!(
        closing.wait_until(deadline()).await,
        Some(Error::PeerClosed)
    );
    assert_eq!(closing.join().await, Error::PeerClosed);
    assert_eq!(retired.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn abort_and_drop_retire_closing_owner_without_success_for_unsent_tickets() {
    for drop_owner in [false, true] {
        let (a, _b) = pair(true).await;
        let budget = Budget::new(MEMORY, MEMORY).unwrap();
        let retired = Arc::new(AtomicUsize::new(0));
        let a = spawn(a, budget.clone(), &retired);
        let sender = a.sender();
        let status = a.status.clone();
        let payload = vec![42; MAX_PLAINTEXT - 35];
        let tickets: Vec<_> = (0..32)
            .map(|_| {
                sender
                    .try_send(&message(&[6; 32], &payload), deadline())
                    .unwrap()
            })
            .collect();
        let mut closing = a.begin_shutdown_until(deadline());
        assert_eq!(
            closing
                .wait_until(Instant::now() + Duration::from_millis(20))
                .await,
            None
        );
        assert_eq!(retired.load(Ordering::SeqCst), 0);
        if drop_owner {
            drop(closing);
            until(|| status.borrow().is_some()).await;
            assert!(matches!(
                *status.borrow(),
                Some(Error::Requested | Error::Aborted)
            ));
        } else {
            closing.abort();
            assert_eq!(closing.join().await, Error::Requested);
            assert_eq!(*status.borrow(), Some(Error::Requested));
        }
        let mut unsent = 0;
        for ticket in tickets {
            match ticket.wait().await {
                Ok(()) => {}
                Err(Error::Closed) => unsent += 1,
                other => panic!("unexpected receipt: {other:?}"),
            }
        }
        assert!(unsent > 0);
        assert_eq!(retired.load(Ordering::SeqCst), 1);
        assert_eq!(budget.available(), (MEMORY, MEMORY));
        assert!(!sender.is_running());
    }
}
