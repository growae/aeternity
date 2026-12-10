use super::*;
use crate::noise::watermarks::Watermarks;
use std::sync::atomic::AtomicUsize;

struct Retained(Arc<AtomicUsize>);
impl Drop for Retained {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}
fn queued(connection: &mut Connection) {
    connection.set_watermarks(Watermarks {
        high: 2 * 1024 * 1024,
        low: 1024 * 1024,
    });
}

#[tokio::test]
async fn buffered_output_precedes_encoding_failure_and_retains_its_resources() {
    let (mut a, b) = pair(true).await;
    queued(&mut a);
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
    let status = a.status.clone();
    let (mut peer, mut crypto, _) = b.into_parts().unwrap();
    let payload = vec![42; MAX_PLAINTEXT - 35];
    let bytes = message(&[8; 32], &payload)
        .encode(Limits::default())
        .unwrap();
    let mut tickets: Vec<_> = (0..16)
        .map(|_| {
            sender
                .try_send(&message(&[8; 32], &payload), deadline())
                .unwrap()
        })
        .collect();
    sender
        .post_encoding_failure(codec::Error::Malformed, deadline())
        .unwrap();
    let later = sender
        .try_send(&message(&[8; 32], b"after failure"), deadline())
        .unwrap();
    until(|| !sender.is_running()).await;
    assert_eq!(later.wait().await, Err(Error::Closed));
    assert_eq!(*status.borrow(), None);
    assert!(matches!(
        tickets.last_mut().unwrap().0.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    assert_eq!(retired.load(Ordering::SeqCst), 0);
    assert!(budget.available().1 < MEMORY);
    let (reason, ()) = tokio::join!(a.shutdown(), async {
        for _ in 0..16 {
            assert_eq!(read_packet(&mut peer, &mut crypto).await, bytes);
        }
        assert_eq!(
            timeout_at(deadline(), peer.read_u8())
                .await
                .unwrap()
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::UnexpectedEof
        );
    });
    assert_eq!(reason, Error::Codec(codec::Error::Malformed));
    for ticket in tickets {
        ticket.wait().await.unwrap();
    }
    assert_eq!(retired.load(Ordering::SeqCst), 1);
    assert_eq!(budget.available(), (MEMORY, MEMORY));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nonfront_buffered_ticket_cancellation_and_deadline_retire_the_queue() {
    for cancel in [true, false] {
        let (mut a, _peer) = pair(true).await;
        queued(&mut a);
        let budget = Budget::new(MEMORY, MEMORY).unwrap();
        let mut a = Session::spawn(a, budget.clone(), Config::default()).unwrap();
        let status = a.status.clone();
        let sender = a.sender();
        let payload = vec![42; MAX_PLAINTEXT - 35];
        let mut tickets: Vec<_> = (0..15)
            .map(|_| {
                sender
                    .try_send(&message(&[8; 32], &payload), deadline())
                    .unwrap()
            })
            .collect();
        let end = if cancel {
            deadline()
        } else {
            Instant::now() + Duration::from_millis(250)
        };
        let mut last = sender.try_send(&message(&[8; 32], &payload), end).unwrap();
        until(|| sender.queue.capacity() == Config::default().queued_messages).await;
        assert!(matches!(
            last.0.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        let started = Instant::now();
        if cancel {
            drop(last);
        } else {
            tickets.push(last);
        }
        assert!(timeout_at(deadline(), a.receive()).await.unwrap().is_none());
        let expected = if cancel {
            Error::Cancelled
        } else {
            Error::Timeout
        };
        // Receive closure can wake this runtime worker while the driver's
        // fields are still retiring on the other one. Join before observing
        // terminal status and complete resource retirement.
        assert_eq!(a.shutdown().await, expected);
        assert!(started.elapsed() < Duration::from_secs(1));
        assert_eq!(*status.borrow(), Some(expected));
        let mut unsent = 0;
        for ticket in tickets {
            match ticket.wait().await {
                Ok(()) => {}
                Err(Error::Closed) => unsent += 1,
                other => panic!("unexpected write receipt: {other:?}"),
            }
        }
        assert!(unsent > 0);
        assert_eq!(budget.available(), (MEMORY, MEMORY));
    }
}

#[tokio::test]
async fn completed_output_deadlines_do_not_expire_remaining_frames() {
    let (mut a, b) = pair(true).await;
    queued(&mut a);
    let budget = Budget::new(MEMORY, MEMORY).unwrap();
    let a = Session::spawn(a, budget.clone(), Config::default()).unwrap();
    let sender = a.sender();
    let status = a.status.clone();
    let (mut peer, mut crypto, _) = b.into_parts().unwrap();
    let payload = vec![42; MAX_PLAINTEXT - 35];
    let bytes = message(&[9; 32], &payload)
        .encode(Limits::default())
        .unwrap();
    let first_deadline = Instant::now() + Duration::from_millis(200);
    let first = sender
        .try_send(&message(&[9; 32], &payload), first_deadline)
        .unwrap();
    let rest: Vec<_> = (0..15)
        .map(|_| {
            sender
                .try_send(&message(&[9; 32], &payload), deadline())
                .unwrap()
        })
        .collect();
    assert_eq!(read_packet(&mut peer, &mut crypto).await, bytes);
    first.wait().await.unwrap();
    tokio::time::sleep_until(first_deadline + Duration::from_millis(50)).await;
    assert_eq!(*status.borrow(), None);
    assert!(sender.is_running());
    assert!(budget.available().1 < MEMORY);
    let (reason, ()) = tokio::join!(a.shutdown(), async {
        for _ in 0..15 {
            assert_eq!(read_packet(&mut peer, &mut crypto).await, bytes);
        }
    });
    assert_eq!(reason, Error::Requested);
    for ticket in rest {
        ticket.wait().await.unwrap();
    }
    assert_eq!(budget.available(), (MEMORY, MEMORY));
}
