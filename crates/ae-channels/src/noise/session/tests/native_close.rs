use super::*;
use crate::noise::watermarks::Watermarks;
use std::sync::atomic::AtomicUsize;

struct Retained(Arc<AtomicUsize>);
impl Drop for Retained {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

pub(super) fn enqueue(sender: &Sender, end: Instant) -> (Vec<Ticket>, Vec<Vec<u8>>) {
    let mut tickets = Vec::new();
    let mut expected = Vec::new();
    for index in 0..16 {
        let mut data = vec![42; MAX_PLAINTEXT - 35];
        data[0] = index;
        let message = message(&[9; 32], &data);
        expected.push(message.encode(Limits::default()).unwrap());
        tickets.push(sender.try_send(&message, end).unwrap());
    }
    (tickets, expected)
}

pub(super) async fn read_prefix(peer: Connection, expected: &[Vec<u8>], end: Instant) -> usize {
    let (mut socket, mut crypto, _) = peer.into_parts().unwrap();
    timeout_at(end, async {
        let mut count = 0;
        loop {
            let first = match socket.read_u8().await {
                Ok(byte) => byte,
                Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => break,
                other => panic!("read prefix: {other:?}"),
            };
            let second = socket.read_u8().await.unwrap();
            let mut bytes = vec![0; u16::from_be_bytes([first, second]) as usize];
            socket.read_exact(&mut bytes).await.unwrap();
            assert!(count < expected.len());
            assert_eq!(crypto.open(&bytes).unwrap().as_slice(), &expected[count]);
            count += 1;
        }
        count
    })
    .await
    .unwrap()
}

pub(super) async fn receipts(tickets: Vec<Ticket>, written: usize) {
    for (index, ticket) in tickets.into_iter().enumerate() {
        assert_eq!(
            ticket.wait().await,
            if index < written {
                Ok(())
            } else {
                Err(Error::Closed)
            }
        );
    }
}

#[tokio::test]
async fn native_close_notifications_keep_output_owned_through_delayed_readback() {
    for (raised, owner) in [(false, false), (true, false), (true, true)] {
        let (mut a, b) = pair(true).await;
        if raised {
            a.set_watermarks(Watermarks {
                high: 2 * 1024 * 1024,
                low: 1024 * 1024,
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
        let end = Instant::now() + Duration::from_secs(25);
        let (tickets, expected) = enqueue(&sender, end);
        if owner {
            until(|| sender.queue.capacity() == Config::default().queued_messages).await;
            // Flush initial writes, but do not assume the kernel has stopped
            // accepting bytes merely because the application is not reading.
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let started = Instant::now();
        let mut closing = if owner {
            a.begin_owner_shutdown_until(end)
        } else {
            a.begin_shutdown_until(end)
        };
        assert_eq!(
            closing
                .wait_logical_until(started + Duration::from_millis(20))
                .await,
            None
        );
        let mut waiting = Box::pin(closing.wait_logical_until(end));
        poll_fn(|cx| {
            assert!(waiting.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        drop(waiting);
        let logical = if owner {
            LogicalExit::OwnerExited
        } else {
            LogicalExit::Requested
        };
        assert_eq!(
            closing
                .wait_logical_until(started + Duration::from_secs(if owner { 11 } else { 6 }))
                .await,
            Some(logical)
        );
        assert!(started.elapsed() >= Duration::from_millis(4800));
        if owner {
            let elapsed = started.elapsed();
            // Unchanged pending output closes at the five-second port poll;
            // partial progress can leave the second close call until ten.
            assert!(
                elapsed < Duration::from_millis(5500)
                    || (elapsed >= Duration::from_millis(9800)
                        && elapsed < Duration::from_secs(11))
            );
        }
        assert_eq!(*final_status.borrow(), None);
        assert_eq!(retired.load(Ordering::SeqCst), 0);
        assert!(budget.available().1 < MEMORY);
        assert_eq!(closing.wait_until(Instant::now()).await, None);
        assert_eq!(
            closing.wait_logical_until(Instant::now()).await,
            Some(logical)
        );
        let (reason, count) = tokio::join!(closing.join(), async {
            tokio::time::sleep_until(
                started + Duration::from_millis(if owner { 11500 } else { 6500 }),
            )
            .await;
            read_prefix(b, &expected, end).await
        });
        assert_eq!(reason, Error::Requested);
        assert!(count > 0);
        if raised {
            assert_eq!(count, 16);
        } else {
            assert!(count < 16);
        }
        receipts(tickets, count).await;
        assert_eq!(*final_status.borrow(), Some(Error::Requested));
        assert_eq!(retired.load(Ordering::SeqCst), 1);
        assert_eq!(budget.available(), (MEMORY, MEMORY));
    }
}

#[tokio::test]
async fn busy_send_timeout_waits_for_termination_close_before_logical_exit() {
    for delay in [6500, 11500] {
        let (a, b) = pair(true).await;
        let budget = Budget::new(MEMORY, MEMORY).unwrap();
        let retired = Arc::new(AtomicUsize::new(0));
        let mut a = Session::spawn_retained(
            a,
            budget.clone(),
            Config::default(),
            Some(Box::new(Retained(retired.clone()))),
        )
        .unwrap();
        let sender = a.sender();
        let final_status = a.status.clone();
        let started = Instant::now();
        let end = started + Duration::from_secs(25);
        let (tickets, expected) = enqueue(&sender, end);
        tokio::time::sleep_until(started + Duration::from_millis(5500)).await;
        assert!(!sender.is_running());
        assert_eq!(a.logical_status(), None);
        assert_eq!(*final_status.borrow(), None);
        assert_eq!(retired.load(Ordering::SeqCst), 0);
        let (reason, count) = tokio::join!(
            async {
                assert!(timeout_at(end, a.receive()).await.unwrap().is_none());
                assert_eq!(
                    a.logical_status(),
                    Some(LogicalExit::Failed(Error::CallTimeout))
                );
                let elapsed = started.elapsed();
                if delay == 11500 {
                    assert!(
                        elapsed >= Duration::from_millis(9800) && elapsed < Duration::from_secs(11)
                    );
                    assert_eq!(*final_status.borrow(), None);
                    assert_eq!(retired.load(Ordering::SeqCst), 0);
                    assert!(budget.available().1 < MEMORY);
                } else {
                    assert!(
                        elapsed >= Duration::from_millis(6300) && elapsed < Duration::from_secs(8)
                    );
                }
                a.shutdown_until(end).await
            },
            async {
                tokio::time::sleep_until(started + Duration::from_millis(delay)).await;
                read_prefix(b, &expected, end).await
            }
        );
        assert_eq!(reason, Error::CallTimeout);
        assert!(count > 0 && count < 16);
        receipts(tickets, count).await;
        assert_eq!(*final_status.borrow(), Some(Error::CallTimeout));
        assert_eq!(retired.load(Ordering::SeqCst), 1);
        assert_eq!(budget.available(), (MEMORY, MEMORY));
    }
}
