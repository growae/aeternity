use super::*;

#[tokio::test]
async fn ordinary_queued_close_matches_native_delivery_before_eof() {
    let cases: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/erlang_channel_ordered_close.json"
    ))
    .unwrap();
    for case in cases.as_array().unwrap() {
        let (a, b) = pair(false).await;
        let budget = Budget::new(MEMORY, MEMORY).unwrap();
        let a = Session::spawn(a, budget.clone(), Config::default()).unwrap();
        let sender = a.sender();
        let (mut socket, mut crypto, _) = b.into_parts().unwrap();
        let expected: Vec<Vec<u8>> = case["wire"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| hex::decode(v.as_str().unwrap()).unwrap())
            .collect();
        assert_eq!(case["posted"].as_u64().unwrap() as usize, expected.len());
        assert_eq!(case["delivered_before_eof"], case["posted"]);
        for bytes in &expected {
            sender
                .post(
                    &codec::decode(bytes, Limits::default()).unwrap(),
                    deadline(),
                )
                .unwrap();
        }
        // No yield between admission and shutdown: even a full queue must drain.
        let (reason, ()) = tokio::join!(a.shutdown(), async {
            for bytes in &expected {
                assert_eq!(&read_packet(&mut socket, &mut crypto).await, bytes);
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
        assert!(!sender.is_running());
        assert_eq!(budget.available(), (MEMORY, MEMORY));
    }
}

#[tokio::test]
async fn ordinary_slow_reader_receives_admitted_output_during_joined_shutdown() {
    let (a, b) = pair(true).await;
    let budget = Budget::new(MEMORY, MEMORY).unwrap();
    let a = Session::spawn(a, budget.clone(), Config::default()).unwrap();
    let sender = a.sender();
    let status = a.status.clone();
    let (mut socket, mut crypto, _) = b.into_parts().unwrap();
    let id = [4; 32];
    let payload = vec![42; MAX_PLAINTEXT - 35];
    let expected = message(&id, &payload).encode(Limits::default()).unwrap();
    let tickets: Vec<_> = (0..32)
        .map(|_| {
            sender
                .try_send(&message(&id, &payload), deadline())
                .unwrap()
        })
        .collect();
    let mut shutdown = Box::pin(a.shutdown_until(deadline()));
    poll_fn(|cx| {
        assert!(shutdown.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    assert!(!sender.is_running());
    assert!(matches!(
        sender.try_send(&message(&id, b"later"), deadline()),
        Err(Error::Closed)
    ));
    let (reason, ()) = tokio::join!(shutdown, async {
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(*status.borrow(), None);
        assert!(budget.available().1 < MEMORY);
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
    assert_eq!(budget.available(), (MEMORY, MEMORY));
}

#[tokio::test]
async fn shutdown_deadline_releases_queued_output_and_owned_session() {
    let (a, mut b) = pair(false).await;
    let budget = Budget::new(MEMORY, MEMORY).unwrap();
    let a = Session::spawn(a, budget.clone(), Config::default()).unwrap();
    let sender = a.sender();
    let status = a.status.clone();
    let ticket = sender
        .try_send(&message(&[5; 32], b"queued"), deadline())
        .unwrap();
    // Deterministic expiry before the driver's first poll, independent of TCP buffers.
    assert_eq!(a.shutdown_until(Instant::now()).await, Error::Timeout);
    assert_eq!(ticket.wait().await, Err(Error::Closed));
    assert_eq!(*status.borrow(), Some(Error::Timeout));
    assert_eq!(budget.available(), (MEMORY, MEMORY));
    assert!(!sender.is_running());
    assert!(b.receive(deadline()).await.is_err());
}

#[tokio::test]
async fn explicit_close_still_cancels_without_draining_admitted_output() {
    let (a, mut b) = pair(false).await;
    let budget = Budget::new(MEMORY, MEMORY).unwrap();
    let a = Session::spawn(a, budget.clone(), Config::default()).unwrap();
    let sender = a.sender();
    let ticket = sender
        .try_send(&message(&[5; 32], b"queued"), deadline())
        .unwrap();
    a.close();
    assert_eq!(a.shutdown().await, Error::Requested);
    assert_eq!(ticket.wait().await, Err(Error::Closed));
    assert_eq!(budget.available(), (MEMORY, MEMORY));
    assert!(!sender.is_running());
    assert!(b.receive(deadline()).await.is_err());
}

#[tokio::test]
async fn shutdown_waits_for_inflight_admission_reservation_to_retire() {
    let (a, _b) = pair(false).await;
    let budget = Budget::new(MEMORY, MEMORY).unwrap();
    let a = Session::spawn(a, budget.clone(), Config::default()).unwrap();
    let sender = a.sender();
    let status = a.status.clone();
    let reservation = sender.queue.clone().try_reserve_owned().unwrap();
    let mut shutdown = Box::pin(a.shutdown_until(deadline()));
    poll_fn(|cx| {
        assert!(shutdown.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    until(|| sender.queue.is_closed()).await;
    assert_eq!(*status.borrow(), None);
    assert!(!sender.is_running());
    drop(reservation);
    assert_eq!(
        timeout_at(deadline(), shutdown).await.unwrap(),
        Error::Requested
    );
    assert_eq!(*status.borrow(), Some(Error::Requested));
    assert_eq!(budget.available(), (MEMORY, MEMORY));
}

#[tokio::test]
async fn shutdown_deadline_retires_output_while_reader_is_still_waiting() {
    let (a, _b) = pair(true).await;
    let budget = Budget::new(MEMORY, MEMORY).unwrap();
    let a = Session::spawn(a, budget.clone(), Config::default()).unwrap();
    let sender = a.sender();
    let status = a.status.clone();
    let payload = vec![42; MAX_PLAINTEXT - 35];
    for _ in 0..32 {
        sender
            .post(&message(&[5; 32], &payload), deadline())
            .unwrap();
    }
    let end = Instant::now() + Duration::from_millis(100);
    let mut shutdown = Box::pin(a.shutdown_until(end));
    poll_fn(|cx| {
        assert!(shutdown.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    assert_eq!(
        timeout_at(deadline(), shutdown).await.unwrap(),
        Error::Timeout
    );
    assert!(Instant::now() >= end);
    assert_eq!(*status.borrow(), Some(Error::Timeout));
    assert!(!sender.is_running());
    assert_eq!(budget.available(), (MEMORY, MEMORY));
}
