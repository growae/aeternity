use super::*;

async fn small_duplex_pair() -> (Connection, Connection) {
    let listen = TcpSocket::new_v4().unwrap();
    let connect = TcpSocket::new_v4().unwrap();
    for socket in [&listen, &connect] {
        socket.set_recv_buffer_size(4096).unwrap();
        socket.set_send_buffer_size(4096).unwrap();
        socket.set_nodelay(true).unwrap();
    }
    listen.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let listen = listen.listen(1).unwrap();
    let (a, b) = tokio::join!(
        connect.connect(listen.local_addr().unwrap()),
        listen.accept()
    );
    let (a, b) = tokio::join!(
        Connection::handshake(
            a.unwrap(),
            Role::Initiator,
            b"",
            Limits::default(),
            deadline()
        ),
        Connection::handshake(
            b.unwrap().0,
            Role::Responder,
            b"",
            Limits::default(),
            deadline()
        )
    );
    (a.unwrap(), b.unwrap())
}

#[tokio::test]
async fn ordinary_simultaneous_shutdown_completes_with_both_directions_queued() {
    for count in [0, 8, 32] {
        let (a, b) = small_duplex_pair().await;
        let budget = Budget::new(MEMORY, MEMORY).unwrap();
        let a = Session::spawn(a, budget.clone(), Config::default()).unwrap();
        let b = Session::spawn(b, budget.clone(), Config::default()).unwrap();
        let aa = a.sender();
        let bb = b.sender();
        let ast = a.status.clone();
        let bst = b.status.clone();
        let end = Instant::now() + Duration::from_secs(2);
        let mut info = vec![42; 65000];
        for n in 1u32..=count {
            info[..4].copy_from_slice(&n.to_be_bytes());
            let msg = Message::Inband {
                channel_id: &[9; 32],
                from: &[1; 32],
                to: &[2; 32],
                info: &info,
            };
            aa.post(&msg, deadline()).unwrap();
            bb.post(&msg, deadline()).unwrap();
        }
        // Both owners request shutdown before either worker is first polled.
        // Native close completes for these ordinary duplex message counts.
        let (ar, br) = timeout_at(deadline(), async {
            tokio::join!(a.shutdown_until(end), b.shutdown_until(end))
        })
        .await
        .unwrap();
        assert_eq!(
            (ar, br),
            (Error::Requested, Error::Requested),
            "count={count}"
        );
        assert_eq!(*ast.borrow(), Some(Error::Requested));
        assert_eq!(*bst.borrow(), Some(Error::Requested));
        assert!(!aa.is_running() && !bb.is_running());
        assert_eq!(budget.available(), (MEMORY, MEMORY));
    }
}

#[tokio::test]
async fn closing_session_drains_input_without_event_credits_and_preserves_outgoing_frames() {
    let (a, b) = small_duplex_pair().await;
    // Closing input uses bounded scratch space, without allocating or delivering
    // frames into an event queue whose owner is no longer reading.
    let budget = Budget::new(1, MEMORY).unwrap();
    let a = Session::spawn(a, budget.clone(), Config::default()).unwrap();
    let sender = a.sender();
    let status = a.status.clone();
    let (mut socket, mut crypto, _) = b.into_parts().unwrap();
    let mut info = vec![42; 65000];
    let mut expected = Vec::new();
    let mut tickets = Vec::new();
    let mut incoming = Vec::new();
    for n in 1u32..=8 {
        info[..4].copy_from_slice(&n.to_be_bytes());
        let msg = Message::Inband {
            channel_id: &[9; 32],
            from: &[1; 32],
            to: &[2; 32],
            info: &info,
        };
        expected.push(msg.encode(Limits::default()).unwrap());
        tickets.push(sender.try_send(&msg, deadline()).unwrap());
        incoming.push(packet(&mut crypto, &msg));
    }
    let mut shutdown = Box::pin(a.shutdown_until(deadline()));
    poll_fn(|cx| {
        assert!(shutdown.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    let (reason, ()) = tokio::join!(shutdown, async {
        // The peer first finishes its own output, then closes only its write
        // direction and receives every frame. Both sides must keep progressing.
        for bytes in incoming {
            timeout_at(deadline(), socket.write_all(&bytes))
                .await
                .unwrap()
                .unwrap();
        }
        socket.shutdown().await.unwrap();
        for bytes in expected {
            assert_eq!(read_packet(&mut socket, &mut crypto).await, bytes);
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
    assert_eq!(budget.available(), (1, MEMORY));
    assert!(!sender.is_running());
}

#[tokio::test]
async fn peer_close_during_requested_shutdown_does_not_acknowledge_unsent_tickets() {
    let (a, mut b) = small_duplex_pair().await;
    let budget = Budget::new(MEMORY, MEMORY).unwrap();
    let a = Session::spawn(a, budget.clone(), Config::default()).unwrap();
    let sender = a.sender();
    let status = a.status.clone();
    let payload = vec![42; MAX_PLAINTEXT - 35];
    let tickets: Vec<_> = (0..16)
        .map(|_| {
            sender
                .try_send(&message(&[5; 32], &payload), deadline())
                .unwrap()
        })
        .collect();
    b.close();
    assert_eq!(
        timeout_at(deadline(), a.shutdown_until(deadline()))
            .await
            .unwrap(),
        Error::Requested
    );
    let mut unsent = 0;
    for ticket in tickets {
        match ticket.wait().await {
            Ok(()) => {}
            Err(Error::Closed) => unsent += 1,
            other => panic!("unexpected ticket result: {other:?}"),
        }
    }
    assert!(unsent > 0);
    assert_eq!(*status.borrow(), Some(Error::Requested));
    assert_eq!(budget.available(), (MEMORY, MEMORY));
    assert!(!sender.is_running());

    // A peer disconnect observed before shutdown retains its real terminal cause.
    let (a, mut b) = small_duplex_pair().await;
    let mut a = Session::spawn(a, budget.clone(), Config::default()).unwrap();
    b.close();
    assert!(timeout_at(deadline(), a.receive()).await.unwrap().is_none());
    assert_eq!(a.status(), Some(Error::PeerClosed));
    assert_eq!(a.shutdown().await, Error::PeerClosed);
    assert_eq!(budget.available(), (MEMORY, MEMORY));
}
