use super::{Error, Sending, Stage, client, codec, finish_write};
use crate::channels::message::cast_reestablish;
use ae_channels::noise::{
    Role,
    connection::Connection,
    session::{self, Budget, Config, Session},
};
use tokio::{
    net::{TcpListener, TcpStream},
    time::{Duration, Instant, timeout_at},
};
const LIMIT: usize = 1 << 20;

async fn pair(deadline: Instant) -> (Session, Session, Budget) {
    pair_with_slots(deadline, 2).await
}

async fn pair_with_slots(deadline: Instant, queued_messages: usize) -> (Session, Session, Budget) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (a, b) = tokio::join!(
        TcpStream::connect(listener.local_addr().unwrap()),
        listener.accept()
    );
    let (a, b) = tokio::join!(
        Connection::handshake(
            a.unwrap(),
            Role::Initiator,
            b"",
            Default::default(),
            deadline
        ),
        Connection::handshake(
            b.unwrap().0,
            Role::Responder,
            b"",
            Default::default(),
            deadline
        ),
    );
    let budget = Budget::new(LIMIT, LIMIT).unwrap();
    let a = Session::spawn(
        a.unwrap(),
        budget.clone(),
        Config {
            queued_messages,
            incoming_messages: 2,
            ..Default::default()
        },
    )
    .unwrap();
    let b = Session::spawn(b.unwrap(), budget.clone(), Default::default()).unwrap();
    (a, b, budget)
}

fn frame(info: &[u8]) -> codec::Message<'_> {
    codec::Message::Inband {
        channel_id: &[9; 32],
        from: &[2; 32],
        to: &[1; 32],
        info,
    }
}

fn queued(n: u8) -> std::collections::VecDeque<crate::channels::message::Outgoing> {
    (0..n)
        .map(|i| crate::channels::message::Outgoing {
            from: std::sync::Arc::from([2; 32]),
            to: std::sync::Arc::from([1; 32]),
            info: std::sync::Arc::from([i]),
        })
        .collect()
}

#[tokio::test]
async fn restored_connector_queued_casts_precede_restart_on_a_one_slot_sender() {
    let deadline = Instant::now() + Duration::from_secs(5);
    for n in [1, 3, 32] {
        let (a, mut b, budget) = pair_with_slots(deadline, 1).await;
        let sender = a.sender();
        let mut queue = queued(n);
        let (mut reports, _rx) = client::Session::new(Default::default(), None).unwrap();
        reports.change_log_keep(64).unwrap();
        let channel = [9; 32];
        for message in &queue {
            message
                .send(&mut reports, Some(&channel), None, deadline)
                .unwrap();
        }
        let mut pending: Option<Sending> = None;
        super::drain_deferred(&mut queue, &mut pending, &sender, &channel, deadline)
            .await
            .unwrap();
        assert!(queue.is_empty() && pending.is_none());
        let request = codec::Message::ChannelReestablish(codec::Reestablish {
            chain_hash: &[8; 32],
            channel_id: &channel,
            tx: &[7, 6],
        });
        let ticket = cast_reestablish(&mut reports, &sender, &request, deadline)
            .unwrap()
            .unwrap();
        pending = Some(Box::pin(ticket.wait()));
        let mut stage = Stage::Send;
        finish_write(&mut stage, &mut pending, deadline)
            .await
            .unwrap();
        assert!(pending.is_none());
        for i in 0..n {
            let received = timeout_at(deadline, b.receive()).await.unwrap().unwrap();
            assert_eq!(received.message().unwrap(), frame(&[i]));
        }
        {
            let received = timeout_at(deadline, b.receive()).await.unwrap().unwrap();
            assert_eq!(received.message().unwrap(), request);
        }
        let rows = reports.history(64, None, None);
        assert_eq!(rows.len(), usize::from(n) + 1);
        for (i, row) in rows.iter().rev().enumerate() {
            assert_eq!(row.entry.operation, "snd");
            let client::HistoryValue::Peer(peer) = row.entry.value.as_ref() else {
                panic!("peer row")
            };
            if i == usize::from(n) {
                assert_eq!(peer.message().unwrap(), request);
            } else {
                assert_eq!(peer.message().unwrap(), frame(&[i as u8]));
            }
        }
        a.shutdown().await;
        b.shutdown().await;
        assert_eq!(budget.available(), (LIMIT, LIMIT));
    }
}

#[tokio::test]
async fn restored_connector_queued_deadline_and_interrupt_keep_the_exact_unsent_tail() {
    let deadline = Instant::now() + Duration::from_secs(5);
    let (a, mut b, budget) = pair_with_slots(deadline, 1).await;
    let sender = a.sender();
    let channel = [9; 32];
    let mut queue = queued(3);
    let mut pending: Option<Sending> = None;
    assert!(matches!(
        super::drain_deferred(&mut queue, &mut pending, &sender, &channel, Instant::now()).await,
        Err(Error::Timeout)
    ));
    assert!(pending.is_none() && queue.len() == 3);

    // Interrupt after admitting the first frame before polling the driver.
    tokio::select! {
        biased;
        result = super::drain_deferred(&mut queue,&mut pending,&sender,&channel,deadline) => panic!("lost receipt {result:?}"),
        _ = std::future::ready(()) => {}
    }
    assert!(pending.is_some() && queue.len() == 3);
    {
        let first = timeout_at(deadline, b.receive()).await.unwrap().unwrap();
        assert_eq!(first.message().unwrap(), frame(&[0]));
    }
    super::drain_deferred(&mut queue, &mut pending, &sender, &channel, deadline)
        .await
        .unwrap();
    assert!(pending.is_none() && queue.is_empty());
    sender
        .try_send(&frame(&[3]), deadline)
        .unwrap()
        .wait()
        .await
        .unwrap();
    for i in 1..=3 {
        let received = timeout_at(deadline, b.receive()).await.unwrap().unwrap();
        assert_eq!(received.message().unwrap(), frame(&[i]));
    }
    a.shutdown().await;
    b.shutdown().await;
    assert_eq!(budget.available(), (LIMIT, LIMIT));
}

#[tokio::test]
async fn restored_connector_queued_expired_before_write_does_not_duplicate_a_cast() {
    let deadline = Instant::now() + Duration::from_secs(5);
    let (a, mut b, budget) = pair_with_slots(deadline, 1).await;
    let sender = a.sender();
    let channel = [9; 32];
    let mut queue = queued(2);
    let mut pending: Option<Sending> = None;
    tokio::time::pause();
    let short = Instant::now() + Duration::from_millis(1);
    tokio::select! {
        biased;
        result = super::drain_deferred(&mut queue,&mut pending,&sender,&channel,short) => panic!("lost receipt {result:?}"),
        _ = std::future::ready(()) => {}
    }
    tokio::time::advance(Duration::from_millis(2)).await;
    tokio::time::resume();
    assert!(matches!(
        super::drain_deferred(&mut queue, &mut pending, &sender, &channel, deadline).await,
        Err(Error::Timeout)
    ));
    assert!(pending.is_none() && queue.len() == 2 && sender.is_running());
    super::drain_deferred(&mut queue, &mut pending, &sender, &channel, deadline)
        .await
        .unwrap();
    sender
        .try_send(&frame(&[2]), deadline)
        .unwrap()
        .wait()
        .await
        .unwrap();
    for i in 0..=2 {
        let received = timeout_at(deadline, b.receive()).await.unwrap().unwrap();
        assert_eq!(received.message().unwrap(), frame(&[i]));
    }
    a.shutdown().await;
    b.shutdown().await;
    assert_eq!(budget.available(), (LIMIT, LIMIT));
}

#[tokio::test]
async fn admitted_restart_losing_its_receipt_preserves_buffered_frames_before_disconnect() {
    let deadline = Instant::now() + Duration::from_secs(5);
    let (mut a, b, budget) = pair(deadline).await;
    let peer = b.sender();
    // Measure the input credit of one frame. Seeing the third reservation
    // below proves both earlier frames have reached the two-slot inbox.
    peer.try_send(&frame(&[0]), deadline)
        .unwrap()
        .wait()
        .await
        .unwrap();
    let first = timeout_at(deadline, a.receive()).await.unwrap().unwrap();
    let cost = LIMIT - budget.available().0;
    assert_ne!(cost, 0);
    drop(first);
    for n in 1..=3 {
        peer.try_send(&frame(&[n]), deadline)
            .unwrap()
            .wait()
            .await
            .unwrap();
    }
    timeout_at(deadline, async {
        while budget.available().0 != LIMIT - 3 * cost {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    let sender = a.sender();
    let (mut reports, _receiver) = client::Session::new(Default::default(), None).unwrap();
    let request = codec::Message::ChannelReestablish(codec::Reestablish {
        chain_hash: &[8; 32],
        channel_id: &[9; 32],
        tx: &[7, 6],
    });
    // Expire a prior fire-and-forget command after both commands are
    // admitted, before this single-thread runtime can poll the driver.
    // The restart ticket loses its sender without a successful write.
    tokio::time::pause();
    sender
        .post(&frame(&[4]), Instant::now() + Duration::from_millis(1))
        .unwrap();
    let ticket = cast_reestablish(&mut reports, &sender, &request, deadline)
        .unwrap()
        .unwrap();
    let mut pending: Option<Sending> = Some(Box::pin(ticket.wait()));
    tokio::time::advance(Duration::from_millis(2)).await;
    tokio::time::resume();
    let mut stage = Stage::Send;
    finish_write(&mut stage, &mut pending, deadline)
        .await
        .unwrap();
    assert!(pending.is_none());
    timeout_at(deadline, async {
        while a.status().is_none() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(a.status(), Some(session::Error::Timeout));
    for n in 1..=2 {
        let received = timeout_at(deadline, a.receive()).await.unwrap().unwrap();
        assert_eq!(received.message().unwrap(), frame(&[n]));
    }
    assert!(timeout_at(deadline, a.receive()).await.unwrap().is_none());
    reports.observe_peer_down(ae_channels::lifecycle::Disconnect::Stop);
    let entries = reports.history(10, None, None);
    let tags: Vec<_> = entries.iter().map(|row| row.entry.tag.as_str()).collect();
    assert_eq!(tags, ["close", "disconnect", "channel_reestablish"]);
    drop(entries);
    a.shutdown().await;
    b.shutdown().await;
    assert_eq!(budget.available(), (LIMIT, LIMIT));
}

#[tokio::test]
async fn restored_responder_disconnect_after_ack_admission_keeps_the_receipt_failure() {
    use super::stopped_by_peer;
    let mut stage = Stage::Ack;
    let mut pending: Option<Sending> =
        Some(Box::pin(std::future::ready(Err(session::Error::Closed))));
    let error = finish_write(
        &mut stage,
        &mut pending,
        Instant::now() + Duration::from_secs(5),
    )
    .await
    .unwrap_err();
    assert!(pending.is_none() && stage == Stage::Failed);
    assert!(matches!(error, Error::Peer(session::Error::Closed)));
    assert!(stopped_by_peer(Role::Responder, stage, &error));
    assert!(!stopped_by_peer(Role::Responder, Stage::Connect, &error));
    assert!(!stopped_by_peer(Role::Initiator, Stage::Failed, &error));
    for error in [session::Error::Timeout, session::Error::Capacity] {
        for stage in [Stage::Ack, Stage::Failed] {
            assert!(!stopped_by_peer(
                Role::Responder,
                stage,
                &Error::Peer(error)
            ));
        }
    }
}

#[tokio::test]
async fn receipt_loss_does_not_confirm_an_ack_or_hide_a_write_timeout() {
    let deadline = Instant::now() + Duration::from_secs(5);
    for (mut stage, error) in [
        (Stage::Ack, session::Error::Closed),
        (Stage::Send, session::Error::Timeout),
        (Stage::Ack, session::Error::Timeout),
    ] {
        let mut pending: Option<Sending> = Some(Box::pin(std::future::ready(Err(error))));
        assert!(
            matches!(finish_write(&mut stage,&mut pending,deadline).await,Err(Error::Peer(found)) if error==found)
        );
        assert!(pending.is_none());
        assert!(stage == Stage::Failed);
    }
    let (tx, rx) = tokio::sync::oneshot::channel();
    let mut pending: Option<Sending> = Some(Box::pin(async move { rx.await.unwrap() }));
    let mut stage = Stage::Send;
    assert!(matches!(
        finish_write(&mut stage, &mut pending, Instant::now()).await,
        Err(Error::Timeout)
    ));
    assert!(stage == Stage::Send && pending.is_some());
    tx.send(Ok(())).unwrap();
    finish_write(&mut stage, &mut pending, deadline)
        .await
        .unwrap();
    assert!(pending.is_none());
}
