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
pub(super) const LIMIT: usize = 1 << 20;

async fn pair(deadline: Instant) -> (Session, Session, Budget) {
    pair_with_slots(deadline, 2).await
}

pub(super) async fn pair_with_slots(
    deadline: Instant,
    queued_messages: usize,
) -> (Session, Session, Budget) {
    pair_with_budget(
        deadline,
        queued_messages,
        Budget::new(LIMIT, LIMIT).unwrap(),
    )
    .await
}

async fn pair_with_budget(
    deadline: Instant,
    queued_messages: usize,
    budget: Budget,
) -> (Session, Session, Budget) {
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

pub(super) fn frame(info: &[u8]) -> codec::Message<'_> {
    codec::Message::Inband {
        channel_id: &[9; 32],
        from: &[2; 32],
        to: &[1; 32],
        info,
    }
}

pub(super) fn queued(n: u8) -> std::collections::VecDeque<crate::channels::message::Outgoing> {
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
            .await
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
        .await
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

use crate::channels::registry::retirement::Registry as Retirement;

pub(super) async fn wait_retirement(registry: &Retirement, deadline: Instant) {
    timeout_at(deadline, async {
        while registry.count() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

async fn interrupted_tail(
    registry: &Retirement,
    deadline: Instant,
    channel: [u8; 32],
    count: u8,
    expired: bool,
) {
    let (a, mut b, budget) = pair_with_slots(deadline, 1).await;
    let sender = a.sender();
    let mut queue = queued(count);
    let mut pending: Option<Sending> = None;
    let attempt = if expired {
        tokio::time::pause();
        Instant::now() + Duration::from_millis(1)
    } else {
        deadline
    };
    // Stop the owner with a write admitted but no chance yet to run its driver.
    tokio::select! {
        biased;
        result = super::drain_deferred(&mut queue,&mut pending,&sender,&channel,attempt) => panic!("early receipt {result:?}"),
        _ = std::future::ready(()) => {}
    }
    assert!(pending.is_some() && queue.len() == usize::from(count));
    if expired {
        tokio::time::advance(Duration::from_millis(2)).await;
        tokio::time::resume();
    }
    timeout_at(
        deadline,
        super::ownership::retire_sends(
            &mut queue,
            pending,
            &sender,
            &channel,
            deadline,
            registry,
            || a.begin_shutdown().into(),
        ),
    )
    .await
    .unwrap();
    assert!(!sender.is_running());
    for i in 0..count {
        let received = timeout_at(deadline, b.receive())
            .await
            .unwrap()
            .expect("cast before close");
        let codec::Message::Inband {
            channel_id, info, ..
        } = received.message().unwrap()
        else {
            panic!("expected a queued client message");
        };
        assert_eq!(channel_id, channel);
        assert_eq!(info, &[i]);
    }
    // No duplicate tail or synthetic restart after the stop.
    assert!(timeout_at(deadline, b.receive()).await.unwrap().is_none());
    b.shutdown().await;
    wait_retirement(registry, deadline).await;
    assert_eq!(budget.available(), (LIMIT, LIMIT));
}

#[tokio::test]
async fn restored_connector_retirement_keeps_two_queued_clients_separate() {
    let deadline = Instant::now() + Duration::from_secs(5);
    let registry = Retirement::default();
    tokio::join!(
        interrupted_tail(&registry, deadline, [9; 32], 3, false),
        interrupted_tail(&registry, deadline, [7; 32], 32, false)
    );
}

#[tokio::test]
async fn restored_connector_retirement_retries_a_confirmed_unwritten_head_once() {
    let deadline = Instant::now() + Duration::from_secs(5);
    interrupted_tail(&Retirement::default(), deadline, [9; 32], 3, true).await;
}

#[tokio::test]
async fn restored_connector_retirement_keeps_an_admitted_restart_or_ack_until_join() {
    let deadline = Instant::now() + Duration::from_secs(5);
    let registry = Retirement::default();
    let channel = [9; 32];
    let body = || codec::Reestablish {
        chain_hash: &[8; 32],
        channel_id: &channel,
        tx: &[7, 6],
    };
    for message in [
        codec::Message::ChannelReestablish(body()),
        codec::Message::ChannelReestablishAck(body()),
    ] {
        let (a, mut b, budget) = pair_with_slots(deadline, 1).await;
        let sender = a.sender();
        let (mut reports, _rx) = client::Session::new(Default::default(), None).unwrap();
        let ticket = cast_reestablish(&mut reports, &sender, &message, deadline)
            .await
            .unwrap()
            .unwrap();
        let pending: Option<Sending> = Some(Box::pin(ticket.wait()));
        let mut queue = queued(0);
        // The bounded retirement owner must keep the ticket even if its
        // logical waiter goes away before the driver runs.
        tokio::select! {
            biased;
            _ = super::ownership::retire_sends(
                &mut queue, pending, &sender, &channel, deadline, &registry, || a.begin_shutdown().into(),
            ) => panic!("premature retirement"),
            _ = std::future::ready(()) => {}
        }
        assert!(!sender.is_running());
        assert_eq!(registry.count(), 1);
        assert_eq!(reports.history(8, None, None).len(), 1);
        {
            let received = timeout_at(deadline, b.receive())
                .await
                .unwrap()
                .expect("restart before close");
            assert_eq!(received.message().unwrap(), message);
        }
        assert!(timeout_at(deadline, b.receive()).await.unwrap().is_none());
        b.shutdown().await;
        wait_retirement(&registry, deadline).await;
        assert_eq!(budget.available(), (LIMIT, LIMIT));
    }
}

// Enough shared credits for one of the test messages, never two.
const ONE_FRAME: usize = 900;

async fn check_tail(peer: &mut Session, id: &[u8; 32], count: u8, deadline: Instant) {
    for n in 0..count {
        let received = timeout_at(deadline, peer.receive())
            .await
            .unwrap()
            .expect("missing accepted cast");
        let codec::Message::Inband {
            channel_id, info, ..
        } = received.message().unwrap()
        else {
            panic!("expected queued message before restart");
        };
        assert_eq!(channel_id, id);
        assert_eq!(info, &[n]);
    }
}

async fn competing_owner(
    a: Session,
    mut b: Session,
    channel: [u8; 32],
    count: u8,
    deadline: Instant,
    registry: Option<&Retirement>,
) {
    let sender = a.sender();
    let mut queue = queued(count);
    let mut pending = None;
    if let Some(registry) = registry {
        super::ownership::retire_sends(
            &mut queue,
            pending,
            &sender,
            &channel,
            deadline,
            registry,
            || a.begin_shutdown().into(),
        )
        .await;
        check_tail(&mut b, &channel, count, deadline).await;
    } else {
        super::drain_deferred(&mut queue, &mut pending, &sender, &channel, deadline)
            .await
            .unwrap();
        assert!(pending.is_none() && queue.is_empty());
        let (mut reports, _rx) = client::Session::new(Default::default(), None).unwrap();
        let request = codec::Message::ChannelReestablish(codec::Reestablish {
            chain_hash: &[8; 32],
            channel_id: &channel,
            tx: &[7, 6],
        });
        let ticket = cast_reestablish(&mut reports, &sender, &request, deadline)
            .await
            .unwrap()
            .unwrap();
        timeout_at(deadline, ticket.wait()).await.unwrap().unwrap();
        assert_eq!(reports.history(8, None, None).len(), 1);
        check_tail(&mut b, &channel, count, deadline).await;
        {
            let restart = timeout_at(deadline, b.receive()).await.unwrap().unwrap();
            assert_eq!(restart.message().unwrap(), request);
        }
        a.shutdown().await;
    }
    assert!(timeout_at(deadline, b.receive()).await.unwrap().is_none());
    b.shutdown().await;
}

async fn compete(retiring: bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    let budget = Budget::new(LIMIT, ONE_FRAME).unwrap();
    let (a, b, _) = pair_with_budget(deadline, 1, budget.clone()).await;
    let (c, d, _) = pair_with_budget(deadline, 1, budget.clone()).await;
    let owner = Retirement::default();
    let registry = retiring.then_some(&owner);
    timeout_at(deadline, async {
        tokio::join!(
            competing_owner(a, b, [9; 32], 3, deadline, registry),
            competing_owner(c, d, [7; 32], 32, deadline, registry)
        );
    })
    .await
    .unwrap();
    wait_retirement(&owner, deadline).await;
    assert_eq!(budget.available(), (LIMIT, ONE_FRAME));
}

#[tokio::test]
async fn restored_connector_pressure_shares_bytes_between_competing_restart_queues() {
    compete(false).await;
}

#[tokio::test]
async fn restored_connector_pressure_drains_both_competing_tails_on_stop() {
    compete(true).await;
}

#[tokio::test]
async fn restored_connector_pressure_cancels_unadmitted_requests_and_keeps_exact_history() {
    let deadline = Instant::now() + Duration::from_secs(5);
    let channel = [9; 32];
    let body = || codec::Reestablish {
        chain_hash: &[8; 32],
        channel_id: &channel,
        tx: &[7, 6],
    };
    for message in [
        codec::Message::ChannelReestablish(body()),
        codec::Message::ChannelReestablishAck(body()),
    ] {
        let (a, mut b, budget) = pair_with_slots(deadline, 1).await;
        let sender = a.sender();
        let (mut reports, _rx) = client::Session::new(Default::default(), None).unwrap();
        let first = sender.try_send(&frame(&[0]), deadline).unwrap();
        assert!(matches!(
            sender.try_send(&message, deadline),
            Err(session::Error::Capacity)
        ));
        tokio::select! {
            biased;
            result=cast_reestablish(&mut reports,&sender,&message,deadline)=>panic!("admitted before slot release {}", result.is_ok()),
            _=std::future::ready(())=>{}
        }
        assert!(reports.history(8, None, None).is_empty());
        let next = cast_reestablish(&mut reports, &sender, &message, deadline)
            .await
            .unwrap()
            .unwrap();
        first.wait().await.unwrap();
        next.wait().await.unwrap();
        assert_eq!(reports.history(8, None, None).len(), 1);
        a.shutdown().await;
        for expected in [&frame(&[0]), &message] {
            let received = timeout_at(deadline, b.receive()).await.unwrap().unwrap();
            assert_eq!(&received.message().unwrap(), expected);
        }
        assert!(timeout_at(deadline, b.receive()).await.unwrap().is_none());
        b.shutdown().await;
        assert_eq!(budget.available(), (LIMIT, LIMIT));
    }
    // A permanently undersized budget must fail without waiting for its deadline.
    let (a, b, budget) = pair_with_budget(deadline, 1, Budget::new(LIMIT, 1).unwrap()).await;
    let sender = a.sender();
    let mut queue = queued(1);
    let mut pending = None;
    tokio::select! {
        biased;
        result=super::drain_deferred(&mut queue,&mut pending,&sender,&channel,deadline)=>assert!(matches!(result,Err(Error::Peer(session::Error::Capacity)))),
        _=std::future::ready(())=>panic!("waited on permanently insufficient capacity")
    }
    assert!(pending.is_none() && queue.len() == 1);
    a.shutdown().await;
    b.shutdown().await;
    assert_eq!(budget.available(), (LIMIT, 1));
}

async fn pressure_error(
    sender: session::Sender,
    channel: [u8; 32],
    reason: &'static str,
    full: bool,
    deadline: Instant,
) {
    use ae_channels::client::Policy;
    let mut policy = Policy::default();
    policy.flags.set("debug", true).unwrap();
    policy.flags.set("error", true).unwrap();
    policy.flags.set("info", true).unwrap();
    let (mut reports, mut rx) = client::Session::new(policy, None).unwrap();
    reports.change_log_keep(16).unwrap();
    reports.set_channel(channel).unwrap();
    let mut close = client::PeerClose::new(reason);
    close.publish(&mut reports, deadline).await.unwrap();
    let terminal = close.terminate(reports, &sender, &channel, deadline);
    tokio::pin!(terminal);
    let immediate = tokio::select! {
        biased;
        _ = &mut terminal => true,
        _ = std::future::ready(()) => false,
    };
    assert_eq!(
        immediate, !full,
        "temporary pressure must not discard the terminal peer error"
    );
    // Both terminal notifications must progress even while the session is
    // blocked on its first output credit. Do not poll the send again yet.
    assert_eq!(
        rx.recv(deadline).await.unwrap().message.info,
        client::Payload::Info(reason.into())
    );
    assert_eq!(
        rx.recv(deadline).await.unwrap().message.info,
        client::Payload::Died(client::ExitReason::Error(reason.into()))
    );
    let snapshot = rx.recv(deadline).await.unwrap().message;
    let client::Payload::Log(rows) = &snapshot.info else {
        panic!("missing terminal history")
    };
    assert_eq!(
        rows.iter()
            .map(|row| (row.entry.operation.as_str(), row.entry.tag.as_str()))
            .collect::<Vec<_>>(),
        [("rpt", "error"), ("evt", "close")]
    );
    assert!(matches!(
        rx.recv(deadline).await,
        Err(client::Error::Closed)
    ));
    if !immediate {
        terminal.await;
    }
}

#[tokio::test]
async fn restored_peer_error_pressure_preserves_cast_order_and_client_exit() {
    let deadline = Instant::now() + Duration::from_secs(5);
    let (a, mut b, budget) = pair_with_slots(deadline, 1).await;
    let sender = a.sender();
    let first = sender.try_send(&frame(&[0]), deadline).unwrap();
    let reason = "chain_hash_mismatch";
    pressure_error(sender, [9; 32], reason, true, deadline).await;
    first.wait().await.unwrap();
    a.shutdown().await;
    check_tail(&mut b, &[9; 32], 1, deadline).await;
    check_peer_error(&mut b, &[9; 32], reason, deadline).await;
    b.shutdown().await;
    assert_eq!(budget.available(), (LIMIT, LIMIT));
}

async fn check_peer_error(peer: &mut Session, channel: &[u8; 32], reason: &str, deadline: Instant) {
    {
        let received = timeout_at(deadline, peer.receive())
            .await
            .unwrap()
            .expect("terminal error before EOF");
        assert_eq!(
            received.message().unwrap(),
            codec::Message::Error(codec::Data {
                channel_id: channel,
                data: reason.as_bytes(),
            })
        );
    }
    assert!(
        timeout_at(deadline, peer.receive())
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn restored_peer_error_pressure_two_owners_share_one_frame() {
    let deadline = Instant::now() + Duration::from_secs(5);
    let budget = Budget::new(LIMIT, ONE_FRAME).unwrap();
    let (a, mut b, _) = pair_with_budget(deadline, 2, budget.clone()).await;
    let (c, mut d, _) = pair_with_budget(deadline, 2, budget.clone()).await;
    let first = a.sender().try_send(&frame(&[0]), deadline).unwrap();
    let (left, right) = ("chain_hash_mismatch", "invalid_reestablish");
    tokio::join!(
        pressure_error(a.sender(), [9; 32], left, true, deadline),
        pressure_error(c.sender(), [7; 32], right, true, deadline)
    );
    first.wait().await.unwrap();
    tokio::join!(a.shutdown(), c.shutdown());
    check_tail(&mut b, &[9; 32], 1, deadline).await;
    check_peer_error(&mut b, &[9; 32], left, deadline).await;
    check_peer_error(&mut d, &[7; 32], right, deadline).await;
    tokio::join!(b.shutdown(), d.shutdown());
    assert_eq!(budget.available(), (LIMIT, ONE_FRAME));
}

#[tokio::test]
async fn restored_peer_error_unavailable_or_impossible_sender_is_best_effort() {
    let deadline = Instant::now() + Duration::from_secs(5);
    let (a, b, budget) = pair_with_budget(deadline, 1, Budget::new(LIMIT, 1).unwrap()).await;
    let sender = a.sender();
    pressure_error(
        sender.clone(),
        [9; 32],
        "chain_hash_mismatch",
        false,
        deadline,
    )
    .await;
    tokio::join!(a.shutdown(), b.shutdown());
    pressure_error(sender, [7; 32], "invalid_reestablish", false, deadline).await;
    assert_eq!(budget.available(), (LIMIT, 1));
}

#[tokio::test]
async fn restored_shared_pressure_defers_attached_cast_without_duplicating_history() {
    let deadline = Instant::now() + Duration::from_secs(5);
    let (a, mut b, budget) = pair_with_slots(deadline, 1).await;
    let sender = a.sender();
    let first = sender.try_send(&frame(&[0]), deadline).unwrap();
    let (mut reports, _rx) = client::Session::new(Default::default(), None).unwrap();
    let message = queued(2).pop_back().unwrap();
    let id = [9; 32];
    // A stopped observer cancels admission, not the earlier accepted cast.
    tokio::select! {
        biased;
        result=message.send_restored(&mut reports,&id,Some(&sender),deadline)=>panic!("temporary saturation rejected an attached cast: {result:?}"),
        _=std::future::ready(())=>(),
    }
    assert!(reports.history(10, None, None).is_empty());
    message
        .send_restored(&mut reports, &id, Some(&sender), deadline)
        .await
        .unwrap();
    assert_eq!(reports.history(10, None, None).len(), 1);
    first.wait().await.unwrap();
    a.shutdown().await;
    check_tail(&mut b, &id, 2, deadline).await;
    assert!(timeout_at(deadline, b.receive()).await.unwrap().is_none());
    b.shutdown().await;
    assert_eq!(budget.available(), (LIMIT, LIMIT));
}

#[tokio::test]
async fn restored_shared_pressure_preserves_both_histories_across_competing_owners() {
    let deadline = Instant::now() + Duration::from_secs(5);
    let budget = Budget::new(LIMIT, ONE_FRAME).unwrap();
    let (a, mut b, _) = pair_with_budget(deadline, 2, budget.clone()).await;
    let (c, mut d, _) = pair_with_budget(deadline, 2, budget.clone()).await;
    let (mut left, _l) = client::Session::new(Default::default(), None).unwrap();
    let (mut right, _r) = client::Session::new(Default::default(), None).unwrap();
    let (x, y) = (a.sender(), c.sender());
    let mut queue = queued(2);
    let first = queue.pop_front().unwrap();
    let last = queue.pop_front().unwrap();
    first
        .send_restored(&mut left, &[9; 32], Some(&x), deadline)
        .await
        .unwrap();
    let (one, two) = tokio::join!(
        first.send_restored(&mut right, &[7; 32], Some(&y), deadline),
        last.send_restored(&mut left, &[9; 32], Some(&x), deadline)
    );
    one.unwrap();
    two.unwrap();
    assert_eq!(left.history(10, None, None).len(), 2);
    assert_eq!(right.history(10, None, None).len(), 1);
    tokio::join!(a.shutdown(), c.shutdown());
    check_tail(&mut b, &[9; 32], 2, deadline).await;
    check_tail(&mut d, &[7; 32], 1, deadline).await;
    for peer in [&mut b, &mut d] {
        assert!(
            timeout_at(deadline, peer.receive())
                .await
                .unwrap()
                .is_none()
        );
    }
    tokio::join!(b.shutdown(), d.shutdown());
    assert_eq!(budget.available(), (LIMIT, ONE_FRAME));
}

#[tokio::test]
async fn restored_shared_limits_leave_impossible_or_expired_casts_unlogged() {
    use crate::channels::update_session::Error as Round;
    let deadline = Instant::now() + Duration::from_secs(5);
    let (a, b, budget) = pair_with_budget(deadline, 1, Budget::new(LIMIT, 1).unwrap()).await;
    let sender = a.sender();
    let (mut reports, _rx) = client::Session::new(Default::default(), None).unwrap();
    let msg = queued(1).pop_front().unwrap();
    assert!(matches!(
        msg.send_restored(&mut reports, &[9; 32], Some(&sender), deadline)
            .await,
        Err(Round::Peer(session::Error::Capacity))
    ));
    assert!(matches!(
        msg.send_restored(&mut reports, &[9; 32], Some(&sender), Instant::now())
            .await,
        Err(Round::Peer(session::Error::Timeout))
    ));
    assert!(reports.history(10, None, None).is_empty());
    tokio::join!(a.shutdown(), b.shutdown());
    msg.send_restored(&mut reports, &[9; 32], Some(&sender), deadline)
        .await
        .unwrap();
    assert_eq!(reports.history(10, None, None).len(), 1);
    assert_eq!(budget.available(), (LIMIT, 1));
}

async fn resumed_close_under_pressure(slots: usize, outgoing: usize) {
    let deadline = Instant::now() + Duration::from_secs(5);
    let (a, mut b, budget) =
        pair_with_budget(deadline, slots, Budget::new(LIMIT, outgoing).unwrap()).await;
    let sender = a.sender();
    let channel = [9; 32];
    let reason = "chain_id_mismatch";
    let mut policy = ae_channels::client::Policy::default();
    policy.flags.set("error", true).unwrap();
    let (mut reports, mut rx) = client::Session::new(policy, None).unwrap();
    reports.change_log_keep(8).unwrap();
    reports.set_channel(channel).unwrap();
    let mut close = client::PeerClose::new(reason);

    // On the current-thread runtime the driver cannot drain this frame
    // until we yield. Interrupt once before admission and once after it.
    let first = sender.try_send(&frame(&[0]), deadline).unwrap();
    close.publish(&mut reports, deadline).await.unwrap();
    tokio::select! {
        biased;
        _ = close.send_published(&sender, &channel, deadline) => panic!("close skipped a temporarily full peer queue"),
        _ = std::future::ready(()) => {}
    }
    assert_eq!(
        rx.recv(deadline).await.unwrap().message.info,
        client::Payload::Info(reason.into())
    );
    first.wait().await.unwrap();
    check_tail(&mut b, &channel, 1, deadline).await;
    assert_eq!(budget.available().1, outgoing);
    tokio::select! {
        biased;
        _ = close.send_published(&sender, &channel, deadline) => panic!("close lost the write receipt"),
        _ = std::future::ready(()) => {}
    }
    assert!(budget.available().1 < outgoing);
    for _ in 0..2 {
        close
            .send_published(&sender, &channel, deadline)
            .await
            .unwrap();
    }
    assert_eq!(
        reports
            .history(8, None, None)
            .iter()
            .map(|row| (row.entry.operation.as_str(), row.entry.tag.as_str()))
            .collect::<Vec<_>>(),
        [("rpt", "error"), ("evt", "close")]
    );
    drop(reports);
    assert!(matches!(
        rx.recv(deadline).await,
        Err(client::Error::Closed)
    ));
    a.shutdown().await;
    check_peer_error(&mut b, &channel, reason, deadline).await;
    b.shutdown().await;
    assert_eq!(budget.available(), (LIMIT, outgoing));
}

#[tokio::test]
async fn resumed_peer_error_waits_for_queue_slot() {
    resumed_close_under_pressure(1, LIMIT).await;
}

#[tokio::test]
async fn resumed_peer_error_waits_for_byte_credit() {
    resumed_close_under_pressure(2, ONE_FRAME).await;
}
