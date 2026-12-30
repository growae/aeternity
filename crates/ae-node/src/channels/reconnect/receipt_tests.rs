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
            queued_messages: 2,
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
