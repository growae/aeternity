use super::super::{chain_events, update_service};
use super::*;
use ae_channels::{noise::session::Sender, unilateral::Kind as Solo};
use ae_node::channels::{
    client::{HistoryQuery, HistoryValue},
    funding::Event,
    watcher::Notification,
};

#[path = "acknowledgement.rs"]
mod acknowledgement;
#[path = "reopen_adjustment.rs"]
mod adjustment;

#[tokio::test]
async fn reopening_after_shutdown_error_drops_the_deferred_settlement_unlock_once() {
    super::super::run(Case::MutualLate(Late::ReopenUnlock)).await;
}

pub(super) async fn run(
    handle: &ae_node::runtime::Handle,
    network: &ae_protocol::NetworkProfile,
    (mut a, b, mut ac, mut bc): (service::Running, service::Running, Receiver, Receiver),
    peer: &Sender,
    channel: [u8; 32],
    which: Late,
) {
    // The solo close is still locked. A mutual proposal supersedes the signed
    // settlement, but its registered unlock watch can still fire.
    let settle =
        chain_events::owned_unilateral(&a.handle, &mut ac, network, Solo::Settle, false, 3).await;
    phase(&a.handle, Phase::Closing).await;
    assert!(!chain_events::pooled(handle, settle.hash()).await);

    let first = request(&a.handle, &mut ac, None, 0).await;
    submit(&a.handle, Tag::Shutdown, sign(&first, network, false)).await;
    info(&mut bc, "shutdown").await;
    let second = signing(&mut bc, Tag::ShutdownAck).await;
    let close = sign(&second, network, true);
    submit(&b.handle, Tag::ShutdownAck, close.clone()).await;
    for client in [&mut ac, &mut bc] {
        onchain(client, "close_mutual", &close).await;
    }
    phase(&a.handle, Phase::MutualClosed).await;
    phase(&b.handle, Phase::MutualClosed).await;
    assert!(chain_events::pooled(handle, close.hash()).await);

    // Consume the real watcher notification while ownership is paused.
    // The test controls delivery relative to the next peer frame.
    let mut handoff = chain_events::take(a).await;
    let workers = handle.pow().unwrap().workers().unwrap();
    let pool = workers.bindings().admission.current().unwrap().client;
    pool.delete(close.hash()).unwrap().await.unwrap();
    for _ in 0..3 {
        mine(handle, Kind::Key).await;
    }
    let event = handoff.session.next_event(deadline()).await.unwrap();
    let Event::Chain(Notification::Unlocked(unlock)) = &event else {
        panic!("expected the settlement watch to unlock")
    };
    assert_eq!(unlock.channel_id, channel);
    let expected = HistoryValue::ChannelUnlocked {
        channel_id: channel,
        block: unlock.block,
        channel: unlock.status.channel.serialize().unwrap().into(),
        changed: unlock.status.changed,
        latest: unlock
            .status
            .latest
            .as_ref()
            .map(|tx| (tx.block, tx.transaction.encode().into())),
    };
    if matches!(
        which,
        Late::ReopenAwaitingAck | Late::ReopenAwaitingLeaveAck | Late::ReopenAdjustment(_)
    ) {
        let peer_owner = chain_events::take(b).await;
        a = handle
            .resume_channel_updates(handoff, Default::default())
            .unwrap();
        peer.post(
            &codec::Message::ShutdownError(codec::Rejected {
                channel_id: &channel,
                round: 999.into(),
                error_code: 5.into(),
            }),
            deadline(),
        )
        .unwrap();
        conflict(&mut ac, 5).await;
        info(&mut ac, "open").await;
        open(&a.handle, 1).await;
        if let Late::ReopenAdjustment(kind) = which {
            Box::pin(adjustment::run(
                handle,
                network,
                (a, ac),
                channel,
                kind,
                event,
            ))
            .await;
        } else {
            Box::pin(acknowledgement::run(
                handle,
                network,
                (a, ac),
                peer,
                (event, expected),
                which,
            ))
            .await;
        }
        assert!(!chain_events::pooled(handle, settle.hash()).await);
        peer_owner.session.shutdown().await;
        return;
    }
    handoff.reason = service::Reason::Event(event);
    a = handle
        .resume_channel_updates(handoff, Default::default())
        .unwrap();
    a = retain_unlock(handle, a, Phase::MutualClosed).await;

    // Ignoring an unrelated error must not replay the pending cast.
    let mut other = channel;
    other[0] ^= 1;
    let foreign = codec::Message::ShutdownError(codec::Rejected {
        channel_id: &other,
        round: 999.into(),
        error_code: 5.into(),
    });
    peer.post(&foreign, deadline()).unwrap();
    let notice = ac.recv(deadline()).await.unwrap().message;
    assert_eq!(notice.notice.as_deref(), Some("chain_id_mismatch"));
    assert_eq!(
        notice.info,
        Payload::Conflict {
            channel: other,
            round: 999.into(),
            code: 5
        }
    );
    a = retain_unlock(handle, a, Phase::MutualClosed).await;

    let matching = codec::Message::ShutdownError(codec::Rejected {
        channel_id: &channel,
        round: 999.into(),
        error_code: 5.into(),
    });
    peer.post(&matching, deadline()).unwrap();
    let observer = a.handle.clone();
    let history = tokio::select! {
        biased;
        result = a.finish(deadline()) => {
            if let Ok(service::Outcome::Handoff(h)) = result
                && matches!(h.reason, service::Reason::Event(Event::Chain(Notification::Unlocked(_)))) {
                panic!("the reopened owner handed back the deferred unlock");
            }
            panic!("owner stopped before replaying the deferred unlock");
        }
        history = async {
            let msg = ac.recv(deadline()).await.unwrap().message;
            assert!(msg.notice.is_none());
            assert_eq!(msg.info, Payload::Conflict { channel, round: 999.into(), code: 5 });
            info(&mut ac, "open").await;
            open(&observer, 1).await;
            read_close_history(&observer, HistoryQuery::new(64, None, None).unwrap()).await
        } => history,
    };
    let rows = history.entries();
    assert_eq!(
        rows.iter()
            .filter(|r| r.entry.tag == "channel_unlocked")
            .count(),
        1
    );
    let tags: Vec<_> = rows
        .iter()
        .take(6)
        .map(|r| (r.entry.operation.as_str(), r.entry.tag.as_str()))
        .collect();
    assert_eq!(
        tags,
        [
            ("drop", "channel_unlocked"),
            ("rpt", "info"),
            ("rpt", "conflict"),
            ("rcv", "shutdown_error"),
            ("rcv", "shutdown_error"),
            ("rpt", "conflict"),
        ]
    );
    assert_eq!(rows[0].entry.value.as_ref(), &expected);
    assert_eq!(
        rows[1].entry.value.as_report().unwrap().info,
        Payload::Info("open".into())
    );
    for (row, frame) in [(3, matching), (4, foreign)] {
        let HistoryValue::Peer(peer) = rows[row].entry.value.as_ref() else {
            panic!("lost shutdown error")
        };
        assert_eq!(peer.message().unwrap(), frame);
    }
    assert!(!chain_events::pooled(handle, settle.hash()).await);
    update_service::finish(a, b, 1).await;
}
