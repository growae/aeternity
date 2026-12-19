use super::super::{chain_events::take, initial_funding::send, mutual::outer::proposal};
use super::*;
use ae_channels::{
    codec::{self, Message},
    noise::session::Sender,
};
use ae_execution::channels::state::Signed;
use ae_node::channels::{
    client::{HistoryQuery, HistorySnapshot, HistoryValue},
    funding::Event,
    update_session::Session,
};

#[tokio::test]
async fn initiator_deposit_lock_retains_unanswered_shutdown() {
    cases(Role::Initiator, Change::Deposit).await;
}
#[tokio::test]
async fn responder_deposit_lock_retains_unanswered_shutdown() {
    cases(Role::Responder, Change::Deposit).await;
}
#[tokio::test]
async fn initiator_withdraw_lock_retains_unanswered_shutdown() {
    cases(Role::Initiator, Change::Withdraw).await;
}
#[tokio::test]
async fn responder_withdraw_lock_retains_unanswered_shutdown() {
    cases(Role::Responder, Change::Withdraw).await;
}

async fn cases(role: Role, kind: Change) {
    for signing in [CoSign::Missing, CoSign::Automatic, CoSign::Attached] {
        super::super::run(Case::AdjustmentFailure(Failure::ShutdownAck {
            kind,
            action: Follow::PeerLock { role, signing },
        }))
        .await;
    }
}

async fn history(owner: &service::Running) -> HistorySnapshot {
    read_history(&owner.handle, HistoryQuery::new(64, None, None).unwrap()).await
}

// Resume with the actual peer frame at the front of the owner's inbox.
// A subsequent history read observes its disposition even without a client.
async fn deliver(
    handle: &ae_node::runtime::Handle,
    owner: service::Running,
    sender: &Sender,
    message: &Message<'_>,
) -> service::Running {
    let mut handoff = take(owner).await;
    send(sender, message).await;
    let frame = peer(&mut handoff.session).await;
    assert_eq!(&frame.message().unwrap(), message);
    handoff.reason = service::Reason::Event(Event::Peer(frame));
    handle
        .resume_channel_updates(handoff, Default::default())
        .unwrap()
}

pub(super) async fn check(
    handle: &ae_node::runtime::Handle,
    network: &ae_protocol::NetworkProfile,
    (role, kind, mode): (Role, Change, CoSign),
    (mut owner, client): (service::Running, Receiver),
    (other, sender): (&mut Session, &Sender),
    (channel, adjustment): ([u8; 32], Signed),
) {
    phase(&owner.handle, Phase::AdjustmentLocked).await;
    let mut client = matches!(mode, CoSign::Attached).then_some(client);
    if client.is_none() {
        within(async {
            loop {
                if !owner.handle.status().connected
                    && history(&owner).await.entries()[0].entry.operation == "disconnect"
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await;
    }
    let before = history(&owner).await;
    let close = other
        .prepare_mutual_close(Default::default(), Block::Hash(Hash256::ZERO), deadline())
        .await
        .unwrap();
    let both = sign(&close.request, network, true);
    let bytes = if matches!(mode, CoSign::Automatic) {
        both.encode()
    } else {
        proposal(network, role, &close.request, channel)
    };
    let shutdown = Message::Shutdown(codec::Signed {
        channel_id: &channel,
        block_hash: close.request.block_hash(),
        tx: &bytes,
    });
    let hash = adjustment.hash();
    let data = codec::Data {
        channel_id: &channel,
        data: &hash.0,
    };
    let lock = match kind {
        Change::Deposit => Message::DepositLocked(data),
        Change::Withdraw => Message::WithdrawLocked(data),
    };
    owner = deliver(handle, owner, sender, &shutdown).await;
    if matches!(mode, CoSign::Missing) {
        for attempt in 1..=2 {
            if attempt == 2 {
                owner = deliver(handle, owner, sender, &shutdown).await;
            }
            let log = history(&owner).await;
            let (extra, prior) = log.entries().split_at(2 * attempt);
            assert_eq!(prior, before.entries());
            for pair in extra.chunks_exact(2) {
                assert_eq!(
                    pair[0].entry.value.as_report().unwrap().info,
                    Payload::Info("shutdown".into())
                );
                assert_eq!(pair[1].entry.operation, "rcv");
                let HistoryValue::Peer(received) = pair[1].entry.value.as_ref() else {
                    panic!("shutdown frame")
                };
                assert_eq!(received.message().unwrap(), shutdown);
            }
            assert_eq!(owner.handle.status().phase, Phase::AdjustmentLocked);
            assert_eq!(owner.handle.status().round, 1.into());
        }
        let pending = history(&owner).await;
        owner = deliver(handle, owner, sender, &lock).await;
        update_service::open(&owner.handle, 2).await;
        owner = deliver(handle, owner, sender, &lock).await;
        let log = history(&owner).await;
        let (extra, prior) = log.entries().split_at(4);
        assert_eq!(prior, pending.entries());
        for (idx, operation) in [(0, "drop"), (3, "rcv")] {
            assert_eq!(extra[idx].entry.operation, operation);
            assert_eq!(extra[idx].entry.tag, lock.name());
            let HistoryValue::Peer(received) = extra[idx].entry.value.as_ref() else {
                panic!("lock frame")
            };
            assert_eq!(received.message().unwrap(), lock);
        }
        assert!(matches!(&extra[1].entry.value.as_report().unwrap().info,
            Payload::Signed(raw) if raw.as_ref()==adjustment.encode()));
        assert_eq!(
            extra[2].entry.value.as_report().unwrap().info,
            Payload::Info(lock.name().into())
        );
        let handoff = take(owner).await;
        let cached = handoff.session.cache().fetch(deadline()).await.unwrap();
        for state in [handoff.session.state(), cached.state] {
            let (round, actual) = state.latest_signed().unwrap();
            assert_eq!(round, 2.into());
            assert_eq!(actual.encode(), adjustment.encode());
        }
        handoff.session.shutdown().await;
        return;
    }

    // With a client the lock is postponed twice, first during signing
    // and then on entry to mutual_closed. A complete proposal without
    // a client signs automatically before the peer lock arrives.
    if let Some(client) = client.as_mut() {
        info(client, "shutdown").await;
        let request = signing(client, Tag::ShutdownAck).await;
        assert_eq!(request.signed().encode(), bytes);
        let pending = history(&owner).await;
        owner = deliver(handle, owner, sender, &lock).await;
        assert_eq!(history(&owner).await.entries(), pending.entries());
        assert_eq!(owner.handle.status().phase, Phase::AwaitingSignature);
        submit(&owner.handle, Tag::ShutdownAck, both.clone()).await;
        onchain(client, "close_mutual", &both).await;
        info(client, "closing").await;
    }
    phase(&owner.handle, Phase::MutualClosed).await;
    let frame = peer(other).await;
    let Message::ShutdownAck(ack) = frame.message().unwrap() else {
        panic!("shutdown acknowledgment")
    };
    assert_eq!(ack.channel_id, channel);
    assert_eq!(ack.block_hash, close.request.block_hash());
    assert_eq!(ack.tx, both.encode());
    if client.is_none() {
        owner = deliver(handle, owner, sender, &lock).await;
    }
    let log = history(&owner).await;
    let (extra, prior) = log.entries().split_at(7);
    assert_eq!(prior, before.entries());
    for (row, (op, tag)) in extra.iter().zip([
        ("rpt", "info"),
        ("rpt", "on_chain_tx"),
        ("snd", "shutdown_ack"),
        ("rcv", "signed"),
        ("req", "sign"),
        ("rpt", "info"),
        ("rcv", "shutdown"),
    ]) {
        assert_eq!(
            (row.entry.operation.as_str(), row.entry.tag.as_str()),
            (op, tag)
        );
    }
    assert_eq!(owner.handle.status().phase, Phase::MutualClosed);
    assert_eq!(owner.handle.status().round, 1.into());
    owner
        .handle
        .handoff(deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let handoff = owner
        .finish(deadline())
        .await
        .unwrap()
        .into_handoff()
        .unwrap();
    assert!(matches!(handoff.reason, service::Reason::Requested));
    assert_eq!(handoff.session.pending_inputs(), 1);
    let cached = handoff.session.cache().fetch(deadline()).await.unwrap();
    assert_eq!(cached.state.latest_signed().unwrap().0, 1.into());
    handoff.session.shutdown().await;
}
