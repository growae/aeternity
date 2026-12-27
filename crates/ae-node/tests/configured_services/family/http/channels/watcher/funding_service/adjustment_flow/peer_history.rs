use super::*;
use ae_channels::codec::{Message, OwnedMessage, Rejected};
use ae_node::channels::client::HistoryValue;

#[tokio::test]
async fn adjustment_peer_history_recovers_deposit_when_full() {
    super::super::run(Case::AdjustmentFailure(Failure::PeerHistory(
        Change::Deposit,
        false,
    )))
    .await;
}

#[tokio::test]
async fn adjustment_peer_history_recovers_withdrawal_when_full() {
    super::super::run(Case::AdjustmentFailure(Failure::PeerHistory(
        Change::Withdraw,
        false,
    )))
    .await;
}

#[tokio::test]
async fn adjustment_peer_history_preserves_a_receipt_when_only_it_fits() {
    for kind in [Change::Deposit, Change::Withdraw] {
        super::super::run(Case::AdjustmentFailure(Failure::PeerHistory(kind, true))).await;
    }
}

pub(super) async fn run(
    kind: Change,
    receipt_only: bool,
    handle: &ae_node::runtime::Handle,
    network: &ae_protocol::NetworkProfile,
    (a, b, mut ac, mut bc): (Established, Established, Receiver, Receiver),
) {
    let channel = a.channel.id();
    let a = handle.start_channel_updates(a, Default::default()).unwrap();
    let b = handle.start_channel_updates(b, Default::default()).unwrap();
    let r = prepare(&a.handle, &mut ac, kind, None).await;
    submit(&a.handle, kind.tag(), sign(&r, network, false)).await;
    info(&mut bc, kind.created_tag().name()).await;
    signing(&mut bc, kind.created_tag()).await;
    phase(&a.handle, Phase::AdjustmentHalf).await;

    let rejected = Rejected {
        channel_id: &channel,
        round: 1.into(),
        error_code: 42.into(),
    };
    let expected = match kind {
        Change::Deposit => Message::DepositError(rejected),
        Change::Withdraw => Message::WithdrawError(rejected),
    };
    // The owner is waiting for the second signature. Drain every mailbox
    // permit and leave room for just the peer receipt or no room at all.
    let mut handoff = chain_events::take(a).await;
    let stable = handoff
        .session
        .state()
        .serialize(Default::default())
        .unwrap();
    let room = if receipt_only {
        OwnedMessage::capture(&expected, Default::default(), 1 << 20)
            .unwrap()
            .retained_bytes()
    } else {
        0
    };
    leave::terminal_history(handoff.session.reports(), &mut ac, room).await;
    let prior: Vec<_> = handoff
        .session
        .reports()
        .history(64, None, None)
        .into_iter()
        .cloned()
        .collect();
    let mut a = handle
        .resume_channel_updates(handoff, Default::default())
        .unwrap();
    reject(&b.handle, kind.created_tag(), 42).await;
    conflict(&mut bc, 42, 1).await;
    tokio::select! {
        _ = conflict(&mut ac, 42, 1) => (),
        result = a.finish(deadline()) => {
            if let Ok(service::Outcome::Handoff(h)) = result
                && let service::Reason::Operational { error, .. } = h.reason
            {
                panic!("owner stopped while recovering {kind:?}: {error:?}");
            }
            panic!("owner stopped before reporting {kind:?} rejection");
        }
    }
    update_service::open(&a.handle, 1).await;
    update_service::open(&b.handle, 1).await;
    let mut handoff = chain_events::take(a).await;
    assert!(handoff.session.request().is_none());
    assert_eq!(
        handoff
            .session
            .state()
            .serialize(Default::default())
            .unwrap(),
        stable
    );
    let rows = handoff.session.reports().history(64, None, None);
    assert_eq!(rows[0].entry.operation, "rpt");
    assert_eq!(rows[0].entry.tag, "conflict");
    assert_eq!(
        rows[0].entry.value.as_report().unwrap().info,
        Payload::Conflict {
            channel,
            round: 1.into(),
            code: 42
        }
    );
    assert_eq!(rows[1].entry.operation, "rcv");
    assert_eq!(rows[1].entry.tag, expected.name());
    let HistoryValue::Peer(peer) = rows[1].entry.value.as_ref() else {
        panic!("missing peer receipt")
    };
    assert_eq!(peer.message().unwrap(), expected);
    // A conflict costs 329 bytes, so remove both 261-byte markers.
    // Only the full case also needs the oldest large report.
    let evicted = if receipt_only { 2 } else { 3 };
    assert!(
        rows[2..]
            .iter()
            .copied()
            .eq(prior.iter().take(prior.len() - evicted))
    );

    // A normal transfer must work on the same channel immediately after recovery.
    let a = handle
        .resume_channel_updates(handoff, Default::default())
        .unwrap();
    a.handle
        .update(
            update_service::transfer(),
            Block::Hash(Hash256::ZERO),
            deadline(),
        )
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let request = signing(&mut ac, Tag::Update).await;
    submit(&a.handle, Tag::Update, sign(&request, network, false)).await;
    info(&mut bc, "update").await;
    let request = signing(&mut bc, Tag::UpdateAck).await;
    let signed = sign(&request, network, true);
    let bytes = signed.encode();
    submit(&b.handle, Tag::UpdateAck, signed).await;
    assert_eq!(update_service::update(&mut ac, 2).await, bytes);
    assert_eq!(update_service::update(&mut bc, 2).await, bytes);
    update_service::open(&a.handle, 2).await;
    update_service::open(&b.handle, 2).await;
    update_service::finish(a, b, 2).await;
}
