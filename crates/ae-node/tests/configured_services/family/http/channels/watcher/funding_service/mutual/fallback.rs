use super::*;
use ae_execution::channels::state::{Signed, State};
use ae_mempool::pool::Location;
use ae_node::channels::{
    client::{HistoryValue, Logged},
    update_session::Session,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in super::super) enum Scenario {
    Retained,
    Stable,
    FullMismatch,
    PooledNoticeOnly,
    FullRemoved,
}

#[tokio::test]
async fn shutdown_error_history_full_keeps_mismatched_channel_notice() {
    super::super::run(Case::MutualFallback(Scenario::FullMismatch)).await;
}

#[tokio::test]
async fn shutdown_error_history_fits_pooled_notice_but_not_receipt() {
    super::super::run(Case::MutualFallback(Scenario::PooledNoticeOnly)).await;
}

#[tokio::test]
async fn shutdown_error_history_full_reopens_after_pool_removal() {
    super::super::run(Case::MutualFallback(Scenario::FullRemoved)).await;
}

#[tokio::test]
async fn shutdown_fallback_clears_imported_half_only_after_pool_removal() {
    super::super::run(Case::MutualFallback(Scenario::Retained)).await;
}

#[tokio::test]
async fn shutdown_fallback_keeps_stable_ledger_after_pool_removal() {
    super::super::run(Case::MutualFallback(Scenario::Stable)).await;
}

// Obtain a genuine one-signature transfer without completing the round.
// The fixture imports this pending envelope into otherwise stable ledgers.
async fn half_signed(
    a: Established,
    handle: &ae_node::runtime::Handle,
    network: &ae_protocol::NetworkProfile,
    client: &mut Receiver,
) -> (Established, Signed) {
    let mut session = a.updates(handle, Default::default()).unwrap();
    session
        .prepare(
            update_service::transfer(),
            Block::Hash(Hash256::ZERO),
            deadline(),
        )
        .await
        .unwrap();
    session.deliver_signature_request(deadline()).await.unwrap();
    let request = signing(client, Tag::Update).await;
    let signed = sign(&request, network, false);
    assert_eq!(signed.transaction().leaf().nonce(), &2.into());
    session
        .abort_signature(
            Some(Tag::Update),
            ae_channels::signing::abort::Code::Integer(42),
            deadline(),
        )
        .await
        .unwrap();
    info(client, "aborted_update").await;
    (session.into_established().ok().unwrap(), signed)
}

fn imported(owner: &mut Established, half: Option<&Signed>) -> Arc<State> {
    let mut state = owner.channel.negotiation().ledger().clone();
    state.fallback_to_stable().unwrap();
    if let Some(tx) = half {
        state.set_half_signed(tx.clone());
    }
    let raw = state.serialize(Default::default()).unwrap();
    let state = Arc::new(State::deserialize(&raw, Default::default(), Default::default()).unwrap());
    assert_eq!(state.latest_half_signed().ok(), half);
    owner.channel.replace_ledger(state.clone());
    state
}

fn check_state(session: &Session, before: &State, half: Option<&Signed>, removed: bool) {
    assert_eq!(
        session.phase(),
        if removed {
            Phase::Open
        } else {
            Phase::MutualClosed
        }
    );
    let expected = if removed { None } else { half };
    assert_eq!(session.state().latest_half_signed().ok(), expected);
    assert_eq!(session.client_state().latest_half_signed().ok(), expected);
    assert_eq!(before.latest_half_signed().ok(), half);
    assert_eq!(
        session.state().latest_signed().unwrap(),
        before.latest_signed().unwrap()
    );
    assert_eq!(session.state().hash(), before.hash());
    let mut projected = before.clone();
    if removed {
        projected.fallback_to_stable().unwrap();
        assert!(session.request().is_none());
    }
    assert_eq!(
        session.state().serialize(Default::default()).unwrap(),
        projected.serialize(Default::default()).unwrap()
    );
}

fn check_history(
    session: &mut Session,
    prior: &[Logged],
    frame: &codec::Message<'_>,
    expected: &Payload,
    notice: Option<&str>,
) {
    // Reports and peer receipts have opposite orders for ignored and
    // accepted errors. The diagnostic window returns the newest row first.
    let rows = session.reports().history(64, None, None);
    let (peer, conflict, offset) = if notice.is_some() {
        (rows[0], rows[1], 2)
    } else {
        let open = &rows[0].entry;
        assert_eq!(
            (open.operation.as_str(), open.tag.as_str()),
            ("rpt", "info")
        );
        assert_eq!(
            open.value.as_report().unwrap().info,
            Payload::Info("open".into())
        );
        (rows[2], rows[1], 3)
    };
    assert_eq!(peer.entry.operation, "rcv");
    assert_eq!(peer.entry.tag, "shutdown_error");
    let HistoryValue::Peer(message) = peer.entry.value.as_ref() else {
        panic!("missing peer error")
    };
    assert_eq!(&message.message().unwrap(), frame);
    assert_eq!(conflict.entry.operation, "rpt");
    assert_eq!(conflict.entry.tag, "conflict");
    let report = conflict.entry.value.as_report().unwrap();
    assert_eq!(&report.info, expected);
    assert_eq!(report.notice.as_deref(), notice);
    // Evicting old entries must preserve all fifteen newest prior reports.
    assert!(
        rows[offset..offset + prior.len()]
            .iter()
            .copied()
            .eq(prior.iter()),
        "recent diagnostic entries lost or reordered"
    );
}

pub(in super::super) async fn run(
    scenario: Scenario,
    handle: &ae_node::runtime::Handle,
    database: &ae_storage::Database,
    network: &ae_protocol::NetworkProfile,
    (a, mut b, mut ac, mut bc): (Established, Established, Receiver, Receiver),
) {
    let (mut a, half) = if scenario != Scenario::Stable {
        let (a, tx) = half_signed(a, handle, network, &mut ac).await;
        (a, Some(tx))
    } else {
        (a, None)
    };
    let channel = a.channel.id();
    let from_a = a.channel.sender().unwrap();
    let from_b = b.channel.sender().unwrap();
    let left = imported(&mut a, half.as_ref());
    let right = imported(&mut b, half.as_ref());
    let mut a = handle.start_channel_updates(a, Default::default()).unwrap();
    let mut b = handle.start_channel_updates(b, Default::default()).unwrap();
    let first = request(&a.handle, &mut ac, None, 0).await;
    submit(&a.handle, Tag::Shutdown, sign(&first, network, false)).await;
    info(&mut bc, "shutdown").await;
    let second = signing(&mut bc, Tag::ShutdownAck).await;
    let close = sign(&second, network, true);
    submit(&b.handle, Tag::ShutdownAck, close.clone()).await;
    for client in [&mut ac, &mut bc] {
        onchain(client, "close_mutual", &close).await;
        info(client, "closing").await;
    }
    phase(&a.handle, Phase::MutualClosed).await;
    phase(&b.handle, Phase::MutualClosed).await;

    // Deletion leaves the stored signed bytes available with location none.
    let code = if matches!(scenario, Scenario::Retained | Scenario::Stable) {
        1
    } else {
        5
    };
    for removed in [false, true] {
        if removed {
            let workers = handle.pow().unwrap().workers().unwrap();
            let pool = workers.bindings().admission.current().unwrap().client;
            pool.delete(close.hash()).unwrap().await.unwrap();
        }
        let expected = if removed {
            Location::Deleted
        } else {
            Location::Pool
        };
        assert_eq!(
            database
                .pool_view()
                .unwrap()
                .client_location(close.hash())
                .unwrap(),
            expected
        );
        let available = match (scenario, removed) {
            (Scenario::FullMismatch, false) | (Scenario::FullRemoved, true) => Some(0),
            // A conflict with notice fits in 400 bytes. Its peer receipt needs more.
            (Scenario::PooledNoticeOnly, false) => Some(400),
            _ => None,
        };
        let prior = if let Some(remaining) = available {
            let mut handoff = chain_events::take(a).await;
            let logged = super::super::leave::terminal_history(
                handoff.session.reports(),
                &mut ac,
                remaining,
            )
            .await;
            a = handle
                .resume_channel_updates(handoff, Default::default())
                .unwrap();
            Some(logged)
        } else {
            None
        };
        let mut id = channel;
        let notice = if removed {
            None
        } else if scenario == Scenario::FullMismatch {
            id[0] ^= 1;
            Some("chain_id_mismatch")
        } else {
            Some("tx_already_on_chain")
        };
        let error = codec::Message::ShutdownError(codec::Rejected {
            channel_id: &id,
            round: 999.into(),
            error_code: code.into(),
        });
        let expected = Payload::Conflict {
            channel: id,
            round: 999.into(),
            code,
        };
        from_b.post(&error, deadline()).unwrap();
        from_a.post(&error, deadline()).unwrap();
        for (owner, client) in [(&mut a, &mut ac), (&mut b, &mut bc)] {
            tokio::select! {
                biased;
                exit = owner.finish(deadline()) => {
                    if let Ok(service::Outcome::Handoff(h)) = exit
                        && let service::Reason::Operational { error, .. } = h.reason {
                        panic!("{scenario:?} handed off on shutdown_error: {error:?}");
                    }
                    panic!("owner stopped during shutdown_error");
                }
                _ = async {
                    let m = client.recv(deadline()).await.unwrap().message;
                    assert_eq!(m.tag, "conflict");
                    assert_eq!(m.channel, Some(channel));
                    assert_eq!(m.info, expected);
                    assert_eq!(m.notice.as_deref(), notice);
                    if removed {
                        info(client, "open").await;
                    }
                } => ()
            }
        }
        let mut ah = chain_events::take(a).await;
        if let Some(prior) = prior {
            check_history(&mut ah.session, &prior, &error, &expected, notice);
        }
        let bh = chain_events::take(b).await;
        check_state(&ah.session, &left, half.as_ref(), removed);
        check_state(&bh.session, &right, half.as_ref(), removed);
        a = handle
            .resume_channel_updates(ah, Default::default())
            .unwrap();
        b = handle
            .resume_channel_updates(bh, Default::default())
            .unwrap();
    }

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
    let expected = signed.encode();
    submit(&b.handle, Tag::UpdateAck, signed).await;
    assert_eq!(update_service::update(&mut ac, 2).await, expected);
    assert_eq!(update_service::update(&mut bc, 2).await, expected);
    open(&a.handle, 2).await;
    open(&b.handle, 2).await;
    update_service::finish(a, b, 2).await;
}
