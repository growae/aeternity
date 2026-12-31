use super::*;
use ae_channels::{
    codec::{Data, Message, Rejected},
    noise::session::Sender,
};
use ae_node::channels::{
    client::{self, ExitReason, HistoryQuery, HistoryValue},
    funding, update_session,
};

async fn cases(mismatch: Mismatch, report_error: bool, report_info: bool) {
    for kind in [Change::Deposit, Change::Withdraw] {
        let case = Case::AdjustmentFailure(Failure::Fatal {
            kind,
            mismatch,
            report_error,
            report_info,
        });
        boxed_case(|| super::super::run_inner(case, Some(Role::Initiator))).await;
    }
}

#[tokio::test]
async fn half_signed_wrong_channel_reports_before_peer_credit() {
    cases(Mismatch::HalfSignedChannel, true, true).await;
    cases(Mismatch::HalfSignedChannel, false, false).await;
}

#[tokio::test]
async fn wrong_lock_channel_reports_before_peer_credit() {
    cases(Mismatch::LockChannel, true, true).await;
    cases(Mismatch::LockChannel, false, true).await;
}

#[tokio::test]
async fn wrong_lock_hash_reports_before_peer_credit() {
    cases(Mismatch::LockHash, true, true).await;
    cases(Mismatch::LockHash, true, false).await;
}

#[tokio::test]
async fn cancelled_direct_lock_error_rejects_recovery_and_resumes_the_same_close() {
    cases(Mismatch::CancelledLockHash, true, true).await;
    cases(Mismatch::CancelledLockHash, false, true).await;
}

#[tokio::test]
async fn unexpected_change_at_depth_reports_before_peer_credit() {
    cases(Mismatch::ChainChange, true, true).await;
    cases(Mismatch::ChainChange, false, true).await;
}

// Observe the actual local lock before withholding credit. This makes the
// generic error the only possible waiter on the initiator's outbound budget.
async fn local_lock(
    node: &node::Handle,
    peer_session: &mut update_session::Session,
    client: &mut Receiver,
    kind: Change,
    channel: &[u8; 32],
    signed: &SignedTransaction<ae_tx::Transaction>,
    report_info: bool,
) {
    mine(node, Kind::Micro).await;
    onchain(client, "channel_changed", signed).await;
    mine(node, Kind::Key).await;
    if report_info {
        info(client, &format!("own_{}_locked", kind.name())).await;
    }
    let frame = peer(peer_session).await;
    let lock = match (kind, frame.message().unwrap()) {
        (Change::Deposit, Message::DepositLocked(lock))
        | (Change::Withdraw, Message::WithdrawLocked(lock)) => lock,
        _ => panic!("missing local adjustment lock"),
    };
    assert_eq!(lock.channel_id, channel);
    assert_eq!(lock.data, signed.hash().0);
}

async fn sole_error(peer: &mut update_session::Session, channel: &[u8; 32], reason: &str) -> bool {
    let until = deadline();
    let mut received = false;
    loop {
        match peer.next_event(until).await {
            Ok(funding::Event::Chain(_)) => (),
            Ok(funding::Event::Peer(frame)) if !received => {
                if !matches!(frame.message(), Ok(Message::Error(m))
                    if m.channel_id == channel && m.data == reason.as_bytes())
                {
                    return false;
                }
                received = true;
            }
            Err(update_session::Error::Funding(error))
                if matches!(*error, funding::Error::Closed) =>
            {
                return received;
            }
            _ => return false,
        }
    }
}

// A public session can drive receive directly while the service is paused.
// Drop that future only after it has accepted the terminal error and queued
// for transport credit. No other initiator send is pending at this point.
async fn cancel_direct_receive(
    session: &mut update_session::Session,
    budget: &Budget,
    expected: &Message<'_>,
) -> Result<(), String> {
    let frame = super::peer(session).await;
    assert_eq!(&frame.message().unwrap(), expected);
    tokio::select! {
        biased;
        result = session.receive(&frame, deadline()) => {
            return Err(format!("direct lock callback finished before cancellation: {result:?}"));
        }
        queued = tokio::time::timeout(Duration::from_secs(3), async {
            while budget.available().1 != 0 {
                tokio::task::yield_now().await;
            }
        }) => queued.map_err(|_| "direct lock error did not wait for credit")?,
    }
    drop(frame);
    // Cancelling admission returns the last byte. Recovery cannot erase a
    // committed close and let its error escape in an unrelated later exit.
    if budget.available().1 != 1 || session.phase() != Phase::AdjustmentWork {
        return Err("cancelled callback lost its phase or retained a credit".into());
    }
    let recovery = session.recover(2, false, deadline()).await;
    if !matches!(recovery, Err(update_session::Error::AlreadyAccepted))
        || session.phase() != Phase::AdjustmentWork
    {
        return Err(format!(
            "recovery after cancelled terminal error returned {recovery:?} in {:?}",
            session.phase()
        ));
    }
    Ok(())
}

pub(super) async fn run(
    node: &node::Handle,
    budget: &Budget,
    case: Failure,
    (mut owner, mut peer, mut client): (service::Running, update_session::Session, Receiver),
    (local, remote): (Sender, Sender),
    channel: [u8; 32],
    signed: Option<(
        &ae_protocol::NetworkProfile,
        &SignedTransaction<ae_tx::Transaction>,
    )>,
) {
    let Failure::Fatal {
        kind,
        mismatch,
        report_error,
        report_info,
    } = case
    else {
        unreachable!()
    };
    let mut other = channel;
    other[0] ^= 1;
    let mut hash;
    let (message, reason) = if mismatch == Mismatch::ChainChange {
        // A second micro block changes the channel before the adjustment has
        // its required key depth. Use the other account to avoid a nonce race.
        let (network, signed) = signed.unwrap();
        mine(node, Kind::Micro).await;
        onchain(&mut client, "channel_changed", signed).await;
        phase(&owner.handle, Phase::AdjustmentDepth).await;
        let tx = super::super::signed_lock::snapshot(network, channel, Role::Responder, 3);
        admit(node, tx).await;
        (None, "unexpected_tx_on_chain")
    } else if let Some((_, signed)) = signed {
        local_lock(
            node,
            &mut peer,
            &mut client,
            kind,
            &channel,
            signed,
            report_info,
        )
        .await;
        phase(&owner.handle, Phase::AdjustmentLocked).await;
        hash = signed.hash().0;
        let (id, reason) = match mismatch {
            Mismatch::LockHash | Mismatch::CancelledLockHash => {
                hash[0] ^= 1;
                let reason = match kind {
                    Change::Deposit => "deposit_tx_hash_mismatch",
                    Change::Withdraw => "withdraw_tx_hash_mismatch",
                };
                (&channel, reason)
            }
            Mismatch::LockChannel => (&other, "channel_id_mismatch"),
            _ => unreachable!(),
        };
        let locked = Data {
            channel_id: id,
            data: &hash,
        };
        let message = match kind {
            Change::Deposit => Message::DepositLocked(locked),
            Change::Withdraw => Message::WithdrawLocked(locked),
        };
        (Some(message), reason)
    } else {
        assert!(mismatch == Mismatch::HalfSignedChannel);
        let rejected = Rejected {
            channel_id: &other,
            round: 999.into(),
            error_code: 2.into(),
        };
        let message = match kind {
            Change::Deposit => Message::DepositError(rejected),
            Change::Withdraw => Message::WithdrawError(rejected),
        };
        (Some(message), "chain_id_mismatch")
    };
    assert!(
        node.channel_by_role(channel, Role::Initiator)
            .unwrap()
            .is_some()
    );
    assert!(
        node.channel_by_account(channel, payer().public_key().0)
            .unwrap()
            .is_some()
    );
    let before = read_history(&owner.handle, HistoryQuery::new(64, None, None).unwrap()).await;
    assert!(!before.entries().is_empty());
    let full = (8 << 20, 8 << 20);
    within(async {
        while budget.available() != full {
            tokio::task::yield_now().await;
        }
    })
    .await;
    let held = budget.hold_all_but_one_outgoing_credit();
    assert_eq!(budget.available().1, 1);
    let expected = usize::from(report_error) + usize::from(report_info) + 1;
    let mut reports = Vec::with_capacity(expected);
    if mismatch == Mismatch::CancelledLockHash {
        let mut handoff = chain_events::take(owner).await;
        assert_eq!(handoff.session.phase(), Phase::AdjustmentLocked);
        let message = message.unwrap();
        remote.post(&message, deadline()).unwrap();
        if let Err(error) = cancel_direct_receive(&mut handoff.session, budget, &message).await {
            drop(held);
            handoff.session.shutdown().await;
            peer.shutdown().await;
            panic!("{error}");
        }
        if report_error {
            let report = client.recv(deadline()).await.unwrap().message;
            assert_eq!(report.tag, "error");
            reports.push(report);
        }
        owner = node
            .resume_channel_updates(handoff, Default::default())
            .unwrap();
    } else if let Some(message) = message {
        remote.post(&message, deadline()).unwrap();
    } else {
        mine(node, Kind::Micro).await;
    }
    // Native close casts the generic error. Termination publishes the local
    // reports before the session waits for that cast to finish writing.
    let until = Instant::now() + Duration::from_secs(3);
    let timely = tokio::time::timeout_at(until, async {
        while budget.available().1 != 0 {
            tokio::task::yield_now().await;
        }
        while reports.len() < expected {
            let Ok(report) = client.recv(until).await else {
                return false;
            };
            reports.push(report.message);
        }
        local.is_running() && budget.available().1 == 0
    })
    .await
    .unwrap_or(false);
    // Release the permit and retire both endpoints even on a late delivery.
    drop(held);
    let outcome = owner.finish(deadline()).await;
    let delivered = sole_error(&mut peer, &channel, reason).await;
    peer.shutdown().await;
    let early = reports.len();
    let until = deadline();
    let closed = loop {
        match client.recv(until).await {
            Ok(report) => reports.push(report.message),
            Err(client::Error::Closed) => break true,
            Err(_) => break false,
        }
    };
    within(async {
        while budget.available() != full {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(!local.is_running());
    for id in [channel, [9; 32]] {
        assert!(node.channel_by_role(id, Role::Initiator).unwrap().is_none());
        assert!(
            node.channel_by_account(id, payer().public_key().0)
                .unwrap()
                .is_none()
        );
    }
    if mismatch == Mismatch::ChainChange {
        assert_eq!(owner.handle.status().phase, Phase::Stopped);
        assert!(matches!(outcome, Ok(service::Outcome::Stopped(stop))
             if stop.reason == update_session::Stop::UnexpectedTransaction && stop.channel == channel));
    } else {
        assert!(matches!(outcome, Err(service::Error::ProtocolError)));
    }
    assert!(closed);
    assert!(
        timely,
        "{kind:?} {reason} delivered {early} of {expected} reports before credit release, peer error followed by EOF = {delivered}"
    );
    assert!(
        delivered,
        "expected exactly one {reason} frame followed by EOF"
    );
    assert_eq!(reports.len(), expected);
    assert!(reports.iter().all(|r| r.channel == Some(channel)));
    let close = usize::from(report_error);
    if report_error {
        assert_eq!(reports[0].tag, "error");
        assert_eq!(reports[0].info, Payload::Info(reason.into()));
    }
    if report_info {
        assert_eq!(reports[close].tag, "info");
        assert_eq!(
            reports[close].info,
            Payload::Died(ExitReason::Error(reason.into()))
        );
    }
    let debug = reports.last().unwrap();
    assert_eq!(debug.tag, "debug");
    let Payload::Log(entries) = &debug.info else {
        panic!("missing adjustment debug history")
    };
    if report_error {
        assert_eq!(entries[0].entry.operation, "rpt");
        assert_eq!(entries[0].entry.tag, "error");
        assert_eq!(entries[0].entry.value.as_report(), Some(&reports[0]));
    }
    assert_eq!(entries[close].entry.operation, "evt");
    assert_eq!(entries[close].entry.tag, "close");
    assert_eq!(
        entries[close].entry.value.as_ref(),
        &HistoryValue::Event(client::Event::CloseError(reason.into()))
    );
    // Neither the rejected input, a conflict, the generic cast nor
    // the later died notice belongs in the terminal history.
    assert_eq!(&entries[close + 1..], before.entries());
}
