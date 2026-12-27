use super::super::super::adjustment_flow;
use super::*;
use ae_channels::adjustment::Kind as Change;
use ae_node::channels::client::{self, ExitReason};

#[tokio::test]
async fn late_watch_after_deposit_signature_closes_on_settlement_unlock() {
    super::super::super::run(Case::MutualLate(Late::ReopenAdjustment(Change::Deposit))).await;
}

#[tokio::test]
async fn late_watch_after_withdraw_signature_closes_on_unmatched_depth() {
    super::super::super::run(Case::MutualLate(Late::ReopenAdjustment(Change::Withdraw))).await;
}

pub(super) async fn run(
    handle: &ae_node::runtime::Handle,
    network: &ae_protocol::NetworkProfile,
    (mut owner, mut receiver): (service::Running, Receiver),
    channel: [u8; 32],
    kind: Change,
    unlock: Event,
) {
    let request = adjustment_flow::prepare(&owner.handle, &mut receiver, kind, None).await;
    let signed = sign(&request, network, false);
    let bytes = signed.encode();
    let mut handoff = chain_events::take(owner).await;
    assert_eq!(handoff.session.phase(), Phase::AwaitingSignature);
    let prior: Vec<_> = handoff
        .session
        .reports()
        .history(128, None, None)
        .into_iter()
        .cloned()
        .collect();

    // Retain the previous settlement's actual unlock for the deposit. The
    // withdrawal exercises the hashless locked-until form of a depth cast.
    handoff.reason = service::Reason::Event(match kind {
        Change::Deposit => unlock,
        Change::Withdraw => Event::Chain(Notification::MinimumDepth {
            channel,
            transaction: None,
            tag: "closed".into(),
        }),
    });
    owner = handle
        .resume_channel_updates(handoff, Default::default())
        .unwrap();
    let held = read_close_history(&owner.handle, HistoryQuery::new(128, None, None).unwrap()).await;
    assert_eq!(held.entries(), prior.as_slice());
    assert_eq!(owner.handle.status().phase, Phase::AwaitingSignature);
    drop(held);

    // OTP retries the cast only after the half-signed proposal was sent.
    submit(&owner.handle, kind.tag(), signed).await;
    match owner.finish(deadline()).await {
        Err(service::Error::ProtocolError) => (),
        Ok(service::Outcome::Handoff(h))
            if matches!(h.reason, service::Reason::Event(Event::Chain(_))) =>
        {
            panic!("half-signed {kind:?} returned the postponed watcher cast");
        }
        _ => panic!("expected protocol_error in the half-signed {kind:?} state"),
    }
    let died = receiver.recv(deadline()).await.unwrap().message;
    assert_eq!(died.channel, Some(channel));
    assert_eq!(died.tag, "info");
    assert_eq!(
        died.info,
        Payload::Died(ExitReason::Atom("protocol_error".into()))
    );
    let report = receiver.recv(deadline()).await.unwrap().message;
    assert_eq!(report.channel, Some(channel));
    assert_eq!(report.tag, "debug");
    let Payload::Log(log) = &report.info else {
        panic!("missing terminal history");
    };
    let tags: Vec<_> = log
        .iter()
        .take(3)
        .map(|row| (row.entry.operation.as_str(), row.entry.tag.as_str()))
        .collect();
    let proposal = match kind {
        Change::Deposit => "deposit_created",
        Change::Withdraw => "withdraw_created",
    };
    assert_eq!(
        tags,
        [("evt", "close"), ("snd", proposal), ("rcv", "signed")]
    );
    assert_eq!(
        log[0].entry.value.as_ref(),
        &HistoryValue::Event(client::Event::CloseAtom("protocol_error".into()))
    );
    let HistoryValue::Peer(frame) = log[1].entry.value.as_ref() else {
        panic!("missing adjustment proposal");
    };
    match (kind, frame.message().unwrap()) {
        (Change::Deposit, codec::Message::DepositCreated(m))
        | (Change::Withdraw, codec::Message::WithdrawCreated(m)) => {
            assert_eq!(m.channel_id, channel);
            assert_eq!(m.tx, bytes.as_slice());
        }
        _ => panic!("wrong adjustment proposal"),
    }
    assert!(
        matches!(log[2].entry.value.as_ref(), HistoryValue::Signature { tag,transaction }
        if *tag == kind.tag() && transaction.as_ref() == bytes.as_slice())
    );
    assert_eq!(&log[3..], prior.as_slice());
    assert!(matches!(
        receiver.recv(deadline()).await,
        Err(client::Error::Closed)
    ));
}
