use super::*;
use ae_node::channels::client::Logged;

#[derive(Clone, Copy, Debug)]
pub(in super::super) enum Pressure {
    Incoming,
    Signing,
    Outgoing,
    Report,
    Exact,
}

async fn scenario(pressure: Pressure) {
    super::super::run(super::super::Case::Inbox(Case::Ack(pressure))).await;
}

#[tokio::test]
async fn update_ack_history_receives_with_full_log() {
    scenario(Pressure::Incoming).await;
}

#[tokio::test]
async fn update_ack_history_signs_with_full_log() {
    scenario(Pressure::Signing).await;
}

#[tokio::test]
async fn update_ack_history_sends_after_last_space_taken_by_signature() {
    scenario(Pressure::Outgoing).await;
}

#[tokio::test]
async fn update_ack_history_reserves_last_byte_of_report() {
    scenario(Pressure::Report).await;
}

#[tokio::test]
async fn update_ack_history_exact_fit_preserves_both_markers() {
    scenario(Pressure::Exact).await;
}

// Pause the selected owner after the responder receives the request.
// Fill history without retaining mailbox receipts or changing the update.
async fn pause(
    node: &ae_node::runtime::Handle,
    running: &mut service::Running,
    receiver: &mut Receiver,
    phase: Phase,
    remaining: usize,
) -> Vec<Logged> {
    running
        .handle
        .handoff(deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let mut handoff = running
        .finish(deadline())
        .await
        .unwrap()
        .into_handoff()
        .unwrap();
    assert!(matches!(handoff.reason, service::Reason::Requested));
    assert_eq!(handoff.session.phase(), phase);
    let reports = handoff.session.reports();
    leave::terminal_history(reports, receiver, remaining).await;
    let rows = reports
        .history(64, None, None)
        .into_iter()
        .cloned()
        .collect();
    *running = node
        .resume_channel_updates(handoff, Default::default())
        .unwrap();
    rows
}

pub(super) async fn check(
    pressure: Pressure,
    node: &ae_node::runtime::Handle,
    network: &ae_protocol::NetworkProfile,
    (mut a, mut b, mut ac, mut bc): (service::Running, service::Running, Receiver, Receiver),
) {
    a.handle
        .update(
            update_service::transfer(),
            Block::Hash(ae_types::Hash256::ZERO),
            deadline(),
        )
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let request = signing(&mut ac, Tag::Update).await;
    a.handle
        .submit_signature(Tag::Update, sign(&request, network, false), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let request = signing(&mut bc, Tag::UpdateAck).await;
    let signed = sign(&request, network, true);
    let raw = signed.encode();
    let channel = ae_execution::channels::channel_key(&signed).unwrap();
    let ack = Message::UpdateAck(codec::Data {
        channel_id: &channel,
        data: &raw,
    });
    let ack_bytes = codec::OwnedMessage::capture(&ack, Default::default(), 1 << 20)
        .unwrap()
        .retained_bytes();
    let report_bytes = 256 + "update".len() + raw.len();
    let outgoing = matches!(pressure, Pressure::Signing | Pressure::Outgoing);
    let remaining = match pressure {
        Pressure::Incoming | Pressure::Signing => 0,
        Pressure::Outgoing => raw.len() + 256,
        Pressure::Report => ack_bytes + report_bytes - 1,
        Pressure::Exact => ack_bytes + report_bytes,
    };
    let prior = if outgoing {
        pause(node, &mut b, &mut bc, Phase::AwaitingSignature, remaining).await
    } else {
        pause(node, &mut a, &mut ac, Phase::AwaitingAck, remaining).await
    };
    b.handle
        .submit_signature(Tag::UpdateAck, signed, deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    tokio::select! {
        bytes = update_service::update(&mut ac,2) => assert_eq!(bytes, raw),
        outcome = a.finish(deadline()) => {
            let stopped=outcome.unwrap().into_handoff().unwrap();
            if let service::Reason::Operational{error,..}=stopped.reason {
                panic!("acknowledgement stalled at {pressure:?}: {error:?}");
            }
            panic!("update owner stopped");
        }
    }
    assert_eq!(update_service::update(&mut bc, 2).await, raw);
    update_service::open(&a.handle, 2).await;
    update_service::open(&b.handle, 2).await;

    let owner = if outgoing { &b.handle } else { &a.handle };
    let service::Reply::History(log) = owner
        .history(HistoryQuery::new(64, None, None).unwrap(), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap()
    else {
        panic!("expected history")
    };
    let (messages, older) = log.entries().split_at(if outgoing { 3 } else { 2 });
    let report = &messages[0].entry;
    assert_eq!(
        (report.operation.as_str(), report.tag.as_str()),
        ("rpt", "update")
    );
    assert!(
        matches!(&report.value.as_report().unwrap().info,Payload::Signed(tx) if tx.as_ref()==raw.as_slice())
    );
    let peer = &messages[1].entry;
    assert_eq!(peer.operation, if outgoing { "snd" } else { "rcv" });
    assert_eq!(peer.tag, "update_ack");
    assert!(
        matches!(peer.value.as_ref(),HistoryValue::Peer(frame) if frame.message().unwrap()==ack)
    );
    if outgoing {
        let signature = &messages[2].entry;
        assert_eq!(
            (signature.operation.as_str(), signature.tag.as_str()),
            ("rcv", "signed")
        );
        assert!(
            matches!(signature.value.as_ref(),HistoryValue::Signature{tag:Tag::UpdateAck,transaction} if transaction.as_ref()==raw.as_slice())
        );
    }
    // The oldest entries are two 261-byte reports followed by a large one.
    // A one-byte shortage needs only the first marker to be evicted.
    let evicted = match pressure {
        Pressure::Exact => 0,
        Pressure::Report => 1,
        _ => 3,
    };
    assert_eq!(older.len(), 18 - evicted);
    assert!(older == &prior[..18 - evicted]);
    drop(log);
    update_service::finish(a, b, 2).await;
}
