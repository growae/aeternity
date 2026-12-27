use super::*;
use ae_channels::codec::{Message, Rejected};
use ae_node::channels::{
    client::{HistoryQuery, Logged},
    update_service as service,
};

#[derive(Clone, Copy, Debug)]
pub enum Case {
    AbortLocal,
    AbortAck,
    RejectLocal,
    RejectReport,
    RejectLast,
    RejectExact,
    Sign,
    Send,
    Receive,
    Notice,
    AckRequest,
}
async fn scenario(case: Case) {
    super::super::run(super::super::Case::Abort(super::Case::History(case))).await;
}
#[tokio::test]
async fn interrupted_update_history_aborts_local_signature() {
    scenario(Case::AbortLocal).await;
}
#[tokio::test]
async fn interrupted_update_history_aborts_ack_one_byte_short() {
    scenario(Case::AbortAck).await;
}
#[tokio::test]
async fn interrupted_update_history_rejects_local_signature() {
    scenario(Case::RejectLocal).await;
}
#[tokio::test]
async fn interrupted_update_history_rejects_ack_at_conflict_report() {
    scenario(Case::RejectReport).await;
}
#[tokio::test]
async fn interrupted_update_history_rejects_ack_at_final_send_record() {
    scenario(Case::RejectLast).await;
}
#[tokio::test]
async fn interrupted_update_history_rejects_ack_at_exact_fit_then_starts_next_round() {
    scenario(Case::RejectExact).await;
}
#[tokio::test]
async fn interrupted_update_history_signs_initial_request() {
    scenario(Case::Sign).await;
}
#[tokio::test]
async fn interrupted_update_history_sends_initial_update() {
    scenario(Case::Send).await;
}
#[tokio::test]
async fn interrupted_update_history_receives_initial_update() {
    scenario(Case::Receive).await;
}

#[tokio::test]
async fn interrupted_update_history_preserves_the_incoming_notice() {
    scenario(Case::Notice).await;
}
#[tokio::test]
async fn interrupted_update_history_delivers_the_ack_signature_request() {
    scenario(Case::AckRequest).await;
}

// An operational handoff can leave a pending mailbox or command owned by
// the returned task. Surface the actual failure instead of a timeout.
async fn progress<T>(
    owner: &mut service::Running,
    wait: impl std::future::Future<Output = T>,
) -> T {
    tokio::select! {
        result=wait=>result,
        result=owner.finish(deadline())=>{
            let stopped=result.unwrap().into_handoff().unwrap();
            if let service::Reason::Operational{error,..}=stopped.reason{
                panic!("owner stopped during recovery: {error:?}");
            }
            panic!("unexpected owner handoff");
        }
    }
}
fn incoming_cost(
    channel: &[u8; 32],
    request: &ae_channels::signing::Request,
    network: &ae_protocol::NetworkProfile,
) -> usize {
    let raw = sign(request, network, false).encode();
    let updates: Vec<_> = request.updates().iter().map(Update::encode).collect();
    let message = Message::Update(ae_channels::codec::Created {
        channel_id: channel,
        block_hash: request.block_hash(),
        tx: &raw,
        updates: updates.iter().map(Vec::as_slice).collect(),
    });
    ae_channels::codec::OwnedMessage::capture(&message, Default::default(), 1 << 20)
        .unwrap()
        .retained_bytes()
}
// Hand off the original operation and fill the diagnostic window while
// draining all client messages. No mailbox permits remain occupied.
async fn fill(
    handle: &node::Handle,
    owner: &mut service::Running,
    client: &mut Receiver,
    phase: Phase,
    available: usize,
) -> Vec<Logged> {
    owner
        .handle
        .handoff(deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let mut handoff = owner
        .finish(deadline())
        .await
        .unwrap()
        .into_handoff()
        .unwrap();
    assert!(matches!(handoff.reason, service::Reason::Requested));
    assert_eq!(handoff.session.phase(), phase);
    let reports = handoff.session.reports();
    leave::terminal_history(reports, client, available).await;
    let prior = reports
        .history(64, None, None)
        .into_iter()
        .cloned()
        .collect();
    *owner = handle
        .resume_channel_updates(handoff, Default::default())
        .unwrap();
    prior
}
async fn start(a: &service::Handle, ac: &mut Receiver) -> Arc<ae_channels::signing::Request> {
    a.update(
        update_service::transfer(),
        Block::Hash(Hash256::ZERO),
        deadline(),
    )
    .unwrap()
    .wait(deadline())
    .await
    .unwrap();
    signing(ac, Tag::Update).await
}
async fn propose(
    a: &service::Handle,
    bc: &mut Receiver,
    network: &ae_protocol::NetworkProfile,
    request: &ae_channels::signing::Request,
) -> Arc<ae_channels::signing::Request> {
    a.submit_signature(Tag::Update, sign(request, network, false), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    assert_eq!(
        bc.recv(deadline()).await.unwrap().message.info,
        Payload::Info("update".into())
    );
    signing(bc, Tag::UpdateAck).await
}
async fn conflict(client: &mut Receiver, channel: [u8; 32]) {
    assert_eq!(
        client.recv(deadline()).await.unwrap().message.info,
        Payload::Conflict {
            channel,
            round: 1.into(),
            code: 42
        }
    );
}
fn check_history(
    rows: &[Logged],
    old: &[Logged],
    removed: usize,
    tag: Tag,
    cancel: bool,
    channel: [u8; 32],
) {
    let newest = if cancel {
        if tag == Tag::Update { 1 } else { 2 }
    } else {
        3
    };
    let (current, prior) = rows.split_at(newest);
    assert!(prior == &old[..old.len() - removed]);
    let operations: Vec<_> = current
        .iter()
        .map(|v| (v.entry.operation.as_str(), v.entry.tag.as_str()))
        .collect();
    if cancel {
        assert_eq!(operations[newest - 1], ("rpt", "info"));
        assert_eq!(
            current[newest - 1].entry.value.as_report().unwrap().info,
            Payload::Info("aborted_update".into())
        );
        if tag == Tag::UpdateAck {
            assert_eq!(operations[0], ("snd", "update_error"));
            assert!(matches!(current[0].entry.value.as_ref(),
                HistoryValue::AbortError{channel:id,round,code:Code::Integer(42)} if *id==channel && *round==1.into()));
        }
    } else {
        // A local signing rejection records the outgoing error even when
        // the initiating client cancels before any message reaches the peer.
        assert_eq!(
            operations,
            [
                ("snd", "update_error"),
                ("rpt", "conflict"),
                ("rcv", "unknown")
            ]
        );
        let expected = Message::UpdateError(Rejected {
            channel_id: &channel,
            round: 1.into(),
            error_code: 42.into(),
        });
        assert!(
            matches!(current[0].entry.value.as_ref(),HistoryValue::Peer(peer) if peer.message().unwrap()==expected)
        );
        assert_eq!(
            current[1].entry.value.as_report().unwrap().info,
            Payload::Conflict {
                channel,
                round: 1.into(),
                code: 42
            }
        );
        assert!(
            matches!(current[2].entry.value.as_ref(),HistoryValue::SignatureError{tag:actual,code:42} if *actual==tag)
        );
    }
}
pub(super) async fn run(
    case: Case,
    handle: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    (a, b, mut ac, mut bc): (Established, Established, Receiver, Receiver),
) {
    let channel = a.channel.id();
    let mut a = handle.start_channel_updates(a, Default::default()).unwrap();
    let mut b = handle.start_channel_updates(b, Default::default()).unwrap();
    let mut request = start(&a.handle, &mut ac).await;
    if matches!(
        case,
        Case::Sign | Case::Send | Case::Receive | Case::Notice | Case::AckRequest
    ) {
        match case {
            Case::Sign | Case::Send => {
                let remaining = if matches!(case, Case::Sign) {
                    0
                } else {
                    256 + sign(&request, network, false).encode().len()
                };
                fill(handle, &mut a, &mut ac, Phase::AwaitingSignature, remaining).await;
            }
            _ => {
                let remaining = match case {
                    Case::Notice => incoming_cost(&channel, &request, network),
                    Case::AckRequest => {
                        incoming_cost(&channel, &request, network)
                            + 256
                            + "info".len()
                            + "update".len()
                    }
                    _ => 0,
                };
                fill(handle, &mut b, &mut bc, Phase::Open, remaining).await;
            }
        }
    } else {
        let responder = !matches!(case, Case::AbortLocal | Case::RejectLocal);
        let cancel = matches!(case, Case::AbortLocal | Case::AbortAck);
        let tag = if responder {
            propose(&a.handle, &mut bc, network, &request).await;
            Tag::UpdateAck
        } else {
            Tag::Update
        };
        // First two old rows weigh 261 each. Code 42 and round 1 both fit
        // one byte in a peer error. The abort call retains its u16 code.
        let info = 256 + "info".len() + "aborted_update".len();
        let abort_send = 320 + 1 + 2;
        let receipt = 256;
        let report = 256 + "conflict".len() + 64 + 1;
        let error = Message::UpdateError(Rejected {
            channel_id: &channel,
            round: 1.into(),
            error_code: 42.into(),
        });
        let send = ae_channels::codec::OwnedMessage::capture(&error, Default::default(), 1 << 20)
            .unwrap()
            .retained_bytes();
        let (available, removed) = match case {
            Case::AbortLocal => (0, 2),
            Case::AbortAck => (info + abort_send - 1, 1),
            Case::RejectLocal => (0, 3),
            Case::RejectReport => (receipt + report - 1, 2),
            Case::RejectLast => (receipt + report + send - 1, 1),
            Case::RejectExact => (receipt + report + send, 0),
            _ => unreachable!(),
        };
        let (owner, client) = if responder {
            (&mut b, &mut bc)
        } else {
            (&mut a, &mut ac)
        };
        let prior = fill(handle, owner, client, Phase::AwaitingSignature, available).await;
        let mut reply = if cancel {
            owner
                .handle
                .abort_signature(Some(tag), Code::Integer(42), deadline())
        } else {
            owner.handle.reject_signature(tag, 42, deadline())
        }
        .unwrap();
        assert!(matches!(
            reply.wait(deadline()).await.unwrap(),
            service::Reply::Done
        ));
        if cancel {
            progress(owner, aborted(client)).await;
        } else {
            progress(owner, conflict(client, channel)).await;
        }
        let mut query = owner
            .handle
            .history(HistoryQuery::new(64, None, None).unwrap(), deadline())
            .unwrap();
        let service::Reply::History(history) =
            progress(owner, query.wait(deadline())).await.unwrap()
        else {
            panic!("expected history")
        };
        check_history(history.entries(), &prior, removed, tag, cancel, channel);
        drop(history);
        if responder {
            conflict(&mut ac, channel).await;
        }
        update_service::open(&a.handle, 1).await;
        update_service::open(&b.handle, 1).await;
        // Leave the window exactly as recovery returned it. Both parties
        // must still be able to complete an ordinary transfer.
        request = start(&a.handle, &mut ac).await;
    }
    let ack = progress(&mut b, propose(&a.handle, &mut bc, network, &request)).await;
    let signed = sign(&ack, network, true);
    let expected = signed.encode();
    b.handle
        .submit_signature(Tag::UpdateAck, signed, deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    assert_eq!(update_service::update(&mut ac, 2).await, expected);
    assert_eq!(update_service::update(&mut bc, 2).await, expected);
    update_service::open(&a.handle, 2).await;
    update_service::open(&b.handle, 2).await;
    update_service::finish(a, b, 2).await;
}
