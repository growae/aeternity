use super::*;
use ae_node::channels::{
    funding_service::Established, update_service as service, update_session::Phase, updates::Block,
};
use ae_tx::channels::Update;
use ae_types::Hash256;

pub(super) fn transfer() -> Arc<[Update]> {
    vec![Update::Transfer {
        from: payer().public_key(),
        to: responder().public_key(),
        amount: 1.into(),
    }]
    .into()
}
pub(super) async fn update(receiver: &mut Receiver, round: u64) -> Vec<u8> {
    let message = receiver.recv(deadline()).await.unwrap();
    assert_eq!(message.message.tag, "update");
    let Payload::Signed(raw) = &message.message.info else {
        panic!("update report")
    };
    let signed = ae_execution::channels::state::Signed::decode(raw).unwrap();
    assert_eq!(signed.transaction().leaf().nonce(), &round.into());
    raw.to_vec()
}
pub(super) async fn open(handle: &service::Handle, round: u64) {
    within(async {
        loop {
            let s = handle.status();
            if s.phase == Phase::Open && s.round == round.into() {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
}
pub(super) async fn finish(mut a: service::Running, mut b: service::Running, round: u64) {
    a.handle
        .handoff(deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    b.handle
        .handoff(deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let (a, b) = tokio::join!(a.finish(deadline()), b.finish(deadline()));
    let a = a.ok().unwrap().into_handoff().unwrap();
    let b = b.ok().unwrap().into_handoff().unwrap();
    assert!(matches!(a.reason, service::Reason::Requested));
    assert!(matches!(b.reason, service::Reason::Requested));
    assert_eq!(a.session.pending_inputs(), 0);
    assert_eq!(b.session.pending_inputs(), 0);
    assert_eq!(a.session.state().hash(), b.session.state().hash());
    for side in [&a, &b] {
        assert_eq!(
            side.session
                .cache()
                .fetch(deadline())
                .await
                .unwrap()
                .state
                .latest_signed()
                .unwrap()
                .0,
            round.into()
        );
    }
    tokio::join!(a.session.shutdown(), b.session.shutdown());
}
async fn backpressure_handoff(
    handle: &ae_node::runtime::Handle,
    a: &service::Handle,
    mut b: service::Running,
    client: &mut Receiver,
) -> service::Running {
    for index in 0u8..33 {
        a.message(
            None,
            Arc::from(responder().public_key().0),
            Arc::from([index]),
            deadline(),
        )
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    }
    let mut handoff = b.finish(deadline()).await.unwrap().into_handoff().unwrap();
    let service::Reason::Operational {
        error: ae_node::channels::update_session::Error::Client(error),
        event: Some(ae_node::channels::funding::Event::Peer(_)),
    } = &handoff.reason
    else {
        panic!("retain undelivered peer message")
    };
    assert!(matches!(
        error.as_ref(),
        ae_node::channels::client::Error::Timeout
    ));
    assert_eq!(handoff.session.phase(), Phase::Open);
    assert_eq!(handoff.session.pending_inputs(), 0);
    let before = handoff
        .session
        .reports()
        .history(100, Some(&["rcv".into()]), Some(&["inband_msg".into()]))
        .iter()
        .map(|e| e.entry.clone())
        .collect::<Vec<_>>();
    assert!(!before.is_empty());
    let last = before[0].clone();
    for index in 0u8..32 {
        let message = client.recv(deadline()).await.unwrap();
        let Payload::Message { info, .. } = &message.message.info else {
            panic!("message")
        };
        assert_eq!(info.as_ref(), &[index]);
    }
    let b = handle
        .resume_channel_updates(handoff, Default::default())
        .unwrap();
    let message = client.recv(deadline()).await.unwrap();
    let Payload::Message { info, .. } = &message.message.info else {
        panic!("replayed message")
    };
    assert_eq!(info.as_ref(), &[32]);
    open(&b.handle, 3).await;
    let service::Reply::History(history) = b
        .handle
        .history(
            ae_node::channels::client::HistoryQuery::new(
                100,
                Some(vec!["rcv".into()]),
                Some(vec!["inband_msg".into()]),
            )
            .unwrap(),
            deadline(),
        )
        .unwrap()
        .wait(deadline())
        .await
        .unwrap()
    else {
        panic!("history")
    };
    assert_eq!(
        history
            .entries()
            .iter()
            .filter(|entry| entry.entry.value == last.value)
            .count(),
        1
    );
    assert_eq!(history.entries()[0].entry, last);

    b
}
pub(super) async fn run(
    handle: &ae_node::runtime::Handle,
    network: &ae_protocol::NetworkProfile,
    a: Established,
    b: Established,
    mut a_client: Receiver,
    mut b_client: Receiver,
) {
    let channel = a.channel.id();
    let a = handle.start_channel_updates(a, Default::default()).unwrap();
    let b = handle
        .start_channel_updates(
            b,
            service::Config {
                operation_timeout: Duration::from_millis(500),
                ..Default::default()
            },
        )
        .unwrap();
    let prepared = a
        .handle
        .update(transfer(), Block::Hash(Hash256::ZERO), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    assert!(matches!(prepared, service::Reply::Prepared(_)));
    let request = signing(&mut a_client, Tag::Update).await;
    let query = ae_node::channels::client::HistoryQuery::from_params(
        &serde_json::json!({"n": 1, "type": ["req"]}),
    )
    .unwrap();
    let service::Reply::History(history) = a
        .handle
        .history(query, deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap()
    else {
        panic!("owned history reply")
    };
    assert_eq!(a.handle.status().phase, Phase::AwaitingSignature);
    let json: serde_json::Value = serde_json::from_slice(&history.json(4096).unwrap()).unwrap();
    assert_eq!(json[0]["type"], "request");
    assert_eq!(json[0]["tag"], "sign");
    assert_eq!(json[0]["info"]["tag"], "update");
    assert_eq!(json[0]["info"]["info"], "encode_error");
    let error = a
        .handle
        .submit_signature(Tag::Update, request.signed().as_ref().clone(), deadline())
        .unwrap()
        .wait(deadline())
        .await;
    assert!(matches!(error, Err(service::CommandError::Round(_))));
    assert_eq!(
        a_client.recv(deadline()).await.unwrap().message.info,
        Payload::Info("bad_signature".into())
    );
    assert_eq!(
        a_client.recv(deadline()).await.unwrap().message.info,
        Payload::Conflict {
            channel,
            round: 3.into(),
            code: 1
        }
    );
    open(&a.handle, 3).await;
    // A held snapshot remains readable while the actor advances. A new query
    // observes the latest reports without consuming a client notification.
    assert_eq!(history.entries().len(), 1);
    let service::Reply::History(current) = a
        .handle
        .history(
            ae_node::channels::client::HistoryQuery::from_params(
                &serde_json::json!({"n": 1, "type": ["rpt"], "tag": ["conflict"]}),
            )
            .unwrap(),
            deadline(),
        )
        .unwrap()
        .wait(deadline())
        .await
        .unwrap()
    else {
        panic!("open history reply")
    };
    let json: serde_json::Value = serde_json::from_slice(&current.json(4096).unwrap()).unwrap();
    assert_eq!(json[0]["info"]["round"], 3);
    assert_eq!(json[0]["info"]["error_code"], 1);
    drop((history, current));
    // Common messages continue without changing the stable round.
    a.handle
        .message(
            None,
            Arc::from(responder().public_key().0),
            Arc::from(b"hello".as_slice()),
            deadline(),
        )
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let message = b_client.recv(deadline()).await.unwrap();
    assert_eq!(message.message.tag, "message");
    assert_eq!(message.message.notice.as_deref(), Some("direct"));
    assert_eq!(
        message.message.info,
        Payload::Message {
            from: Arc::from(payer().public_key().0),
            to: Arc::from(responder().public_key().0),
            info: Arc::from(b"hello".as_slice())
        }
    );
    // A full client mailbox returns the exact undelivered peer frame and live
    // session. Resuming that handoff delivers it once, in order.
    let b = backpressure_handoff(handle, &a.handle, b, &mut b_client).await;
    // Dropping a prepare receipt does not abandon the accepted update request.
    drop(
        a.handle
            .update(transfer(), Block::Policy(Default::default()), deadline())
            .unwrap(),
    );
    let request = signing(&mut a_client, Tag::Update).await;
    let held = handle
        .importer()
        .unwrap()
        .service_work_wait(128 << 20)
        .await
        .unwrap();
    let mut ticket = a
        .handle
        .submit_signature(Tag::Update, sign(&request, network, false), deadline())
        .unwrap();
    assert!(matches!(
        ticket
            .wait(Instant::now() + Duration::from_millis(10))
            .await,
        Err(service::CommandError::Timeout)
    ));
    drop(held);
    ticket.wait(deadline()).await.unwrap();
    let request = signing(&mut b_client, Tag::UpdateAck).await;
    let signed = sign(&request, network, true);
    b.handle
        .submit_signature(Tag::UpdateAck, signed.clone(), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    assert_eq!(update(&mut a_client, 4).await, signed.encode());
    assert_eq!(update(&mut b_client, 4).await, signed.encode());
    open(&a.handle, 4).await;
    open(&b.handle, 4).await;
    // A disconnected client can automatically accept a request containing its
    // existing valid signature. The service performs the full authorization.
    drop(b_client);
    within(async {
        while b.handle.status().connected {
            tokio::task::yield_now().await;
        }
    })
    .await;
    a.handle
        .update(transfer(), Block::Hash(Hash256::ZERO), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let request = signing(&mut a_client, Tag::Update).await;
    let signed = sign(&request, network, true);
    a.handle
        .submit_signature(Tag::Update, signed.clone(), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    assert_eq!(update(&mut a_client, 5).await, signed.encode());
    open(&a.handle, 5).await;
    open(&b.handle, 5).await;
    finish(a, b, 5).await;
}
pub(super) async fn timeout(
    handle: &ae_node::runtime::Handle,
    network: &ae_protocol::NetworkProfile,
    a: Established,
    b: Established,
    mut a_client: Receiver,
    mut b_client: Receiver,
) {
    let channel = a.channel.id();
    let a = handle.start_channel_updates(a, Default::default()).unwrap();
    let b = handle.start_channel_updates(b, Default::default()).unwrap();
    a.handle
        .update(transfer(), Block::Hash(Hash256::ZERO), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let request = signing(&mut a_client, Tag::Update).await;
    a.handle
        .submit_signature(Tag::Update, sign(&request, network, false), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let _request = signing(&mut b_client, Tag::UpdateAck).await;
    assert_eq!(
        a_client.recv(deadline()).await.unwrap().message.info,
        Payload::Conflict {
            channel,
            round: 1.into(),
            code: 3
        }
    );
    open(&a.handle, 1).await;
    native_recovery_history(&a.handle, "ack", "timeout", 0).await;
    assert_eq!(b.handle.status().phase, Phase::AwaitingSignature);
    b.handle
        .reject_signature(Tag::UpdateAck, 128, deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    assert_eq!(
        b_client.recv(deadline()).await.unwrap().message.info,
        Payload::Conflict {
            channel,
            round: 1.into(),
            code: 128
        }
    );
    open(&b.handle, 1).await;
    native_recovery_history(&b.handle, "incoming", "signed_error", 42).await;
    // The late UpdateError is discarded in Open; the next common message is
    // still delivered, and neither stable state advances.
    b.handle
        .message(
            None,
            Arc::from(payer().public_key().0),
            Arc::from(b"after timeout".as_slice()),
            deadline(),
        )
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let message = a_client.recv(deadline()).await.unwrap();
    assert_eq!(message.message.tag, "message");
    finish(a, b, 1).await;
}

async fn native_recovery_history(handle: &service::Handle, kind: &str, event: &str, code: u16) {
    let fixture: serde_json::Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/erlang_channel_traffic_history.json"
    )))
    .unwrap();
    let row = fixture["flow"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| {
            row["kind"] == kind
                && row["event"] == event
                && row["code"] == code
                && row["role"] == "initiator"
                && row["keep_running"] == false
        })
        .unwrap();
    let expected: Vec<_> = row["history"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| (e["operation"].as_str().unwrap(), e["tag"].as_str().unwrap()))
        .collect();
    let query =
        ae_node::channels::client::HistoryQuery::new(expected.len() as i64, None, None).unwrap();
    let service::Reply::History(history) = handle
        .history(query, deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap()
    else {
        panic!("history")
    };
    let actual: Vec<_> = history
        .entries()
        .iter()
        .map(|e| (e.entry.operation.as_str(), e.entry.tag.as_str()))
        .collect();
    // Error codes have separate payload assertions; this checks native ordering.
    assert_eq!(actual, expected);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Rejection {
    OverBalance,
    Silent,
    InvalidPair,
    Retry,
    Leave,
    KeepResponder,
    Continuation,
    Detached { metadata: bool },
    DetachedContract { call: bool, prior: bool },
}
impl Rejection {
    pub(super) fn configure(self, initiator: &mut Config, responder: &mut Config) {
        use ae_channels::timers::{Policy, Value};
        let keep = self == Self::KeepResponder;
        let config = if keep { responder } else { initiator };
        config.reports.keep_running = Some(keep);
        config
            .reports
            .flags
            .set("conflict", self != Self::Silent)
            .unwrap();
        config.reports.flags.set("debug", true).unwrap();
        config.reports.log_keep = 64;
        let mut timers =
            std::collections::BTreeMap::from([("open".into(), Value::Milliseconds(400.into()))]);
        match self {
            Self::Leave => {
                timers.insert("awaiting_leave_ack".into(), Value::Milliseconds(400.into()));
            }
            Self::Retry => {
                timers.insert("awaiting_signature".into(), Value::Milliseconds(400.into()));
            }
            _ => (),
        }
        config.timeouts = Policy::normalize(timers).unwrap();
    }
}
#[tokio::test]
async fn transfer_rejection_recovers_once_then_closes_in_open() {
    for case in [
        Rejection::OverBalance,
        Rejection::Silent,
        Rejection::InvalidPair,
    ] {
        super::run(super::Case::TransferRejection(case)).await;
    }
}
#[tokio::test]
async fn transfer_rejection_precedes_responder_keep_running() {
    super::run(super::Case::TransferRejection(Rejection::KeepResponder)).await;
}
#[tokio::test]
async fn transfer_rejection_survives_leave_and_allows_valid_retry() {
    for case in [Rejection::Leave, Rejection::Retry] {
        super::run(super::Case::TransferRejection(case)).await;
    }
}
pub(super) async fn rejection(
    case: Rejection,
    handle: &ae_node::runtime::Handle,
    a: Established,
    b: Established,
    a_client: Receiver,
    b_client: Receiver,
) {
    use ae_channels::codec::Message;
    use ae_node::channels::{
        client::{self, HistoryValue},
        execution,
        funding::Event,
        update_session, updates,
    };
    let keep = case == Rejection::KeepResponder;
    let (local, remote, mut receiver, _peer_receiver, from, to) = if keep {
        (
            b,
            a,
            b_client,
            a_client,
            responder().public_key(),
            payer().public_key(),
        )
    } else {
        (
            a,
            b,
            a_client,
            b_client,
            payer().public_key(),
            responder().public_key(),
        )
    };
    let channel = local.channel.id();
    let mut peer = remote.updates(handle, Default::default()).unwrap();
    let mut owner = handle
        .start_channel_updates(local, Default::default())
        .unwrap();
    let request = |to, amount: u64| {
        owner
            .handle
            .update(
                vec![Update::Transfer {
                    from,
                    to,
                    amount: amount.into(),
                }]
                .into(),
                Block::Hash(Hash256::ZERO),
                deadline(),
            )
            .unwrap()
    };
    if case != Rejection::InvalidPair {
        let result = request(to, 3_000_000_000_000_000).wait(deadline()).await;
        assert!(
            matches!(result, Err(service::CommandError::Round(ref err))
            if matches!(err.as_ref(),update_session::Error::Execution(err)
                if matches!(err.as_ref(),updates::Error::Execution(execution::Error::Execution(
                    ae_chain::channel::execution::Error::Rejected(Some(reason))
                )) if reason.tag=="insufficient_balance" && !reason.tuple))),
            "{case:?} {result:?}"
        );
    }
    // A bad pair does not start a recovery or erase an existing one.
    if matches!(case, Rejection::InvalidPair | Rejection::OverBalance) {
        assert!(
            matches!(request(from,1).wait(deadline()).await,Err(service::CommandError::Round(e)) if matches!(*e,update_session::Error::InvalidPubkeys))
        );
    }
    match case {
        Rejection::Leave => {
            owner
                .handle
                .leave(deadline())
                .unwrap()
                .wait(deadline())
                .await
                .unwrap();
            let Event::Peer(frame) = peer.next_event(deadline()).await.unwrap() else {
                panic!("leave frame")
            };
            assert!(
                matches!(frame.message().unwrap(),Message::Leave{channel_id} if channel_id==channel)
            );
        }
        Rejection::Retry => {
            request(to, 1).wait(deadline()).await.unwrap();
            let report = receiver.recv(deadline()).await.unwrap().message;
            assert!(matches!(&report.info, Payload::Sign(request) if request.tag==Tag::Update));
        }
        _ => (),
    }
    if !matches!(case, Rejection::Silent | Rejection::InvalidPair) {
        let message = receiver.recv(deadline()).await.unwrap().message;
        assert_eq!(message.tag, "conflict", "{case:?}");
        assert_eq!(
            message.info,
            Payload::Conflict {
                channel,
                round: 1.into(),
                code: 3
            }
        );
        open(&owner.handle, 1).await;
    }
    if keep {
        // The next timer silently retains the responder in open.
        assert!(matches!(
            receiver
                .recv(Instant::now() + Duration::from_millis(650))
                .await,
            Err(client::Error::Timeout)
        ));
        open(&owner.handle, 1).await;
        owner
            .handle
            .handoff(deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        let recovered = owner
            .finish(deadline())
            .await
            .unwrap()
            .into_handoff()
            .unwrap();
        assert_eq!(recovered.session.state().hash(), peer.state().hash());
        recovered.session.shutdown().await;
    } else {
        assert_eq!(
            receiver.recv(deadline()).await.unwrap().message.info,
            Payload::Info("timeout".into()),
            "{case:?}"
        );
        assert!(
            matches!(owner.finish(deadline()).await,Err(service::Error::EventTimeout(state)) if state=="open")
        );
        assert_eq!(
            receiver.recv(deadline()).await.unwrap().message.info,
            Payload::Died(client::ExitReason::Atom("normal".into()))
        );
        let debug = receiver.recv(deadline()).await.unwrap();
        let Payload::Log(entries) = &debug.message.info else {
            panic!("terminal debug history")
        };
        let mut expected = vec![("rpt", "info"), ("evt", "close")];
        if case != Rejection::InvalidPair {
            expected.push(("snd", "undefined"));
            let HistoryValue::Peer(msg) = entries[2].entry.value.as_ref() else {
                panic!("timeout history")
            };
            assert!(
                matches!(msg.message().unwrap(),Message::UpdateError(e) if e.channel_id==channel && e.round==1.into() && e.error_code==3.into())
            );
            if case != Rejection::Silent {
                expected.push(("rpt", "conflict"));
            }
        }
        match case {
            Rejection::Leave => expected.push(("snd", "leave")),
            Rejection::Retry => expected.push(("req", "sign")),
            _ => (),
        }
        let observed: Vec<_> = entries
            .iter()
            .take(expected.len())
            .map(|l| (l.entry.operation.as_str(), l.entry.tag.as_str()))
            .collect();
        assert_eq!(observed, expected, "{case:?}");
        assert!(
            !entries[expected.len()..]
                .iter()
                .any(|l| l.entry.tag == "undefined")
        );
    }
    // A native timeout records snd/undefined but posts no update_error.
    assert!(peer.next_event(deadline()).await.is_err(), "{case:?}");
    peer.shutdown().await;
}

#[tokio::test]
async fn transfer_rejection_survives_client_return_and_late_peer_error_but_not_a_commit() {
    super::run(super::Case::TransferRejection(Rejection::Continuation)).await;
}

#[tokio::test]
async fn detached_transfer_stays_open_for_client_return_conflict_and_retry() {
    for metadata in [false, true] {
        super::run(super::Case::TransferRejection(Rejection::Detached {
            metadata,
        }))
        .await;
    }
}

async fn detached_transfer(handle: &service::Handle, metadata: bool) {
    use ae_node::channels::update_session;
    let request = |updates| {
        handle
            .update(updates, Block::Hash(Hash256::ZERO), deadline())
            .unwrap()
    };
    // Pair validation still takes precedence over the missing client.
    let invalid = vec![Update::Transfer {
        from: payer().public_key(),
        to: payer().public_key(),
        amount: 1.into(),
    }];
    assert!(matches!(request(invalid.into()).wait(deadline()).await,
        Err(service::CommandError::Round(e)) if matches!(*e, update_session::Error::InvalidPubkeys)));
    let mut updates = transfer().to_vec();
    if metadata {
        updates.push(Update::Meta {
            data: b"note".to_vec(),
        });
    }
    let result = request(updates.into()).wait(deadline()).await;
    assert_detached(handle, result, 1);
}

fn assert_detached(
    handle: &service::Handle,
    result: Result<service::Reply, service::CommandError>,
    round: u64,
) {
    use ae_node::channels::{client, update_session};
    assert!(
        matches!(&result, Err(service::CommandError::Round(e))
        if matches!(e.as_ref(), update_session::Error::Client(err)
            if matches!(err.as_ref(), client::Error::Signing(ae_channels::signing::Error::ClientDisconnected)))),
        "{result:?}"
    );
    let status = handle.status();
    assert_eq!(status.phase, Phase::Open);
    assert_eq!(status.round, round.into());
    assert!(!status.connected);
}

#[tokio::test]
async fn detached_contract_preserves_open_and_only_inherits_prior_transfer_conflict() {
    for call in [false, true] {
        for prior in [false, true] {
            super::run(super::Case::TransferRejection(
                Rejection::DetachedContract { call, prior },
            ))
            .await;
        }
    }
}

async fn contract_request(
    call: bool,
    network: &ae_protocol::NetworkProfile,
    a: &service::Handle,
    b: &service::Handle,
    ac: &mut Receiver,
    bc: &mut Receiver,
) -> ae_node::channels::updates::Contract {
    use ae_node::channels::updates::Contract;
    let (create, invoke) = chain_events::force_updates();
    if call {
        // Commit the fixture contract at round two before losing the client.
        a.update(vec![create].into(), Block::Hash(Hash256::ZERO), deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        let request = signing(ac, Tag::Update).await;
        inbox::transfer(network, a, b, ac, bc, request).await;
        let Update::CallContract {
            contract,
            abi_version,
            amount,
            call_data,
            ..
        } = invoke
        else {
            panic!("call fixture")
        };
        Contract::Call {
            contract,
            abi_version: abi_version.to_u64().unwrap().into(),
            amount,
            call_data,
        }
    } else {
        let Update::CreateContract {
            version,
            code,
            deposit,
            call_data,
            ..
        } = create
        else {
            panic!("create fixture")
        };
        Contract::Create {
            vm_version: version.vm.into(),
            abi_version: version.abi.into(),
            code,
            deposit,
            call_data,
        }
    }
}

async fn detached_contract(
    handle: &service::Handle,
    request: ae_node::channels::updates::Contract,
    metadata: bool,
) {
    let call = matches!(request, ae_node::channels::updates::Contract::Call { .. });
    let request = Arc::new(request);
    let meta: Arc<[Update]> = if metadata {
        vec![Update::Meta {
            data: b"note".to_vec(),
        }]
        .into()
    } else {
        Arc::from([])
    };
    let submit = |dry_run| {
        handle
            .contract(
                request.clone(),
                meta.clone(),
                Block::Hash(Hash256::ZERO),
                dry_run,
                deadline(),
            )
            .unwrap()
    };
    if call {
        let service::Reply::DryRun(result) = submit(true).wait(deadline()).await.unwrap() else {
            panic!("dry run")
        };
        assert_eq!(result.return_type, ae_state::calls::ReturnType::Ok);
        assert_eq!(result.return_value, [14]);
    }
    assert_detached(
        handle,
        submit(false).wait(deadline()).await,
        if call { 2 } else { 1 },
    );
}

pub(super) async fn continuation(
    case: Rejection,
    handle: &ae_node::runtime::Handle,
    network: &ae_protocol::NetworkProfile,
    (a, b, mut old, mut bc): (Established, Established, Receiver, Receiver),
    token: ae_channels::cache::Token,
) {
    use ae_channels::codec::{Message, Rejected};
    use ae_node::channels::client::{Attachment, HistoryQuery};

    let channel = a.channel.id();
    let sender = b.channel.sender().unwrap().clone();
    let a = handle.start_channel_updates(a, Default::default()).unwrap();
    let b = handle.start_channel_updates(b, Default::default()).unwrap();
    let over = || {
        a.handle
            .update(
                vec![Update::Transfer {
                    from: payer().public_key(),
                    to: responder().public_key(),
                    amount: 3_000_000_000_000_000u64.into(),
                }]
                .into(),
                Block::Hash(Hash256::ZERO),
                deadline(),
            )
            .unwrap()
    };
    let contract = if let Rejection::DetachedContract { call, prior } = case {
        Some((
            contract_request(call, network, &a.handle, &b.handle, &mut old, &mut bc).await,
            prior,
        ))
    } else {
        None
    };
    if matches!(
        case,
        Rejection::Continuation | Rejection::DetachedContract { prior: true, .. }
    ) {
        assert!(matches!(
            over().wait(deadline()).await,
            Err(service::CommandError::Round(_))
        ));
    }
    drop(old);
    within(async {
        while a.handle.status().connected {
            tokio::task::yield_now().await;
        }
    })
    .await;
    if let Rejection::Detached { metadata } = case {
        detached_transfer(&a.handle, metadata).await;
    } else if let Some((request, metadata)) = contract {
        detached_contract(&a.handle, request, metadata).await;
    }
    let (attachment, mut ac) = Attachment::new().unwrap();
    a.handle
        .reconnect_client(attachment, token, deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    assert!(matches!(
        &ac.recv(deadline()).await.unwrap().message.info,
        Payload::FsmUp(_)
    ));
    if let Rejection::DetachedContract { call, prior } = case {
        let round = if call { 2u64 } else { 1 };
        let service::Reply::History(log) = a
            .handle
            .history(HistoryQuery::new(3, None, None).unwrap(), deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap()
        else {
            panic!("history")
        };
        let history: Vec<_> = log
            .entries()
            .iter()
            .map(|l| (l.entry.operation.as_str(), l.entry.tag.as_str()))
            .collect();
        assert_eq!(
            history,
            [("rpt", "info"), ("rcv", "unknown"), ("disconnect", "error")]
        );
        open(&a.handle, round).await;
        if prior {
            assert_eq!(
                ac.recv(deadline()).await.unwrap().message.info,
                Payload::Conflict {
                    channel,
                    round: round.into(),
                    code: 3
                }
            );
            open(&a.handle, round).await;
        }
        return continuation_timeout(a, b, ac).await;
    }
    sender
        .try_send(
            &Message::UpdateError(Rejected {
                channel_id: &channel,
                round: 1.into(),
                error_code: 42.into(),
            }),
            deadline(),
        )
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(
        ac.recv(deadline()).await.unwrap().message.info,
        Payload::Conflict {
            channel,
            round: 1.into(),
            code: 3
        }
    );
    open(&a.handle, 1).await;
    let service::Reply::History(log) = a
        .handle
        .history(HistoryQuery::new(6, None, None).unwrap(), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap()
    else {
        panic!("history")
    };
    let rows: Vec<_> = log
        .entries()
        .iter()
        .map(|l| (l.entry.operation.as_str(), l.entry.tag.as_str()))
        .collect();
    assert_eq!(
        rows,
        [
            ("snd", "undefined"),
            ("rpt", "conflict"),
            ("drop", "update_error"),
            ("rpt", "info"),
            ("rcv", "unknown"),
            ("disconnect", "error")
        ]
    );

    // Repeat the rejection, then commit a valid transfer before the timer.
    assert!(matches!(
        over().wait(deadline()).await,
        Err(service::CommandError::Round(_))
    ));
    a.handle
        .update(transfer(), Block::Hash(Hash256::ZERO), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let request = signing(&mut ac, Tag::Update).await;
    inbox::transfer(network, &a.handle, &b.handle, &mut ac, &mut bc, request).await;
    continuation_timeout(a, b, ac).await;
}

async fn continuation_timeout(mut a: service::Running, mut b: service::Running, mut ac: Receiver) {
    b.handle
        .handoff(deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let peer = b.finish(deadline()).await.unwrap().into_handoff().unwrap();
    assert_eq!(
        ac.recv(deadline()).await.unwrap().message.info,
        Payload::Info("timeout".into())
    );
    assert!(
        matches!(a.finish(deadline()).await, Err(service::Error::EventTimeout(s)) if s=="open")
    );
    peer.session.shutdown().await;
}
