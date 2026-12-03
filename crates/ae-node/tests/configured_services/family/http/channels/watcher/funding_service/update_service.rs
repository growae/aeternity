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
    let channel = a.funding.exchange().channel().unwrap();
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
    let channel = a.funding.exchange().channel().unwrap();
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
