use super::*;
use ae_channels::signing::{Action, Request, Source, Tag};
use ae_types::AccountPublicKey;
use std::time::Duration;

#[tokio::test]
async fn opening_close_history_matches_original_peer_protocol_and_timeout_callbacks() {
    use ae_channels::opening::events::{State, Stop};
    use serde_json::{Value, json};
    let rows: Vec<Value> = serde_json::from_str(include_str!(
        "../../../../ae-channels/tests/fixtures/erlang_channel_opening_events.json"
    ))
    .unwrap();
    let mut checked = 0;
    for row in rows {
        if row["outcome"] != "stop" {
            continue;
        }
        let state = match row["state"].as_str().unwrap() {
            "awaiting_connect" => State::AwaitingConnect,
            "initialized" => State::Initialized,
            "awaiting_open" => State::AwaitingOpen,
            _ => unreachable!(),
        };
        let stop = match row["event"].as_str().unwrap() {
            "timeout" => Stop::Timeout,
            "peer_disconnect" => Stop::PeerDisconnected,
            "client_disconnect" => Stop::ClientDisconnected,
            _ => Stop::Protocol,
        };
        let (mut session, mut receiver) = Session::new(Policy::default(), None).unwrap();
        session.log_opening_stop(state, stop).unwrap();
        if stop == Stop::Timeout {
            session
                .report("info", Payload::Info("timeout".into()), None, deadline())
                .await
                .unwrap();
            assert_eq!(
                receiver.recv(deadline()).await.unwrap().message.info,
                Payload::Info("timeout".into())
            );
        }
        let history: Vec<_> = session
            .history(100, None, None)
            .into_iter()
            .map(|logged| {
                let entry = &logged.entry;
                let mut value = json!({"operation":entry.operation, "tag":entry.tag});
                match entry.value.as_ref() {
                    HistoryValue::Event(Event::CloseAtom(atom)) => {
                        value["reason"] = json!({"kind":"atom", "value":atom})
                    }
                    HistoryValue::Event(Event::CloseTimeout(state)) => {
                        value["reason"] = json!({"kind":"timeout", "state":state})
                    }
                    HistoryValue::Event(Event::PeerDisconnected) => (),
                    HistoryValue::Event(Event::ClientDisconnected(id)) => {
                        assert_eq!(*id, receiver.id());
                    }
                    HistoryValue::Report(report) => {
                        let Payload::Info(info) = &report.info else {
                            panic!("timeout info")
                        };
                        value["info"] = json!(info);
                    }
                    _ => panic!("unexpected opening log entry"),
                }
                value
            })
            .collect();
        assert_eq!(json!(history), row["history"], "{row}");
        checked += 1;
    }
    assert_eq!(checked, 23);
}

fn signing_request() -> Arc<Request> {
    let native: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../ae-channels/tests/fixtures/erlang_channel_client_signing.json"
    ))
    .unwrap();
    let raw = hex::decode(native["cases"][0]["signed"].as_str().unwrap()).unwrap();
    let signed = ae_execution::channels::state::Signed::decode(&raw).unwrap();
    Request::new(Tag::Create, &signed, &[], [4; 32]).unwrap()
}

#[tokio::test]
async fn recovery_reports_preserve_native_log_round_and_saved_marker() {
    let native: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../ae-execution/tests/fixtures/erlang_channel_recovery.json"
    ))
    .unwrap();
    let mut cases = 0;
    for group in ["plain", "vms"] {
        for row in native[group].as_array().unwrap() {
            let (mut session, mut receiver) = Session::new(Policy::default(), None).unwrap();
            let marker: [u8; 32] = hex::decode(row["result"]["last_change"].as_str().unwrap())
                .unwrap()
                .try_into()
                .unwrap();
            session.last_round = Some(1.into());
            session.last_change(Some(marker));
            for message in row["result"]["reports"].as_array().unwrap() {
                let info = &message["report"]["info"];
                let signed = SignedTransaction::<Transaction>::decode(
                    &hex::decode(info["tx"].as_str().unwrap()).unwrap(),
                )
                .unwrap();
                let payload = onchain_payload(&signed, info["info"].as_str().unwrap()).unwrap();
                session
                    .transient_report("on_chain_tx", payload.clone(), deadline())
                    .await
                    .unwrap();
                assert_eq!(
                    receiver.recv(deadline()).await.unwrap().message.info,
                    payload
                );
            }
            assert!(session.history(100, None, None).is_empty());
            assert!(row["result"]["log_tags"].as_array().unwrap().is_empty());
            assert_eq!(
                session.last_round,
                Some(row["result"]["last_reported"].as_u64().unwrap().into())
            );
            assert_eq!(session.recovery_marker(), Some(marker));
            cases += 1;
        }
    }
    assert_eq!(cases, 51);
}

#[tokio::test]
async fn native_chain_reports_and_transient_force_disputes_preserve_history() {
    let native: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../ae-channels/tests/fixtures/erlang_channel_chain_events.json"
    ))
    .unwrap();
    let (mut session, mut receiver) = Session::new(Policy::default(), None).unwrap();
    session
        .report("info", Payload::Info("existing".into()), None, deadline())
        .await
        .unwrap();
    drop(receiver.recv(deadline()).await.unwrap());
    let before = session
        .history(100, None, None)
        .into_iter()
        .cloned()
        .collect::<Vec<_>>();
    let mut count = 0;
    for group in ["ordinary", "force"] {
        for row in native[group].as_array().unwrap() {
            for message in row["result"]["messages"].as_array().unwrap() {
                let Some(report) = message.get("report") else {
                    continue;
                };
                if report["tag"] != "on_chain_tx" {
                    continue;
                }
                let info = &report["info"];
                let raw = hex::decode(info["tx"].as_str().unwrap()).unwrap();
                let signed = SignedTransaction::<Transaction>::decode(&raw).unwrap();
                let name = info["info"].as_str().unwrap();
                let payload = onchain_payload(&signed, name).unwrap();
                assert_eq!(
                    payload,
                    Payload::OnChain {
                        transaction: raw.into(),
                        transaction_type: info["type"].as_str().unwrap().into(),
                        info: name.into(),
                    }
                );
                if matches!(name, "can_snapshot" | "can_slash") {
                    assert!(row["result"]["log_tags"].as_array().unwrap().is_empty());
                    session
                        .transient_report("on_chain_tx", payload.clone(), deadline())
                        .await
                        .unwrap();
                    assert_eq!(
                        receiver.recv(deadline()).await.unwrap().message.info,
                        payload
                    );
                    assert_eq!(session.history(100, None, None).len(), before.len());
                    assert!(Arc::ptr_eq(
                        &session.history(100, None, None)[0].entry.value,
                        &before[0].entry.value
                    ));
                    count += 1;
                }
            }
        }
    }
    assert!(count > 0);
    session.force_progress_reported(3.into()).unwrap();
    assert_eq!(session.last_round, Some(3.into()));
}
fn stage(session: &mut Session, source: Source, present: bool) -> Result<(), Error> {
    session.stage_signing(
        signing_request(),
        source,
        [1; 32],
        AccountPublicKey([2; 32]),
        present,
    )
}

#[tokio::test]
async fn signing_bypasses_report_flags_and_defers_delivery_without_relogging() {
    let mut policy = Policy::default();
    for tag in core::TAGS {
        policy.flags.set(tag, false).unwrap();
    }
    let (mut session, mut receiver) = Session::new(policy, None).unwrap();
    session.set_channel([3; 32]).unwrap();
    stage(&mut session, Source::Unsigned, false).unwrap();
    assert!(receiver.0.try_recv().is_err());
    let log = session.history(10, Some(&["req".into()]), Some(&["sign".into()]));
    assert_eq!(log.len(), 1);
    let report = log[0].entry.value.as_report().unwrap();
    assert_eq!(report.kind, core::Kind::Sign);
    assert_eq!(report.channel, Some([3; 32]));
    assert!(report.fsm_id.is_none());
    assert!(matches!(
        stage(&mut session, Source::Unsigned, false),
        Err(Error::Pending)
    ));
    assert!(session.deliver_signature_request(deadline()).await.unwrap());
    let received = receiver.recv(deadline()).await.unwrap();
    assert_eq!(received.message.tag, "create_tx");
    assert_eq!(received.message.info, Payload::Sign(signing_request()));
    assert!(!session.deliver_signature_request(deadline()).await.unwrap());
    assert_eq!(session.history(10, None, None).len(), 1);
    assert!(receiver.0.try_recv().is_err());
}

#[tokio::test]
async fn signing_backpressure_cancellation_preserves_request_and_fifo_order() {
    let (mut session, mut receiver) = Session::new(Policy::default(), None).unwrap();
    for n in 0..MAILBOX {
        session
            .report("info", Payload::Info(n.to_string()), None, deadline())
            .await
            .unwrap();
    }
    stage(&mut session, Source::Unsigned, false).unwrap();
    let request = session.signing_request().unwrap().clone();
    assert!(
        tokio::time::timeout(
            Duration::from_millis(5),
            session.deliver_signature_request(deadline())
        )
        .await
        .is_err()
    );
    assert!(Arc::ptr_eq(session.signing_request().unwrap(), &request));
    assert!(!session.signing.as_ref().unwrap().dispatched);
    assert_eq!(session.history(100, Some(&["req".into()]), None).len(), 1);
    assert_eq!(
        receiver.recv(deadline()).await.unwrap().message.info,
        Payload::Info("0".into())
    );
    assert!(session.deliver_signature_request(deadline()).await.unwrap());
    for n in 1..MAILBOX {
        assert_eq!(
            receiver.recv(deadline()).await.unwrap().message.info,
            Payload::Info(n.to_string())
        );
    }
    assert_eq!(
        receiver.recv(deadline()).await.unwrap().message.kind,
        core::Kind::Sign
    );
    assert!(!session.deliver_signature_request(deadline()).await.unwrap());
}

#[tokio::test]
async fn deferred_signing_keeps_original_recipient_across_attachment_change() {
    let (mut session, mut original) = Session::new(Policy::default(), None).unwrap();
    stage(&mut session, Source::Unsigned, false).unwrap();
    session.disconnect();
    let (sender, mut replacement) = mpsc::channel(MAILBOX);
    session.sender = sender;
    session.connected = true;
    assert!(session.deliver_signature_request(deadline()).await.unwrap());
    assert_eq!(
        original.recv(deadline()).await.unwrap().message.kind,
        core::Kind::Sign
    );
    assert!(replacement.try_recv().is_err());
    let (mut dead, receiver) = Session::new(Policy::default(), None).unwrap();
    stage(&mut dead, Source::Unsigned, false).unwrap();
    drop(receiver);
    assert!(!dead.deliver_signature_request(deadline()).await.unwrap());
    assert_eq!(dead.signing.as_ref().unwrap().action, Action::Deliver);
    assert!(dead.signing.as_ref().unwrap().dispatched);
}

#[tokio::test]
async fn disconnected_signing_requires_presence_and_unsigned_requests_fail_first() {
    let (mut session, mut receiver) = Session::new(Policy::default(), None).unwrap();
    session.disconnect();
    for (source, present) in [(Source::Unsigned, true), (Source::Signed, false)] {
        assert!(matches!(
            stage(&mut session, source, present),
            Err(Error::Signing(signing::Error::ClientDisconnected))
        ));
        assert!(session.history(10, None, None).is_empty());
        assert!(session.signing_request().is_none());
    }
    stage(&mut session, Source::Signed, true).unwrap();
    assert_eq!(session.signing.as_ref().unwrap().action, Action::Automatic);
    assert!(!session.deliver_signature_request(deadline()).await.unwrap());
    assert!(receiver.0.try_recv().is_err());
    assert_eq!(session.history(10, None, None).len(), 1);
}
fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(5)
}
#[tokio::test]
async fn receiver_loss_during_blocked_report_keeps_disconnect_observable() {
    let (mut session, receiver) = Session::new(Policy::default(), None).unwrap();
    let id = session.client_id();
    for n in 0..MAILBOX {
        session
            .report("info", Payload::Info(n.to_string()), None, deadline())
            .await
            .unwrap();
    }
    let mut blocked =
        Box::pin(session.report("info", Payload::Info("blocked".into()), None, deadline()));
    tokio::select! {
        biased;
        result=blocked.as_mut()=>panic!("full report queue accepted work: {result:?}"),
        _=tokio::task::yield_now()=>(),
    }
    drop(receiver);
    assert!(!blocked.await.unwrap());
    assert!(!session.connected());
    assert_eq!(session.client_id(), id);
    tokio::time::timeout_at(deadline(), session.monitor().closed())
        .await
        .unwrap();
    assert_eq!(session.bytes.available_permits(), BYTES);
    session.disconnect();
    assert_eq!(session.client_id(), None);
}
#[tokio::test]
async fn report_delivery_bounds_cancellation_and_disconnected_history() {
    let token = cache::Token::from_bytes([9; 32]);
    let (mut session, mut receiver) = Session::new(Policy::default(), Some(token.clone())).unwrap();
    assert!(
        !session
            .report("debug", Payload::Info("ignored".into()), None, deadline())
            .await
            .unwrap()
    );
    assert!(session.history(10, None, None).is_empty());
    session.set_channel([3; 32]).unwrap();
    session
        .report(
            "info",
            Payload::Info("funding_signed".into()),
            None,
            deadline(),
        )
        .await
        .unwrap();
    let received = receiver.recv(deadline()).await.unwrap();
    assert!(received.message.fsm_id.as_ref().unwrap().matches(&token));
    drop(received);
    session.disconnect();
    assert!(
        !session
            .report("info", Payload::Info("offline".into()), None, deadline())
            .await
            .unwrap()
    );
    assert_eq!(session.history(10, None, None).len(), 2);
    assert!(matches!(
        receiver
            .recv(Instant::now() + Duration::from_millis(5))
            .await,
        Err(Error::Timeout)
    ));
    let (mut session, mut receiver) = Session::new(Policy::default(), None).unwrap();
    for n in 0..32 {
        session
            .report("info", Payload::Info(n.to_string()), None, deadline())
            .await
            .unwrap();
    }
    let before = session.history(100, None, None).len();
    assert!(
        tokio::time::timeout(
            Duration::from_millis(5),
            session.report("info", Payload::Info("cancelled".into()), None, deadline())
        )
        .await
        .is_err()
    );
    assert_eq!(session.history(100, None, None).len(), before);
    drop(receiver.recv(deadline()).await.unwrap());
    session
        .report("info", Payload::Info("retry".into()), None, deadline())
        .await
        .unwrap();
    for _ in 0..31 {
        drop(receiver.recv(deadline()).await.unwrap());
    }
    assert_eq!(
        receiver.recv(deadline()).await.unwrap().message.info,
        Payload::Info("retry".into())
    );
    let before = session.history(100, None, None).len();
    session.change_log_keep(0).unwrap();
    assert_eq!(session.history(100, None, None).len(), before);
    drop(receiver);
    assert!(
        !session
            .report(
                "info",
                Payload::Info("dead receiver".into()),
                None,
                deadline()
            )
            .await
            .unwrap()
    );
    assert!(!session.connected());
    assert_eq!(session.history(0, None, None).len(), 1);
    assert!(
        session
            .history(10, None, Some(&["update".into()]))
            .is_empty()
    );
}
