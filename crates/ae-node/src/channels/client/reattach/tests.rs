use super::*;
use serde_json::{Value, json};
use std::time::Duration;
fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(5)
}
fn token(n: u8) -> cache::Token {
    let mut bytes = [0; 32];
    bytes[31] = n;
    cache::Token::from_bytes(bytes)
}
#[tokio::test]
async fn monitored_client_loss_counts_before_history_render_and_tracks_each_attachment() {
    for phase in ["open", "channel_closing"] {
        let (mut session, receiver) = Session::new(Policy::default(), Some(token(7))).unwrap();
        let first = receiver.id();
        session.set_channel([42; 32]).unwrap();
        session
            .report("info", Payload::Info("open".into()), None, deadline())
            .await
            .unwrap();
        drop(receiver);
        tokio::time::timeout_at(deadline(), session.monitor().closed())
            .await
            .unwrap();
        session.observe_client_down(true);
        // A subsequent dispatcher can observe the same closed transport.
        session.observe_client_down(true);
        assert_eq!(session.client_id(), None);
        assert_eq!(session.history(10, None, None).len(), 2);
        // The original window selects and counts entries before the JSON-RPC
        // formatter discards the opaque monitor notification.
        for (params, visible) in [
            (json!({"n":1}), false),
            (json!({"n":2}), true),
            (json!({"n":1,"type":["rpt"]}), true),
            (json!({"n":1,"tag":["error"]}), false),
        ] {
            let query = HistoryQuery::from_params(&params).unwrap();
            let snapshot = session.history_snapshot(&query).unwrap();
            let mut rendered: Value =
                serde_json::from_slice(&snapshot.json(4096).unwrap()).unwrap();
            if visible {
                assert!(
                    rendered[0]
                        .as_object_mut()
                        .unwrap()
                        .remove("time")
                        .is_some()
                );
                assert_eq!(
                    rendered,
                    json!([{"info":{"event":"ba_b3BlbqPd6OU="},"tag":"info","type":"report"}])
                );
            } else {
                assert_eq!(rendered, json!([]));
                let [down] = snapshot.entries() else {
                    panic!("one client DOWN")
                };
                assert_eq!(down.entry.operation, "disconnect");
                assert_eq!(down.entry.tag, "error");
            }
        }
        let (attachment, mut next) = Attachment::new().unwrap();
        let second = next.id();
        session
            .reattach(phase, None, attachment, token(7), deadline())
            .await
            .unwrap();
        assert!(matches!(
            next.recv(deadline()).await.unwrap().message.info,
            Payload::FsmUp(_)
        ));
        drop(next);
        session.observe_client_down(true);
        let losses = session.history(10, Some(&["disconnect".into()]), None);
        assert_eq!(losses.len(), 2);
        for (entry, id) in losses.iter().zip([second, first]) {
            assert_eq!(
                entry.entry.value.as_ref(),
                &HistoryValue::Event(Event::ClientDisconnected(id))
            );
        }
    }
}

#[tokio::test]
async fn native_reattachment_authentication_precedence_reports_and_history_match_all_phases() {
    let rows: Vec<Value> = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/erlang_channel_client_reattach.json"
    ))
    .unwrap();
    assert_eq!(rows.len(), 272);
    for row in rows {
        let connected = row["connected"].as_bool().unwrap();
        let valid = row["valid"].as_bool().unwrap();
        let cached = row["source"] == "cached";
        let info = row["info"].as_bool().unwrap();
        let mut policy = Policy::default();
        policy.flags.set("info", info).unwrap();
        let (mut session, _old) = Session::new(policy, (!cached).then(|| token(7))).unwrap();
        let old_id = session.client_id().unwrap();
        if cached {
            let mut channel = [0; 32];
            channel[31] = 9;
            session.set_channel(channel).unwrap();
        }
        if !connected {
            session.disconnect();
        }
        let (attachment, mut receiver) = Attachment::new().unwrap();
        let id = attachment.id();
        let calls = AtomicU64::new(0);
        let result = session
            .reattach_with(
                row["phase"].as_str().unwrap(),
                attachment,
                token(if valid { 7 } else { 8 }),
                deadline(),
                |provided| {
                    let calls = &calls;
                    async move {
                        calls.fetch_add(1, Ordering::Relaxed);
                        Ok(provided.matches(&token(7)))
                    }
                },
            )
            .await;
        let reply = match result {
            Ok(()) => "ok",
            Err(Error::NotReady) => "not_ready",
            Err(Error::Authentication) => "invalid_fsm_id",
            Err(Error::ExistingClient(actual)) => {
                assert_eq!(actual, old_id);
                "existing_client"
            }
            e => panic!("{e:?}"),
        };
        assert_eq!(reply, row["reply"], "{row}");
        assert_eq!(calls.load(Ordering::Relaxed), row["auth_calls"]);
        assert_eq!(session.connected, row["after_connected"]);
        assert_eq!(session.client_id() == Some(id), row["attached"]);
        let received = receiver.0.try_recv();
        if row["sent"].as_array().unwrap().is_empty() {
            assert!(received.is_err());
        } else {
            let report = received.unwrap();
            assert_eq!(report.message.tag, "info");
            let Payload::FsmUp(got) = &report.message.info else {
                panic!()
            };
            assert!(got.matches(&token(7)));
            assert_eq!(report.message.channel.is_some(), cached);
        }
        let history:Vec<_>=session.history(64,None,None).into_iter().map(|e|json!({"operation":e.entry.operation,"tag":e.entry.tag,"kind":match e.entry.value.as_ref(){HistoryValue::ClientReconnect(_)=>"reconnect",HistoryValue::Report(r)if matches!(r.info,Payload::FsmUp(_))=>"fsm_up",_=>"other"}})).collect();
        assert_eq!(json!(history), row["history"], "{row}");
        let snapshot = session
            .history_snapshot(&super::super::HistoryQuery::new(64, None, None).unwrap())
            .unwrap();
        assert_eq!(
            match snapshot.json(1 << 20) {
                Ok(_) => "ok",
                Err(HistoryFormatError::NativeCase) => "case_clause",
                e => panic!("{e:?}"),
            },
            row["json_history"]
        );
    }
}
#[tokio::test]
async fn cancelled_and_expired_reattachment_delivery_keeps_candidate_retryable_and_token_unchanged()
{
    for cancel in [true, false] {
        let (mut session, _old) = Session::new(Policy::default(), Some(token(7))).unwrap();
        session.disconnect();
        let (attachment, mut receiver) = Attachment::new().unwrap();
        let id = attachment.id();
        let credit = session
            .bytes
            .clone()
            .acquire_many_owned(BYTES as u32)
            .await
            .unwrap();
        if cancel {
            assert!(
                tokio::time::timeout(
                    Duration::from_millis(5),
                    session.reattach("open", None, attachment.clone(), token(7), deadline())
                )
                .await
                .is_err()
            );
        } else {
            assert!(matches!(
                session
                    .reattach(
                        "open",
                        None,
                        attachment.clone(),
                        token(7),
                        Instant::now() + Duration::from_millis(5)
                    )
                    .await,
                Err(Error::Timeout)
            ));
        }
        assert_eq!(session.client_id(), None);
        assert!(receiver.0.try_recv().is_err());
        assert!(session.token.as_ref().unwrap().matches(&token(7)));
        assert_eq!(session.history(64, None, None).len(), 1);
        drop(credit);
        session
            .reattach("open", None, attachment, token(7), deadline())
            .await
            .unwrap();
        assert_eq!(session.client_id(), Some(id));
        assert!(matches!(
            receiver.recv(deadline()).await.unwrap().message.info,
            Payload::FsmUp(_)
        ));
        assert_eq!(session.history(64, Some(&["rcv".into()]), None).len(), 2);
        assert_eq!(session.history(64, Some(&["rpt".into()]), None).len(), 1);
    }
}
#[tokio::test]
async fn closed_reattachment_endpoint_is_logged_then_observed_without_leaking_report_credit() {
    let (mut session, _old) = Session::new(Policy::default(), Some(token(7))).unwrap();
    session.disconnect();
    let (attachment, receiver) = Attachment::new().unwrap();
    let id = attachment.id();
    drop(receiver);
    session
        .reattach("open", None, attachment, token(7), deadline())
        .await
        .unwrap();
    assert_eq!(session.client_id(), Some(id));
    assert!(!session.connected());
    tokio::time::timeout_at(deadline(), session.monitor().closed())
        .await
        .unwrap();
    assert_eq!(session.bytes.available_permits(), BYTES);
    assert_eq!(session.history(64, None, None).len(), 2);
}
