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

const RECONNECT_BYTES: usize = 512;
const UP_BYTES: usize = 256 + "info".len() + 32;

async fn disconnected_with_history(room: usize, info: bool) -> Session {
    use ae_channels::codec;
    let mut policy = Policy {
        log_keep: 300,
        ..Default::default()
    };
    policy.flags.set("info", info).unwrap();
    let (mut session, receiver) = Session::new(policy, Some(token(7))).unwrap();
    session.set_channel([42; 32]).unwrap();

    // Fill the byte limit with shared, bounded peer entries while leaving
    // plenty of slots in the count window. Include the monitored disconnect.
    let size = 1 << 16;
    let data = vec![0; size];
    let message = |len| {
        codec::Message::Error(codec::Data {
            channel_id: &[42; 32],
            data: &data[..len],
        })
    };
    session.log_dropped_peer(&message(0)).unwrap();
    let overhead = session.log.pop_oldest().unwrap().bytes;
    session.log_dropped_peer(&message(size - overhead)).unwrap();
    let row = session.log.iter().next().unwrap().clone();
    assert_eq!(row.bytes, size);
    for _ in 1..BYTES / size - 1 {
        session.log.add(row.clone());
    }
    session
        .log_dropped_peer(&message(size - overhead - 256 - room))
        .unwrap();
    drop(receiver);
    tokio::time::timeout_at(deadline(), session.monitor().closed())
        .await
        .unwrap();
    session.observe_client_down(true);
    assert_eq!(session.client_id(), None);
    assert_eq!(
        session.log.iter().map(|e| e.bytes).sum::<usize>(),
        BYTES - room
    );
    session
}

async fn rejoin(phase: &str, info: bool, room: usize) {
    let mut session = disconnected_with_history(room, info).await;
    let before = session.log.iter().count();
    let (attachment, mut receiver) = Attachment::new().unwrap();
    let client = attachment.id();
    session
        .reattach(phase, None, attachment, token(7), deadline())
        .await
        .unwrap();
    assert_eq!(session.client_id(), Some(client));
    let history = session.history(300, None, None);
    let required = RECONNECT_BYTES + usize::from(info) * UP_BYTES;
    let removed = usize::from(room < required);
    assert_eq!(history.len(), before + 1 + usize::from(info) - removed);
    assert!(history.iter().map(|e| e.bytes).sum::<usize>() <= BYTES);
    let received = &history[usize::from(info)].entry;
    assert_eq!(received.operation, "rcv");
    assert_eq!(received.tag, "unknown");
    assert!(
        matches!(received.value.as_ref(), HistoryValue::ClientReconnect(request) if request.client == client)
    );
    assert_eq!(history[usize::from(info) + 1].entry.operation, "disconnect");
    if info {
        let report = receiver.recv(deadline()).await.unwrap().message;
        assert_eq!(report.tag, "info");
        assert_eq!(report.channel, Some([42; 32]));
        assert!(matches!(report.info, Payload::FsmUp(_)));
        assert!(Arc::ptr_eq(
            history[0].entry.value.as_report().unwrap(),
            &report
        ));
    }
    assert!(receiver.0.try_recv().is_err());
    assert_eq!(session.bytes.available_permits(), BYTES);
}

#[tokio::test]
async fn reconnect_full_window_delivers_one_fsm_up_after_disconnect() {
    rejoin("open", true, 0).await;
}

#[tokio::test]
async fn reconnect_one_byte_short_keeps_request_and_report() {
    rejoin("channel_closing", true, RECONNECT_BYTES + UP_BYTES - 1).await;
}

#[tokio::test]
async fn reconnect_exact_fit_preserves_the_entire_history() {
    rejoin("open", true, RECONNECT_BYTES + UP_BYTES).await;
    rejoin("channel_closing", false, RECONNECT_BYTES).await;
}

#[tokio::test]
async fn reconnect_muted_info_needs_just_the_request_entry() {
    rejoin("open", false, 0).await;
}

#[tokio::test(start_paused = true)]
async fn reconnect_expired_delivery_keeps_only_the_received_request_until_retry() {
    retry_delivery(false).await;
    retry_delivery(true).await;
}

async fn retry_delivery(stall_mailbox: bool) {
    let mut session = disconnected_with_history(RECONNECT_BYTES, true).await;
    let before = session.log.iter().count();
    let (attachment, mut receiver) = Attachment::new().unwrap();
    let slots = stall_mailbox.then(|| {
        (0..MAILBOX)
            .map(|_| attachment.sender.clone().try_reserve_owned().unwrap())
            .collect::<Vec<_>>()
    });
    let credit = (!stall_mailbox).then(|| {
        session
            .bytes
            .clone()
            .try_acquire_many_owned(BYTES as u32)
            .unwrap()
    });
    let at = Instant::now() + Duration::from_millis(20);
    assert!(matches!(
        session
            .reattach("open", None, attachment.clone(), token(7), at)
            .await,
        Err(Error::Timeout)
    ));
    assert_eq!(session.client_id(), None);
    assert_eq!(session.log.iter().count(), before + 1);
    assert_eq!(session.log.iter().next().unwrap().entry.operation, "rcv");
    assert!(receiver.0.try_recv().is_err());
    drop((slots, credit));
    assert_eq!(session.bytes.available_permits(), BYTES);
    assert_eq!(attachment.sender.capacity(), MAILBOX);
    session
        .reattach("open", None, attachment, token(7), deadline())
        .await
        .unwrap();
    assert_eq!(session.client_id(), Some(receiver.id()));
    let reports = session.history(300, Some(&["rpt".into()]), None);
    assert_eq!(reports.len(), 1);
    assert_eq!(session.history(300, Some(&["rcv".into()]), None).len(), 2);
    let report = receiver.recv(deadline()).await.unwrap().message;
    assert!(Arc::ptr_eq(
        reports[0].entry.value.as_report().unwrap(),
        &report
    ));
    assert!(receiver.0.try_recv().is_err());
}

#[tokio::test]
async fn funding_exit_queue_preserves_normal_slot_and_byte_limits() {
    let mut policy = Policy::default();
    policy.flags.set("debug", true).unwrap();
    let (mut session, mut receiver) = Session::new_funding(policy, token(7)).unwrap();
    let credits = session.bytes.clone();
    assert_eq!(session.sender.capacity(), MAILBOX);
    for n in 0..MAILBOX {
        assert!(
            session
                .report("info", Payload::Info(n.to_string()), None, deadline())
                .await
                .unwrap()
        );
    }
    let short = || Instant::now() + Duration::from_millis(20);
    assert!(matches!(
        session
            .report("info", Payload::Info("ordinary".into()), None, short())
            .await,
        Err(Error::Timeout)
    ));
    let held = credits
        .clone()
        .acquire_many_owned(credits.available_permits() as u32)
        .await
        .unwrap();
    session.release_exit_slots();
    session.release_exit_slots();
    assert_eq!(session.sender.capacity(), 3);
    assert!(matches!(
        session
            .report("info", Payload::Info("timeout".into()), None, short())
            .await,
        Err(Error::Timeout)
    ));
    assert_eq!(session.sender.capacity(), 3);
    drop(held);
    session.log_closed_timeout(Some("awaiting_locked")).unwrap();
    assert!(
        session
            .report("info", Payload::Info("timeout".into()), None, deadline())
            .await
            .unwrap()
    );
    let reason = ExitReason::Atom("normal".into());
    session.terminate(reason.clone(), deadline()).await.unwrap();
    for n in 0..MAILBOX {
        assert_eq!(
            receiver.recv(deadline()).await.unwrap().message.info,
            Payload::Info(n.to_string())
        );
    }
    assert_eq!(
        receiver.recv(deadline()).await.unwrap().message.info,
        Payload::Info("timeout".into())
    );
    assert_eq!(
        receiver.recv(deadline()).await.unwrap().message.info,
        Payload::Died(reason)
    );
    assert!(matches!(
        &receiver.recv(deadline()).await.unwrap().message.info,
        Payload::Log(_)
    ));
    assert!(matches!(
        receiver.recv(deadline()).await,
        Err(Error::Closed)
    ));
    assert_eq!(credits.available_permits(), BYTES);
}

#[tokio::test]
async fn funding_exit_queue_handoff_releases_original_sender_on_client_replacement() {
    let (mut session, mut old) = Session::new_funding(Policy::default(), token(7)).unwrap();
    session.set_channel([42; 32]).unwrap();
    session.disconnect();
    let (attachment, mut current) = Attachment::new().unwrap();
    session
        .reattach("open", None, attachment, token(7), deadline())
        .await
        .unwrap();
    assert!(matches!(old.recv(deadline()).await, Err(Error::Closed)));
    assert!(matches!(
        &current.recv(deadline()).await.unwrap().message.info,
        Payload::FsmUp(_)
    ));
    assert_eq!(session.sender.capacity(), MAILBOX);
    session.release_exit_slots();
    assert_eq!(session.sender.capacity(), MAILBOX);
}
