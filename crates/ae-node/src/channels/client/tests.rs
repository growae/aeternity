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

#[tokio::test]
async fn restart_reports_the_role_phase_and_tracks_the_next_closing_entry() {
    use ae_channels::noise::Role;
    // aesc_fsm awaiting_reestablish and reestablish_init after force progress.
    // A cold responder enters open until a new channel event changes its phase.
    for (role, closing, phase) in [
        (Role::Initiator, false, "open"),
        (Role::Initiator, true, "closing"),
        (Role::Responder, true, "open"),
        (Role::Responder, false, "open"),
    ] {
        for enabled in [true, false] {
            let mut policy = Policy::default();
            policy.flags.set("info", enabled).unwrap();
            let (mut session, mut rx) = Session::new(policy, None).unwrap();
            // A lost delivery opportunity must keep both the old round
            // and the initial phase pending for the retry.
            session.force_progress_reported(3.into()).unwrap();
            assert!(matches!(
                session.restart_phase(role, closing, Instant::now()).await,
                Err(Error::Timeout)
            ));
            assert_eq!(session.reported_closing, None);
            assert_eq!(session.last_round, Some(3.into()));
            session
                .restart_phase(role, closing, deadline())
                .await
                .unwrap();
            if enabled {
                assert_eq!(
                    rx.recv(deadline()).await.unwrap().message.info,
                    Payload::Info(phase.into())
                );
            }
            assert_eq!(
                session.last_round,
                (role == Role::Initiator).then(|| 3.into())
            );
            assert!(rx.0.try_recv().is_err());

            // Disabled info still changes the marker. Enabling it later
            // must not duplicate a phase that the FSM already entered.
            session.policy.flags.set("info", true).unwrap();
            assert_eq!(
                session.entry_report(true),
                (phase == "open").then_some("closing")
            );
            session.enter_phase(true, deadline()).await.unwrap();
            session.enter_phase(true, deadline()).await.unwrap();
            if phase == "open" {
                assert_eq!(
                    rx.recv(deadline()).await.unwrap().message.info,
                    Payload::Info("closing".into())
                );
            }
            assert!(rx.0.try_recv().is_err());
            session.enter_phase(false, deadline()).await.unwrap();
            assert_eq!(
                rx.recv(deadline()).await.unwrap().message.info,
                Payload::Info("open".into())
            );
            assert!(rx.0.try_recv().is_err());
        }
    }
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

#[tokio::test(start_paused = true)]
async fn closing_peer_shutdown_replaces_only_a_dispatched_update_after_successful_staging() {
    let data: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../ae-channels/tests/fixtures/erlang_channel_mutual_prepare.json"
    ))
    .unwrap();
    // Round-two off-chain request sent before the watcher's solo close.
    let old = SignedTransaction::<Transaction>::decode(
        &hex::decode(concat!(
            "f84d0b01c0b848f8463902a10600000000000000000000000000000000000000",
            "0000000000000000000000000902a00000000000000000000000000000000000",
            "000000000000000000000000000007",
        ))
        .unwrap(),
    )
    .unwrap();
    let key = |n| {
        let mut k = [0; 32];
        k[31] = n;
        k
    };
    let mut offers = 0;
    for case in data["cases"].as_array().unwrap() {
        if case["protocol"].as_u64().unwrap() < 4
            || case["state"] != "normal"
            || case["option"] != "default"
        {
            continue;
        }
        let raw = hex::decode(case["result"]["signed"].as_str().unwrap()).unwrap();
        let tx = SignedTransaction::<Transaction>::decode(&raw).unwrap();
        let reply = Request::new(Tag::ShutdownAck, &tx, &[], key(4)).unwrap();
        let account = AccountPublicKey(key(if case["account"] == 1 { 2 } else { 1 }));
        offers += 1;
        for (tag, source, transaction) in [
            (Tag::Update, Source::Unsigned, &old),
            (Tag::UpdateAck, Source::Signed, &old),
            // An identical proposal after the close is a new callback,
            // with a new acknowledgment even if all the bytes match.
            (Tag::ShutdownAck, Source::Signed, &tx),
        ] {
            let previous = Request::new(tag, transaction, &[], key(4)).unwrap();
            for (connected, info) in [(true, true), (true, false), (false, true), (false, false)] {
                let mut policy = Policy::default();
                policy.flags.set("info", info).unwrap();
                let (mut session, mut receiver) = Session::new(policy, None).unwrap();
                session.set_channel(key(9)).unwrap();
                session
                    .stage_signing(previous.clone(), source, key(0), account, false)
                    .unwrap();
                assert!(session.deliver_signature_request(deadline()).await.unwrap());
                assert_eq!(
                    receiver.recv(deadline()).await.unwrap().message.info,
                    Payload::Sign(previous.clone())
                );
                // Model an earlier request. With info reports off, two identical
                // shutdown acknowledgments in one microsecond are adjacent and
                // aesc_window:add_new would keep only the first history entry.
                if tag == Tag::ShutdownAck && !info {
                    let mut earlier = session.log.pop().unwrap();
                    earlier.entry.timestamp = (0, 0, 0);
                    session.log.add(earlier);
                }
                let accept = |s: &mut Session| {
                    s.stage_signing(reply.clone(), Source::Signed, key(0), account, false)
                };
                // No closing transition has interrupted the active request yet.
                assert!(matches!(accept(&mut session), Err(Error::Pending)));
                session.enter_phase(true, deadline()).await.unwrap();
                session
                    .report_transition("info", Payload::Info("shutdown".into()), deadline())
                    .await
                    .unwrap();
                if info {
                    for name in ["closing", "shutdown"] {
                        assert_eq!(
                            receiver.recv(deadline()).await.unwrap().message.info,
                            Payload::Info(name.into())
                        );
                    }
                }
                let before = session.log.clone();
                assert!(matches!(
                    session.stage_signing(reply.clone(), Source::Signed, key(5), account, false),
                    Err(Error::Pending)
                ));
                assert!(matches!(
                    session.stage_signing(
                        reply.clone(),
                        Source::Signed,
                        key(0),
                        AccountPublicKey(key(7)),
                        false
                    ),
                    Err(Error::Pending)
                ));
                if !connected {
                    session.disconnect();
                    assert!(matches!(
                        accept(&mut session),
                        Err(Error::Signing(signing::Error::ClientDisconnected))
                    ));
                    assert!(Arc::ptr_eq(session.signing_request().unwrap(), &previous));
                    assert!(session.log.iter().eq(before.iter()));
                    assert!(receiver.0.try_recv().is_err());
                    continue;
                }
                accept(&mut session).unwrap();
                assert!(matches!(
                    session.finish_signing(&previous),
                    Err(Error::Binding)
                ));
                assert!(Arc::ptr_eq(session.signing_request().unwrap(), &reply));
                let held = session
                    .bytes
                    .clone()
                    .try_acquire_many_owned(BYTES as u32)
                    .unwrap();
                assert!(matches!(
                    session.deliver_signature_request(deadline()).await,
                    Err(Error::Timeout)
                ));
                drop(held);
                assert!(session.deliver_signature_request(deadline()).await.unwrap());
                assert!(!session.deliver_signature_request(deadline()).await.unwrap());
                assert_eq!(
                    receiver.recv(deadline()).await.unwrap().message.info,
                    Payload::Sign(reply.clone())
                );
                assert!(receiver.0.try_recv().is_err());
                // The replacement is itself a dispatched shutdown_ack in closing.
                // A repeated attempt cannot replace it without a new interruption.
                assert!(matches!(accept(&mut session), Err(Error::Pending)));
                assert!(Arc::ptr_eq(session.signing_request().unwrap(), &reply));
                let requests = session.history(10, Some(&["req".into()]), Some(&["sign".into()]));
                assert_eq!(requests.len(), 2);
                for (row, request) in requests.iter().zip([&reply, &previous]) {
                    assert_eq!(
                        row.entry.value.as_report().unwrap().info,
                        Payload::Sign(request.clone())
                    );
                }
                if tag == Tag::ShutdownAck {
                    // Reentering closing interrupts signing again, even though
                    // the status has not changed and no new notice is sent.
                    session.enter_phase(true, deadline()).await.unwrap();
                    assert!(receiver.0.try_recv().is_err());
                    let next = Request::new(Tag::ShutdownAck, &tx, &[], key(4)).unwrap();
                    session
                        .stage_signing(next.clone(), Source::Signed, key(0), account, false)
                        .unwrap();
                    assert!(matches!(
                        session.finish_signing(&reply),
                        Err(Error::Binding)
                    ));
                    assert!(session.deliver_signature_request(deadline()).await.unwrap());
                    assert_eq!(
                        receiver.recv(deadline()).await.unwrap().message.info,
                        Payload::Sign(next.clone())
                    );
                    session.finish_signing(&next).unwrap();
                } else {
                    session.finish_signing(&reply).unwrap();
                }
            }
        }
    }
    assert_eq!(offers, 10);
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
async fn muted_reports_skip_payload_admission_without_consuming_history_or_delivery_credits() {
    let mut policy = Policy::default();
    for tag in ["message", "update", "on_chain_tx", "leave"] {
        policy.flags.set(tag, false).unwrap();
    }
    let (mut session, mut receiver) = Session::new(policy, None).unwrap();
    session
        .report("info", Payload::Info("open".into()), None, deadline())
        .await
        .unwrap();
    let original = session.log.clone();
    let permits = session.bytes.available_permits();
    let data: Arc<[u8]> = vec![0; MESSAGE + 1].into();
    let message = Payload::Message {
        from: [1; 32].as_slice().into(),
        to: [2; 32].as_slice().into(),
        info: data.clone(),
    };
    let update = Payload::Signed(data.clone());
    let on_chain = Payload::OnChain {
        transaction: data,
        transaction_type: "channel_deposit_tx".into(),
        info: "deposit_signed".into(),
    };
    for enabled in [false, true] {
        for tag in ["message", "update", "on_chain_tx", "leave"] {
            session.policy.flags.set(tag, enabled).unwrap();
        }
        let results = [
            session
                .report("message", message.clone(), None, deadline())
                .await,
            session
                .report_transition("update", update.clone(), deadline())
                .await,
            session
                .transient_report("on_chain_tx", on_chain.clone(), deadline())
                .await,
            session
                .report_transition_with_notice(
                    "leave",
                    Payload::Signed([1].as_slice().into()),
                    Some("x".repeat(1025)),
                    deadline(),
                )
                .await,
        ];
        for result in results {
            if enabled {
                assert!(matches!(result, Err(Error::Capacity)), "{result:?}");
            } else {
                assert!(matches!(result, Ok(false)), "{result:?}");
            }
        }
        assert!(original.iter().eq(session.log.iter()));
        assert_eq!(session.bytes.available_permits(), permits);
    }
    assert_eq!(
        receiver.recv(deadline()).await.unwrap().message.info,
        Payload::Info("open".into())
    );
    assert!(receiver.0.try_recv().is_err());
    assert_eq!(session.bytes.available_permits(), BYTES);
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

fn full_history(reports: &mut Session) {
    reports.change_log_keep(64).unwrap();
    reports.log_close_error(&"x".repeat(MESSAGE - 256)).unwrap();
    let row = reports.log.iter().next().unwrap().clone();
    for _ in 1..BYTES / MESSAGE {
        reports.log.add(row.clone());
    }
    assert_eq!(reports.log.iter().map(|r| r.bytes).sum::<usize>(), BYTES);
}

mod recovered_update {
    use super::*;
    use crate::channels::supervision::tests::{Node, deadline};

    fn states() -> (Arc<State>, Arc<State>, cache::Id) {
        let data: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../ae-execution/tests/fixtures/erlang_channel_recovery.json"
        ))
        .unwrap();
        let row = &data["vms"][0];
        let decode = |s: &serde_json::Value| {
            Arc::new(
                State::deserialize(
                    &hex::decode(s.as_str().unwrap()).unwrap(),
                    Default::default(),
                    Default::default(),
                )
                .unwrap(),
            )
        };
        let saved = decode(&row["before"]);
        let live = decode(&row["result"]["state"]);
        let channel =
            ae_execution::channels::channel_key(saved.latest_signed().unwrap().1).unwrap();
        assert_ne!(
            saved.latest_signed().unwrap().0,
            live.latest_signed().unwrap().0
        );
        (
            saved,
            live,
            cache::Id {
                channel,
                account: AccountPublicKey([1; 32]),
            },
        )
    }

    async fn cache_state(node: &Node, id: cache::Id, state: Arc<State>) -> cache::Lease {
        node.handle
            .cache_channel(
                id,
                state,
                cache::Options::new(),
                cache::Token::from_bytes([1; 32]),
                deadline(),
            )
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn phase_and_signed_state_are_delivered_once_even_with_full_history() {
        let node = Node::start().await;
        let (saved, live, id) = states();
        let owner = cache_state(&node, id, saved.clone()).await;
        for closing in [false, true] {
            let (mut reports, mut rx) =
                Session::restored(&owner, Policy::default(), &cache::Options::new()).unwrap();
            full_history(&mut reports);
            if closing {
                reports.reestablished_phase(true, deadline()).await.unwrap();
                reports
                    .report_live_update(&owner, saved.clone(), live.clone(), deadline())
                    .await
                    .unwrap();
            } else {
                reports.open(&owner, deadline()).await.unwrap();
            }
            let state = if closing { &live } else { &saved };
            assert_eq!(
                rx.recv(deadline()).await.unwrap().message.info,
                Payload::Info(if closing { "closing" } else { "open" }.into())
            );
            let update = rx.recv(deadline()).await.unwrap().message;
            assert_eq!(
                update.info,
                signed_payload(state.latest_signed().unwrap().1).unwrap()
            );
            assert!(Arc::ptr_eq(
                &owner.fetch(deadline()).await.unwrap().state,
                state
            ));
            reports.report_update(&owner, deadline()).await.unwrap();
            assert!(rx.0.try_recv().is_err());
            let rows = reports.history(64, None, None);
            assert_eq!(rows.len(), BYTES / MESSAGE + 1);
            assert!(Arc::ptr_eq(
                rows[0].entry.value.as_report().unwrap(),
                &update
            ));
            assert_eq!(rows[1].entry.tag, "info");
            assert!(rows.iter().map(|r| r.bytes).sum::<usize>() <= BYTES);
        }
        drop(owner);
        node.stop().await;
    }

    #[tokio::test]
    async fn reported_round_preserves_the_previous_cache_base() {
        let node = Node::start().await;
        let (saved, live, id) = states();
        let owner = cache_state(&node, id, saved.clone()).await;
        let (mut reports, mut rx) =
            Session::restored(&owner, Policy::default(), &cache::Options::new()).unwrap();
        reports
            .force_progress_reported(live.latest_signed().unwrap().0)
            .unwrap();
        assert!(
            !reports
                .publish_live_update(&owner, saved.clone(), live.clone(), deadline())
                .await
                .unwrap()
        );
        assert!(rx.0.try_recv().is_err());
        assert!(Arc::ptr_eq(
            &owner.fetch(deadline()).await.unwrap().state,
            &saved
        ));
        reports.force_update_report();
        assert!(
            reports
                .publish_live_update(&owner, saved, live.clone(), deadline())
                .await
                .unwrap()
        );
        assert_eq!(
            rx.recv(deadline()).await.unwrap().message.info,
            signed_payload(live.latest_signed().unwrap().1).unwrap()
        );
        assert!(Arc::ptr_eq(
            &owner.fetch(deadline()).await.unwrap().state,
            &live
        ));
        assert!(rx.0.try_recv().is_err());
        drop(owner);
        node.stop().await;
    }

    #[tokio::test]
    async fn blocked_live_delivery_preserves_full_history_and_cache_until_retry() {
        let node = Node::start().await;
        let (saved, live, id) = states();
        let owner = cache_state(&node, id, saved.clone()).await;
        let (mut reports, mut rx) =
            Session::restored(&owner, Policy::default(), &cache::Options::new()).unwrap();
        full_history(&mut reports);
        let credit = reports
            .bytes
            .clone()
            .acquire_many_owned(BYTES as u32)
            .await
            .unwrap();
        let result = reports
            .report_live_update(
                &owner,
                saved.clone(),
                live.clone(),
                Instant::now() + Duration::from_millis(25),
            )
            .await;
        assert!(matches!(result, Err(Error::Timeout)), "{result:?}");
        assert!(Arc::ptr_eq(
            &owner.fetch(deadline()).await.unwrap().state,
            &saved
        ));
        assert_eq!(reports.log.iter().map(|r| r.bytes).sum::<usize>(), BYTES);
        assert!(reports.last_round.is_none());
        assert!(rx.0.try_recv().is_err());
        drop(credit);
        for _ in 0..2 {
            reports
                .report_live_update(&owner, saved.clone(), live.clone(), deadline())
                .await
                .unwrap();
        }
        assert!(Arc::ptr_eq(
            &owner.fetch(deadline()).await.unwrap().state,
            &live
        ));
        let update = rx.recv(deadline()).await.unwrap().message;
        assert_eq!(
            update.info,
            signed_payload(live.latest_signed().unwrap().1).unwrap()
        );
        assert!(rx.0.try_recv().is_err());
        assert_eq!(reports.history(64, Some(&["rpt".into()]), None).len(), 1);
        drop(owner);
        node.stop().await;
    }

    #[tokio::test]
    async fn matching_cache_id_does_not_transfer_an_update_between_owners() {
        let a = Node::start().await;
        let b = Node::start().await;
        let (saved, live, id) = states();
        let owner = cache_state(&a, id, saved.clone()).await;
        let other = cache_state(&b, id, live.clone()).await;
        for pending in [false, true] {
            let (mut reports, mut rx) =
                Session::restored(&owner, Policy::default(), &cache::Options::new()).unwrap();
            if pending {
                let credit = reports
                    .bytes
                    .clone()
                    .acquire_many_owned(BYTES as u32)
                    .await
                    .unwrap();
                let limit = Instant::now() + Duration::from_millis(50);
                assert!(matches!(
                    reports.report_update(&owner, limit).await,
                    Err(Error::Timeout)
                ));
                assert!(reports.update.is_some());
                drop(credit);
            }
            let result = reports.report_update(&other, deadline()).await;
            assert!(matches!(result, Err(Error::Binding)), "{result:?}");
            assert_eq!(reports.update.is_some(), pending);
            assert!(reports.last_round.is_none());
            assert!(reports.log.is_empty());
            assert!(rx.0.try_recv().is_err());
            reports.report_update(&owner, deadline()).await.unwrap();
            assert_eq!(
                rx.recv(deadline()).await.unwrap().message.info,
                signed_payload(saved.latest_signed().unwrap().1).unwrap()
            );
            assert!(rx.0.try_recv().is_err());
            let untouched = other.fetch(deadline()).await.unwrap();
            assert!(Arc::ptr_eq(&untouched.state, &live));
            assert!(untouched.options.is_empty());
        }
        drop((owner, other));
        a.stop().await;
        b.stop().await;
    }

    #[tokio::test]
    async fn different_signed_channel_is_rejected_before_delivery() {
        let node = Node::start().await;
        let (saved, _, mut id) = states();
        id.channel[0] ^= 1;
        let owner = cache_state(&node, id, saved).await;
        let (mut reports, mut rx) =
            Session::restored(&owner, Policy::default(), &cache::Options::new()).unwrap();
        let result = reports.report_update(&owner, deadline()).await;
        assert!(matches!(result, Err(Error::Binding)), "{result:?}");
        assert!(reports.update.is_none() && reports.last_round.is_none());
        assert!(reports.log.is_empty());
        assert!(rx.0.try_recv().is_err());
        drop(owner);
        node.stop().await;
    }
}

mod transient {
    use super::*;

    fn filled() -> (Session, Receiver) {
        let (mut session, receiver) = Session::new(Policy::default(), None).unwrap();
        session.set_channel([42; 32]).unwrap();
        full_history(&mut session);
        (session, receiver)
    }

    #[tokio::test]
    async fn funding_peer_loss_obeys_flags_and_connectivity_with_full_history() {
        for connected in [true, false] {
            for enabled in [true, false] {
                let (mut session, mut receiver) = filled();
                let before = session.log.clone();
                if !connected {
                    session.disconnect();
                }
                session.policy.flags.set("info", enabled).unwrap();
                let notice = Payload::Info("peer_disconnected".into());
                let sent = session
                    .transient_report("info", notice.clone(), deadline())
                    .await
                    .unwrap();
                assert_eq!(sent, enabled && connected);
                if sent {
                    let entry = receiver.recv(deadline()).await.unwrap();
                    assert_eq!(entry.message.channel, Some([42; 32]));
                    assert_eq!(entry.message.tag, "info");
                    assert_eq!(entry.message.info, notice);
                }
                assert!(receiver.0.try_recv().is_err());
                assert!(before.iter().eq(session.log.iter()));
                assert_eq!(session.bytes.available_permits(), BYTES);
            }
        }
    }

    #[tokio::test]
    async fn force_disputes_do_not_need_a_history_slot_or_evict_older_reports() {
        let (mut session, mut receiver) = filled();
        let before = session.log.clone();
        let native: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../ae-channels/tests/fixtures/erlang_channel_chain_events.json"
        ))
        .unwrap();
        let mut seen = [false; 2];
        for row in native["force"].as_array().unwrap() {
            for message in row["result"]["messages"].as_array().unwrap() {
                let info = &message["report"]["info"];
                let Some(name) = info["info"].as_str() else {
                    continue;
                };
                let index = match name {
                    "can_snapshot" => 0,
                    "can_slash" => 1,
                    _ => continue,
                };
                if seen[index] {
                    continue;
                }
                let signed = SignedTransaction::<Transaction>::decode(
                    &hex::decode(info["tx"].as_str().unwrap()).unwrap(),
                )
                .unwrap();
                let payload = onchain_payload(&signed, name).unwrap();
                assert!(
                    session
                        .transient_report("on_chain_tx", payload.clone(), deadline())
                        .await
                        .unwrap()
                );
                let report = receiver.recv(deadline()).await.unwrap();
                assert_eq!(report.message.tag, "on_chain_tx");
                assert_eq!(report.message.info, payload);
                assert!(before.iter().eq(session.log.iter()));
                seen[index] = true;
            }
        }
        assert_eq!(seen, [true, true]);
        assert!(receiver.0.try_recv().is_err());
    }

    #[tokio::test]
    async fn timeout_then_retry_still_enforces_mailbox_and_message_limits() {
        let (mut session, mut receiver) = filled();
        let before = session.log.clone();
        let notice = Payload::Info("peer_disconnected".into());
        let credits = session
            .bytes
            .clone()
            .acquire_many_owned(BYTES as u32)
            .await
            .unwrap();
        let short = Instant::now() + Duration::from_millis(20);
        let blocked = session
            .transient_report("info", notice.clone(), short)
            .await;
        assert!(matches!(blocked, Err(Error::Timeout)), "{blocked:?}");
        assert!(before.iter().eq(session.log.iter()));
        assert!(receiver.0.try_recv().is_err());
        drop(credits);
        assert!(matches!(
            session
                .report("info", notice.clone(), None, deadline())
                .await,
            Err(Error::Capacity)
        ));
        assert!(matches!(
            session
                .transient_report("info", Payload::Info("x".repeat(MESSAGE)), deadline())
                .await,
            Err(Error::Capacity)
        ));
        assert!(
            session
                .transient_report("info", notice.clone(), deadline())
                .await
                .unwrap()
        );
        assert_eq!(
            receiver.recv(deadline()).await.unwrap().message.info,
            notice
        );
        assert!(receiver.0.try_recv().is_err());
        assert!(before.iter().eq(session.log.iter()));
        assert_eq!(session.bytes.available_permits(), BYTES);
    }
}

async fn lose_target<T>(
    work: impl std::future::Future<Output = Result<T, Error>>,
    rx: Receiver,
    credits: &Semaphore,
) -> T {
    tokio::pin!(work);
    tokio::select! {
        biased;
        _=&mut work=>panic!("work finished before client loss"),
        _=std::future::ready(())=>(),
    }
    assert_eq!(credits.available_permits(), 0);
    drop(rx);
    let value = tokio::select! {
        biased;
        result=&mut work=>result.unwrap(),
        _=std::future::ready(())=>panic!("closed client still waits on retained report bytes"),
    };
    assert_eq!(credits.available_permits(), 1);
    value
}

fn held_reports(session: &Session) -> (Arc<Semaphore>, OwnedSemaphorePermit) {
    let bytes = session.bytes.clone();
    let held = bytes
        .clone()
        .try_acquire_many_owned((BYTES - 1) as u32)
        .unwrap();
    (bytes, held)
}

#[tokio::test]
async fn restored_client_drop_keeps_one_report_and_the_original_monitor() {
    let (mut session, rx) = Session::new(Policy::default(), None).unwrap();
    let id = rx.id();
    let (bytes, held) = held_reports(&session);
    let work = session.report("info", Payload::Info("timeout".into()), None, deadline());
    assert!(!lose_target(work, rx, &bytes).await);
    assert_eq!(session.client_id(), Some(id));
    assert!(!session.connected());
    assert_eq!(session.history(10, None, None).len(), 1);
    session.observe_client_down(true);
    session.observe_client_down(true);
    assert_eq!(
        session
            .history(10, Some(&["disconnect".into()]), None)
            .len(),
        1
    );
    drop(held);
    assert_eq!(bytes.available_permits(), BYTES);
}

#[tokio::test]
async fn restored_client_drop_wakes_terminal_death_and_snapshot_independently() {
    for info in [true, false] {
        let mut policy = Policy::default();
        policy.flags.set("debug", true).unwrap();
        policy.flags.set("info", info).unwrap();
        let (mut session, rx) = Session::new(policy, None).unwrap();
        session
            .log_closed_timeout(Some("reestablish_init"))
            .unwrap();
        let (bytes, held) = held_reports(&session);
        lose_target(
            session.terminate(ExitReason::Atom("normal".into()), deadline()),
            rx,
            &bytes,
        )
        .await;
        drop(held);
        assert_eq!(bytes.available_permits(), BYTES);
    }
}

#[tokio::test]
async fn restored_client_drop_wakes_only_the_intended_replacement() {
    let token = cache::Token::from_bytes([7; 32]);
    let (mut session, old) = Session::new(Policy::default(), Some(token.clone())).unwrap();
    session.disconnect();
    let (target, rx) = Attachment::new().unwrap();
    let id = target.id();
    let (bytes, held) = held_reports(&session);
    lose_target(
        session.reattach("reestablish_init", None, target, token, deadline()),
        rx,
        &bytes,
    )
    .await;
    assert_eq!(session.client_id(), Some(id));
    assert!(!session.connected());
    assert_eq!(session.history(10, None, None).len(), 2);
    drop((old, held));
    assert_eq!(bytes.available_permits(), BYTES);
}

#[tokio::test]
async fn restored_client_drop_finishes_a_pending_request_without_redirecting_it() {
    let (mut session, original) = Session::new(Policy::default(), None).unwrap();
    stage(&mut session, Source::Unsigned, false).unwrap();
    let (next, mut other) = Attachment::new().unwrap();
    session.sender = next.sender.clone();
    session.client_id = next.id();
    let (bytes, held) = held_reports(&session);
    assert!(
        !lose_target(
            session.deliver_signature_request(deadline()),
            original,
            &bytes
        )
        .await
    );
    assert!(!session.deliver_signature_request(deadline()).await.unwrap());
    assert!(session.signing.as_ref().unwrap().dispatched);
    assert_eq!(session.history(10, None, None).len(), 1);
    assert!(other.0.try_recv().is_err());
    drop(held);
    assert_eq!(bytes.available_permits(), BYTES);
}
