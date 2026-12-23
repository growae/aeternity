use super::*;

#[test]
fn owner_diagnostics_record_suppressed_reports_without_notification() {
    let control = crate::channels::recording::Control::new(None);
    let observer = control.observer("websocket");
    control.start(Default::default()).unwrap();
    let mut report = Report {
        kind: Kind::Report,
        tag: "debug".into(),
        info: client::Payload::Info("open".into()),
        notice: None,
        channel: None,
        fsm_id: None,
    };
    assert!(observed(&report, None, &observer).is_none());
    report.tag = "error".into();
    assert!(observed(&report, None, &observer).is_none());
    assert_eq!(control.status()["records"], 2);
    report.tag = "info".into();
    assert_eq!(
        observed(&report, None, &observer).unwrap()["method"],
        "channels.info"
    );
    assert_eq!(control.status()["records"], 4);
}

#[tokio::test]
async fn snapshot_and_assumed_depth_live_and_history_match_original_websocket_frames() {
    let cases: Vec<Value> = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/erlang_channel_depth_reports.json"
    )))
    .unwrap();
    assert_eq!(cases.len(), 16);
    let mut channel = [0; 32];
    channel[31] = 42;
    let mut snapshots = 0;
    for row in cases {
        let transaction = ae_types::Hash256(
            hex::decode(row["hash"].as_str().unwrap())
                .unwrap()
                .try_into()
                .unwrap(),
        );
        let (event, transaction_type, notice) = match row["watch"].as_str().unwrap() {
            "snapshot_solo" => {
                snapshots += 1;
                ("min_depth_achieved", "channel_snapshot_solo_tx", None)
            }
            "deposit" => (
                "minimum_depth_achieved",
                "channel_deposit_tx",
                Some("already_assumed".into()),
            ),
            _ => panic!("unexpected watch"),
        };
        let (mut session, mut receiver) = client::Session::new(Default::default(), None).unwrap();
        session.set_channel(channel).unwrap();
        let deadline = Instant::now() + Duration::from_secs(2);
        let info = client::Payload::MinimumDepth {
            event: event.into(),
            transaction_type: transaction_type.into(),
            transaction,
        };
        assert!(
            session
                .report("info", info, notice, deadline)
                .await
                .unwrap()
        );
        let report = receiver.recv(deadline).await.unwrap().message;
        let id = api::encode(ApiType::Channel, &report.channel.unwrap());
        let live = jsonrpc::notify(&message(&report).unwrap().unwrap(), Some(&id));
        assert_eq!(live, row["live"], "{}", row["hash"]);

        let snapshot = session
            .history_snapshot(&client::HistoryQuery::default())
            .unwrap();
        let mut history: Value = serde_json::from_slice(&snapshot.json(4096).unwrap()).unwrap();
        // Each original capture has its own wall clock.
        assert!(
            history[0]
                .as_object_mut()
                .unwrap()
                .remove("time")
                .unwrap()
                .is_string()
        );
        assert_eq!(history, row["history"], "{}", row["hash"]);
    }
    assert_eq!(snapshots, 15);
}

#[tokio::test]
async fn signed_funding_lock_failures_keep_the_reason_and_match_original_websocket_reports() {
    use crate::channels::client::{Direction, Event, ExitReason, HistoryValue, Payload};
    use ae_channels::{client::Policy, codec};

    let channel = [7; 32];
    let id = api::encode(ApiType::Channel, &channel);
    assert_eq!(id, "ch_46WPtSJH9Mc1rNbRaWo6k2v6Bm8dc1FuCFxS2n6gFo7M27Ucu");
    let notification = |event: &str| {
        json!({
            "jsonrpc":"2.0", "version":1, "method":"channels.info",
            "params":{"channel_id":id,"data":{"event":event}}
        })
    };

    for reason in ["temporary_channel_id_mismatch", "channel_id_mismatch"] {
        for mask in 0..8 {
            let (info, error, debug) = (mask & 1 != 0, mask & 2 != 0, mask & 4 != 0);
            let mut policy = Policy {
                log_keep: 64,
                ..Default::default()
            };
            for (tag, enabled) in [("info", info), ("error", error), ("debug", debug)] {
                policy.flags.set(tag, enabled).unwrap();
            }
            let token = crate::channels::cache::Token::generate().unwrap();
            let (mut session, mut receiver) = client::Session::new(policy, Some(token)).unwrap();
            session.set_channel(channel).unwrap();
            let deadline = Instant::now() + Duration::from_secs(3);
            let own = Payload::Info("own_funding_locked".into());
            let failure = Payload::Info(reason.into());
            let exit = ExitReason::Error(reason.into());
            // Recreate the report boundary after the local minimum depth event.
            session
                .report("info", own.clone(), None, deadline)
                .await
                .unwrap();
            let lock = session
                .prepare_peer(
                    Direction::Sent,
                    &codec::Message::FundingLocked {
                        temporary_channel_id: &[9; 32],
                        channel_id: &channel,
                    },
                )
                .unwrap();
            session.commit_history(lock);
            session.log_close_error(reason).unwrap();
            session
                .report("error", failure.clone(), None, deadline)
                .await
                .unwrap();
            session.terminate(exit.clone(), deadline).await.unwrap();

            let mut rendered = Vec::new();
            let mut tags = Vec::new();
            loop {
                let report = match receiver.recv(deadline).await {
                    Ok(received) => received.message,
                    Err(client::Error::Closed) => break,
                    Err(other) => panic!("unexpected receive error {other:?}"),
                };
                assert_eq!(report.channel, Some(channel));
                assert!(report.fsm_id.is_none());
                tags.push(report.tag.clone());
                match (report.tag.as_str(), &report.info) {
                    ("info", Payload::Info(_)) => assert_eq!(report.info, own),
                    ("info", Payload::Died(actual)) => assert_eq!(actual, &exit),
                    ("error", _) => assert_eq!(report.info, failure),
                    ("debug", Payload::Log(entries)) => {
                        let mut history = entries.iter();
                        if error {
                            let item = history.next().unwrap().entry.value.as_report().unwrap();
                            assert_eq!(item.tag, "error");
                            assert_eq!(item.info, failure);
                        }
                        let close = &history.next().unwrap().entry;
                        assert_eq!(close.operation, "evt");
                        assert_eq!(close.tag, "close");
                        assert_eq!(
                            close.value.as_ref(),
                            &HistoryValue::Event(Event::CloseError(reason.into()))
                        );
                        let sent = &history.next().unwrap().entry;
                        assert_eq!(sent.operation, "snd");
                        assert_eq!(sent.tag, "funding_locked");
                        if info {
                            let item = history.next().unwrap().entry.value.as_report().unwrap();
                            assert_eq!(item.info, own);
                        }
                        assert!(history.next().is_none());
                    }
                    other => panic!("unexpected report {other:?}"),
                }
                if let Some(msg) = message(&report).unwrap() {
                    rendered.push(jsonrpc::notify(&msg, Some(&id)));
                }
            }
            let mut expected = Vec::new();
            if info {
                expected.push("info");
            }
            if error {
                expected.push("error");
            }
            if info {
                expected.push("info");
            }
            if debug {
                expected.push("debug");
            }
            assert_eq!(tags, expected);
            if info {
                assert_eq!(
                    rendered,
                    [notification("own_funding_locked"), notification("died")]
                );
            } else {
                assert!(rendered.is_empty());
            }
        }
    }
}
