use super::*;

#[tokio::test]
async fn funding_close_survives_full_history() {
    let deadline = Instant::now() + std::time::Duration::from_secs(5);
    for reason in [
        "protocol_error",
        "invalid_funding",
        "invalid_funding_ack",
        "bad_state_hash",
        "not_create_tx",
    ] {
        for (info, debug) in [(true, true), (false, true), (true, false), (false, false)] {
            let mut policy = Policy {
                log_keep: 1024,
                ..Default::default()
            };
            policy.flags.set("info", info).unwrap();
            policy.flags.set("debug", debug).unwrap();
            let (mut session, mut receiver) = Session::new(policy, None).unwrap();
            // Before funding binds a channel ID, an outgoing message owns
            // two account IDs, its data and 256 bytes of accounting overhead.
            // Alternate payloads so a shared timestamp cannot coalesce adjacent rows.
            let data: [Arc<[u8]>; 2] = [0, 1].map(|n| vec![n; 32768 - 320].into());
            for i in 0..BYTES / 32768 {
                let row = session
                    .prepare_unbound_message(
                        Arc::from([1; 32]),
                        Arc::from([2; 32]),
                        data[i % 2].clone(),
                    )
                    .unwrap();
                session.commit_history(row);
            }
            assert_eq!(session.log.iter().map(|r| r.bytes).sum::<usize>(), BYTES);
            let before: Vec<_> = session.log.iter().cloned().collect();
            session.log_close_atom(reason).unwrap();
            let notice = matches!(reason, "bad_state_hash" | "not_create_tx");
            if notice {
                assert_eq!(
                    session
                        .report_transition("info", Payload::Info(reason.into()), deadline)
                        .await
                        .unwrap(),
                    info
                );
            }
            let expected: Vec<_> = session.log.iter().cloned().collect();
            let offset = usize::from(notice && info);
            let close = &expected[offset].entry;
            assert_eq!(
                (close.operation.as_str(), close.tag.as_str()),
                ("evt", "close")
            );
            assert_eq!(
                close.value.as_ref(),
                &HistoryValue::Event(Event::CloseAtom(reason.into()))
            );
            assert_eq!(&expected[offset + 1..], &before[..before.len() - 1]);
            let exit = ExitReason::Atom(if notice { "normal" } else { reason }.into());
            session.terminate(exit.clone(), deadline).await.unwrap();
            if info {
                if notice {
                    let sent = receiver.recv(deadline).await.unwrap().message;
                    assert_eq!(sent.info, Payload::Info(reason.into()));
                    assert!(Arc::ptr_eq(
                        expected[0].entry.value.as_report().unwrap(),
                        &sent
                    ));
                }
                assert_eq!(
                    receiver.recv(deadline).await.unwrap().message.info,
                    Payload::Died(exit)
                );
            }
            if debug {
                let sent = receiver.recv(deadline).await.unwrap().message;
                let Payload::Log(snapshot) = &sent.info else {
                    panic!("expected final log")
                };
                assert_eq!(snapshot.as_ref(), expected.as_slice());
            }
            assert!(matches!(receiver.recv(deadline).await, Err(Error::Closed)));
        }
    }
}

#[tokio::test]
async fn protocol_error_logs_before_optional_terminal_reports() {
    let deadline = Instant::now() + std::time::Duration::from_secs(3);
    for (info, debug) in [(true, true), (true, false), (false, true), (false, false)] {
        let mut policy = Policy {
            log_keep: 4,
            ..Default::default()
        };
        policy.flags.set("info", info).unwrap();
        policy.flags.set("debug", debug).unwrap();
        let (mut session, mut receiver) = Session::new(policy, None).unwrap();
        // Fill the history budget. Only its oldest entry needs to go.
        for (i, bytes) in [(0, 2048), (1, BYTES - 2048)] {
            session.log.add(Logged {
                entry: Entry {
                    operation: "evt".into(),
                    tag: "close".into(),
                    timestamp: (1, 0, i),
                    value: Arc::new(HistoryValue::Event(Event::CloseAtom(format!("old-{i}")))),
                },
                bytes,
            });
        }
        session.log_protocol_error().unwrap();
        let expected: Vec<_> = session.log.iter().cloned().collect();
        assert_eq!(expected.len(), 2);
        for (row, reason) in expected.iter().zip(["protocol_error", "old-1"]) {
            assert_eq!(
                (row.entry.operation.as_str(), row.entry.tag.as_str()),
                ("evt", "close")
            );
            assert_eq!(
                row.entry.value.as_ref(),
                &HistoryValue::Event(Event::CloseAtom(reason.into()))
            );
        }
        let reason = ExitReason::Atom("protocol_error".into());
        session.terminate(reason.clone(), deadline).await.unwrap();
        if info {
            assert_eq!(
                receiver.recv(deadline).await.unwrap().message.info,
                Payload::Died(reason)
            );
        }
        if debug {
            let report = receiver.recv(deadline).await.unwrap().message;
            let Payload::Log(log) = &report.info else {
                panic!("missing history")
            };
            assert_eq!(log.as_ref(), expected.as_slice());
        }
        assert!(matches!(receiver.recv(deadline).await, Err(Error::Closed)));
    }
}

#[tokio::test]
async fn closed_timers_keep_the_newest_history_and_deliver_terminal_reports_at_capacity() {
    let deadline = Instant::now() + std::time::Duration::from_secs(3);
    for state in [
        None,
        Some("open"),
        Some("awaiting_leave_ack"),
        Some("channel_closing"),
        Some("channel_closed"),
    ] {
        let mut policy = Policy {
            log_keep: 4,
            ..Default::default()
        };
        policy.flags.set("debug", true).unwrap();
        let (mut session, mut receiver) = Session::new(policy, None).unwrap();
        // Fill both lists using synthetic byte weights. The oldest row is the
        // only one that needs to go to admit all terminal messages.
        for i in 0..5 {
            session.log.add(Logged {
                entry: Entry {
                    operation: "evt".into(),
                    tag: "close".into(),
                    timestamp: (1, 0, i),
                    value: Arc::new(HistoryValue::Event(Event::CloseAtom(format!("old-{i}")))),
                },
                bytes: if i == 0 { 2048 } else { (BYTES - 2048) / 4 },
            });
        }
        session.log_closed_timeout(state).unwrap();
        if state.is_some() {
            session
                .report("info", Payload::Info("timeout".into()), None, deadline)
                .await
                .unwrap();
        }
        let reason = ExitReason::Atom(if state.is_some() { "normal" } else { "timeout" }.into());
        session.terminate(reason.clone(), deadline).await.unwrap();
        if state.is_some() {
            assert_eq!(
                receiver.recv(deadline).await.unwrap().message.info,
                Payload::Info("timeout".into())
            );
        }
        assert_eq!(
            receiver.recv(deadline).await.unwrap().message.info,
            Payload::Died(reason)
        );
        let snapshot = receiver.recv(deadline).await.unwrap();
        let Payload::Log(entries) = &snapshot.message.info else {
            panic!("terminal log")
        };
        let mut rows = entries.iter().map(|logged| logged.entry.value.as_ref());
        if state.is_some() {
            assert!(rows.next().unwrap().as_report().is_some());
        }
        let event = match state {
            Some(state) => Event::CloseTimeout(state.into()),
            None => Event::CloseAtom("timeout".into()),
        };
        assert_eq!(rows.next(), Some(&HistoryValue::Event(event)));
        for i in (1..5).rev() {
            assert_eq!(
                rows.next(),
                Some(&HistoryValue::Event(Event::CloseAtom(format!("old-{i}"))))
            );
        }
        assert!(rows.next().is_none());
        assert!(matches!(receiver.recv(deadline).await, Err(Error::Closed)));
    }
}

#[tokio::test]
async fn open_timeout_preserves_history_at_capacity_when_info_is_disabled() {
    let deadline = Instant::now() + std::time::Duration::from_secs(3);
    let mut policy = Policy {
        log_keep: 4,
        ..Default::default()
    };
    policy.flags.set("info", false).unwrap();
    policy.flags.set("debug", true).unwrap();
    let (mut session, mut receiver) = Session::new(policy, None).unwrap();
    // Only the close event needs space in the history.
    let prior = Logged {
        entry: Entry {
            operation: "evt".into(),
            tag: "close".into(),
            timestamp: (1, 0, 0),
            value: Arc::new(HistoryValue::Event(Event::CloseAtom("prior".into()))),
        },
        bytes: BYTES - 640,
    };
    session.log.add(prior.clone());
    session.log_closed_timeout(Some("open")).unwrap();
    assert!(
        !session
            .report("info", Payload::Info("timeout".into()), None, deadline)
            .await
            .unwrap()
    );
    session
        .terminate(ExitReason::Atom("normal".into()), deadline)
        .await
        .unwrap();
    let snapshot = receiver.recv(deadline).await.unwrap();
    let Payload::Log(entries) = &snapshot.message.info else {
        panic!("terminal history")
    };
    assert_eq!(entries.len(), 2);
    assert_eq!(
        entries[0].entry.value.as_ref(),
        &HistoryValue::Event(Event::CloseTimeout("open".into()))
    );
    assert_eq!(entries[1], prior);
    assert!(matches!(receiver.recv(deadline).await, Err(Error::Closed)));
}

#[test]
fn client_down_preserves_the_monitor_and_terminal_close_at_history_capacity() {
    for may_disconnect in [false, true] {
        let required = if may_disconnect { 256 } else { 256 + 320 };
        for room in [0, required - 1, required] {
            let (mut session, receiver) = Session::new(Policy::default(), None).unwrap();
            session.change_log_keep(8).unwrap();
            let id = receiver.id();
            for (tag, bytes) in [("oldest", 1024), ("prior", BYTES - 1024 - room)] {
                session.log.add(Logged {
                    entry: Entry {
                        operation: "evt".into(),
                        tag: tag.into(),
                        timestamp: (1, 0, 0),
                        value: Arc::new(HistoryValue::Event(Event::PeerDisconnected)),
                    },
                    bytes,
                });
            }
            drop(receiver);
            session.observe_client_down(may_disconnect);
            let rows = session.history(10, None, None);
            let down = usize::from(!may_disconnect);
            assert_eq!(rows.len(), down + 2 + usize::from(room == required));
            assert_eq!(rows[down].entry.operation, "disconnect");
            assert_eq!(rows[down].entry.tag, "error");
            assert_eq!(
                rows[down].entry.value.as_ref(),
                &HistoryValue::Event(Event::ClientDisconnected(id))
            );
            if !may_disconnect {
                assert_eq!(rows[0].entry.operation, "evt");
                assert_eq!(rows[0].entry.tag, "close");
                assert_eq!(
                    rows[0].entry.value.as_ref(),
                    &HistoryValue::Event(Event::CloseAtom("client_disconnected".into()))
                );
            }
            assert_eq!(rows[down + 1].entry.tag, "prior");
            if room == required {
                assert_eq!(rows[down + 2].entry.tag, "oldest");
            }
            assert_eq!(
                rows.iter().map(|row| row.bytes).sum::<usize>(),
                BYTES - room + required - 1024 * usize::from(room < required)
            );
            assert_eq!(session.client_id(), (!may_disconnect).then_some(id));
        }
    }
}

#[test]
fn abort_error_history_preserves_native_integer_and_binary_codes() {
    let rows: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/channel_abort_history.json"
    ))
    .unwrap();
    let rows = rows.as_array().unwrap();
    assert_eq!(rows.len(), 16);
    for row in rows {
        let code = if let Some(n) = row["code"].as_u64() {
            signing::abort::Code::Integer(n as u16)
        } else {
            signing::abort::Code::Binary(
                hex::decode(row["code"]["binary"].as_str().unwrap())
                    .unwrap()
                    .into(),
            )
        };
        let logged = Logged {
            bytes: 512,
            entry: Entry {
                operation: "snd".into(),
                tag: row["tag"].as_str().unwrap().into(),
                timestamp: (1700, 1, 1),
                value: Arc::new(HistoryValue::AbortError {
                    channel: hex::decode(row["channel"].as_str().unwrap())
                        .unwrap()
                        .try_into()
                        .unwrap(),
                    round: row["round"].as_i64().unwrap().into(),
                    code,
                }),
            },
        };
        assert_eq!(
            json::entry(&logged, &mut (64 << 20)).unwrap().unwrap(),
            row["expected"]
        );
        assert!(matches!(
            json::entry(&logged, &mut 0),
            Err(json::FormatError::Capacity)
        ));
    }
}

#[tokio::test]
async fn peer_and_event_history_remains_distinct_from_client_reports() {
    let (mut session, mut receiver) = Session::new(Policy::default(), None).unwrap();
    session.policy.flags.set("info", false).unwrap();
    let deadline = Instant::now() + std::time::Duration::from_secs(1);
    assert!(
        !session
            .report("info", Payload::Info("disabled".into()), None, deadline)
            .await
            .unwrap()
    );
    let raw = vec![7; 512];
    let message = codec::Message::ChannelReestablishAck(codec::Reestablish {
        chain_hash: &[1; 32],
        channel_id: &[2; 32],
        tx: &raw,
    });
    let encoded = message.encode(Default::default()).unwrap();
    let prepared = session.prepare_peer(Direction::Sent, &message).unwrap();
    assert!(session.history(100, None, None).is_empty());
    session.commit_history(prepared);
    let prepared = session.prepare_peer(Direction::Received, &message).unwrap();
    session.commit_history(prepared);
    drop(raw);
    session.log_close_error("chain_hash_mismatch").unwrap();
    session
        .report(
            "error",
            Payload::Info("chain_hash_mismatch".into()),
            None,
            deadline,
        )
        .await
        .unwrap();
    let delivered = receiver.recv(deadline).await.unwrap();
    assert_eq!(delivered.message.tag, "error");
    assert!(receiver.0.try_recv().is_err());
    let log = session.history(100, None, None);
    assert_eq!(
        log.iter()
            .map(|l| (l.entry.operation.as_str(), l.entry.tag.as_str()))
            .collect::<Vec<_>>(),
        [
            ("rpt", "error"),
            ("evt", "close"),
            ("rcv", "channel_reest_ack"),
            ("snd", "channel_reest_ack")
        ]
    );
    assert!(Arc::ptr_eq(
        log[0].entry.value.as_report().unwrap(),
        &delivered.message
    ));
    assert_eq!(
        *log[1].entry.value,
        HistoryValue::Event(Event::CloseError("chain_hash_mismatch".into()))
    );
    for entry in &log[2..] {
        let HistoryValue::Peer(peer) = entry.entry.value.as_ref() else {
            panic!("peer history");
        };
        assert_eq!(peer.encoded().unwrap(), encoded);
        assert!(
            matches!(peer.message().unwrap(), codec::Message::ChannelReestablishAck(m) if m.tx == vec![7;512])
        );
        assert!(entry.entry.value.as_report().is_none());
    }
    assert_eq!(
        session
            .history(
                -1,
                Some(&["snd".into(), "rcv".into()]),
                Some(&["channel_reest_ack".into()])
            )
            .len(),
        1
    );
    assert!(
        session
            .history(
                100,
                Some(&["rpt".into()]),
                Some(&["channel_reest_ack".into()])
            )
            .is_empty()
    );
}

#[tokio::test]
async fn rejected_or_abandoned_history_preparation_has_no_side_effects() {
    let (mut session, mut receiver) = Session::new(
        Policy {
            log_keep: 64,
            ..Default::default()
        },
        None,
    )
    .unwrap();
    let message = codec::Message::Leave {
        channel_id: &[3; 32],
    };
    drop(session.prepare_peer(Direction::Sent, &message).unwrap());
    assert!(session.history(100, None, None).is_empty());
    let huge = vec![0; MESSAGE];
    let oversized = codec::Message::ChannelReestablish(codec::Reestablish {
        chain_hash: &[1; 32],
        channel_id: &[2; 32],
        tx: &huge,
    });
    assert!(matches!(
        session.prepare_peer(Direction::Received, &oversized),
        Err(Error::Codec(codec::Error::ResourceLimit))
    ));
    assert!(session.history(100, None, None).is_empty());
    for i in 0..BYTES / MESSAGE {
        let reason = char::from(b'a' + i as u8).to_string().repeat(MESSAGE - 256);
        session.log_close_error(&reason).unwrap();
    }
    let before = session
        .history(100, None, None)
        .into_iter()
        .cloned()
        .collect::<Vec<_>>();
    assert!(matches!(
        session.prepare_peer(Direction::Sent, &message),
        Err(Error::Capacity)
    ));
    assert!(matches!(
        session.log_close_error("overflow"),
        Err(Error::Capacity)
    ));
    let deadline = Instant::now() + std::time::Duration::from_secs(1);
    assert!(matches!(
        session
            .report("info", Payload::Info("overflow".into()), None, deadline)
            .await,
        Err(Error::Capacity)
    ));
    assert_eq!(
        session.history(100, None, None),
        before.iter().collect::<Vec<_>>()
    );
    assert!(receiver.0.try_recv().is_err());
}

#[tokio::test]
async fn peer_loss_preserves_original_policy_callback_history_and_formatter_results() {
    use ae_channels::{
        lifecycle::{Disconnect, disconnected},
        noise::Role,
    };
    use serde_json::{Value, json};
    let rows: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/erlang_channel_peer_loss.json"
    ))
    .unwrap();
    let rows = rows.as_array().unwrap();
    assert_eq!(rows.len(), 32);
    let deadline = Instant::now() + std::time::Duration::from_secs(5);
    for row in rows {
        let role = match row["role"].as_str().unwrap() {
            "initiator" => Role::Initiator,
            "responder" => Role::Responder,
            _ => unreachable!(),
        };
        let action = disconnected(
            row["state"] == "channel_closing",
            role,
            row["keep"].as_bool().unwrap(),
            row["may"].as_bool().unwrap(),
        );
        assert_eq!(
            row["action"],
            match action {
                Disconnect::Stop => "stop",
                Disconnect::Keep => "keep",
                Disconnect::Reestablish => "reestablish",
            }
        );
        let (mut session, mut receiver) = Session::new(Policy::default(), None).unwrap();
        session.set_channel([42; 32]).unwrap();
        session
            .report("info", Payload::Info("open".into()), None, deadline)
            .await
            .unwrap();
        receiver.recv(deadline).await.unwrap();
        let info = row["info"].as_bool().unwrap();
        session.policy.flags.set("info", info).unwrap();
        session.observe_peer_down(action);
        if action == Disconnect::Reestablish {
            assert_eq!(
                session
                    .report(
                        "info",
                        Payload::Info("peer_disconnected".into()),
                        None,
                        deadline
                    )
                    .await
                    .unwrap(),
                info
            );
            if info {
                assert_eq!(
                    receiver.recv(deadline).await.unwrap().message.info,
                    Payload::Info("peer_disconnected".into())
                );
            }
        }
        let history = session.history(10, None, None);
        let entries = history
            .iter()
            .map(|h| [h.entry.operation.as_str(), h.entry.tag.as_str()])
            .collect::<Vec<_>>();
        assert_eq!(json!(entries), row["entries"]);
        if action == Disconnect::Stop {
            assert_eq!(
                history[0].entry.value.as_ref(),
                &HistoryValue::Event(Event::CloseAtom("disconnect".into()))
            );
            assert_eq!(
                history[1].entry.value.as_ref(),
                &HistoryValue::Event(Event::PeerDisconnected)
            );
            continue;
        }
        // Request ids receive the default "ok" when the native formatter
        // cannot match the disconnect atom and the handler returns no_reply.
        let frames = row["frames"].as_array().unwrap();
        assert_eq!(frames.len(), 6);
        for (params, expected) in [
            json!({}),
            json!({"n":1}),
            json!({"n":2}),
            json!({"type":["rpt"]}),
            json!({"type":["rcv"]}),
            json!({"tag":["info"]}),
        ]
        .iter()
        .zip(frames)
        {
            let snapshot = session
                .history_snapshot(&Query::from_params(params).unwrap())
                .unwrap();
            if expected == "ok" {
                assert!(matches!(snapshot.json(4096), Err(FormatError::NativeCase)));
            } else {
                let mut rendered: Vec<Value> =
                    serde_json::from_slice(&snapshot.json(4096).unwrap()).unwrap();
                for item in &mut rendered {
                    assert!(item.as_object_mut().unwrap().remove("time").is_some());
                }
                assert_eq!(&Value::Array(rendered), expected);
            }
        }
    }
}

#[test]
fn terminal_peer_loss_does_not_publish_only_half_of_the_transition() {
    let (mut session, _receiver) = Session::new(Policy::default(), None).unwrap();
    let previous = Logged {
        entry: Entry {
            operation: "evt".into(),
            tag: "close".into(),
            timestamp: (1, 0, 0),
            value: Arc::new(HistoryValue::Event(Event::CloseAtom("earlier".into()))),
        },
        bytes: BYTES - 256,
    };
    session.log.add(previous);
    session.observe_peer_down(ae_channels::lifecycle::Disconnect::Stop);
    // The receive row alone fits, but the close must be recorded too.
    // Retire it and publish the entire terminal transition together.
    let rows = session.history(10, None, None);
    assert_eq!(rows.len(), 2);
    assert_eq!(
        rows[0].entry.value.as_ref(),
        &HistoryValue::Event(Event::CloseAtom("disconnect".into()))
    );
    assert_eq!(
        rows[1].entry.value.as_ref(),
        &HistoryValue::Event(Event::PeerDisconnected)
    );
}

fn fill_error_history(reports: &mut Session, channel: [u8; 32], room: usize) -> usize {
    // Reuse one actual, encodable history entry to fill the logical
    // byte budget without allocating a second 16 MiB payload.
    let weight = 1 << 16;
    let overhead = PeerMessage::new(&codec::Message::Error(codec::Data {
        channel_id: &channel,
        data: &[0],
    }))
    .unwrap()
    .logical
    .retained_bytes()
        - 1;
    let data = vec![1; weight - overhead];
    let dropped = |len| {
        codec::Message::Error(codec::Data {
            channel_id: &channel,
            data: &data[..len],
        })
    };
    reports.log_dropped_peer(&dropped(data.len())).unwrap();
    let mut row = reports.log.iter().next().unwrap().clone();
    assert_eq!(row.bytes, weight);
    for i in 1..(BYTES / weight - 1) {
        row.entry.timestamp = (0, 0, i as u32);
        reports.log.add(row.clone());
    }
    reports
        .log_dropped_peer(&dropped(data.len() - room))
        .unwrap();
    assert_eq!(
        reports.log.iter().map(|r| r.bytes).sum::<usize>(),
        BYTES - room
    );
    BYTES / weight
}

#[tokio::test]
async fn signature_rejection_evicts_history_only_after_enabled_delivery() {
    use std::time::Duration;
    for enabled in [true, false] {
        let mut policy = Policy {
            log_keep: 300,
            ..Default::default()
        };
        policy.flags.set("error", enabled).unwrap();
        let (mut session, mut receiver) = Session::new(policy, None).unwrap();
        let count = fill_error_history(&mut session, [1; 32], 0);
        let before = session.log.clone();
        let deadline = Instant::now() + Duration::from_secs(5);
        let reason = "not_create_tx";
        let info = Payload::Info(reason.into());
        if enabled {
            assert!(matches!(
                session.report("error", info.clone(), None, deadline).await,
                Err(Error::Capacity)
            ));
            let blocked = session
                .bytes
                .clone()
                .try_acquire_many_owned(BYTES as u32)
                .unwrap();
            assert!(matches!(
                session
                    .report_signature_rejection(reason, Instant::now() + Duration::from_millis(10))
                    .await,
                Err(Error::Timeout)
            ));
            assert!(session.log.iter().eq(before.iter()));
            drop(blocked);
        }
        session
            .report_signature_rejection(reason, deadline)
            .await
            .unwrap();
        if enabled {
            let sent = receiver.recv(deadline).await.unwrap().message;
            assert_eq!(sent.tag, "error");
            assert_eq!(sent.info, info);
            let mut rows = session.log.iter();
            assert_eq!(rows.next().unwrap().entry.value.as_report(), Some(&sent));
            assert!(rows.eq(before.iter().take(count - 1)));
        } else {
            assert!(session.log.iter().eq(before.iter()));
        }
        drop(session);
        assert!(matches!(receiver.recv(deadline).await, Err(Error::Closed)));
    }
}

fn forced_watch_change(raw: &[u8], closing: bool) -> ae_chain::channel::report::Change {
    use ae_chain::channel::{
        Channel,
        report::{Change, ChangeKind, Latest},
    };
    let signed = SignedTransaction::<Transaction>::decode(raw).unwrap();
    let ae_tx::TransactionLeaf::Channel(tx) = signed.transaction().leaf() else {
        panic!("expected channel force progress")
    };
    let channel_id = tx.operation().channel().unwrap();
    // Original watcher channel at round 3, with a first solo round of 3.
    let bytes = hex::decode(concat!(
        "f8743a03a1010000000000000000000000000000000000000000000000000000",
        "000000000001a101000000000000000000000000000000000000000000000000",
        "00000000000000028196643207c0c0a000000000000000000000000000000000",
        "0000000000000000000000000000000003030a008080",
    ))
    .unwrap();
    let mut channel = Channel::deserialize(channel_id, &bytes).unwrap();
    let kind = if closing {
        channel.locked_until = 10.into();
        ChangeKind::Closing
    } else {
        ChangeKind::Changed
    };
    let mut block = [0; 32];
    block[31] = 4;
    Change {
        kind,
        channel_id,
        channel: Arc::new(channel),
        latest: Latest {
            block: ae_types::Hash256(block),
            transaction: Arc::new(signed),
        },
    }
}

#[tokio::test(start_paused = true)]
async fn consumed_force_at_history_capacity_preserves_receipt_and_retries_only_delivery() {
    let fixture: serde_json::Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../ae-channels/tests/fixtures/erlang_channel_chain_events.json"
    )))
    .unwrap();
    let cases = fixture["vms"].as_array().unwrap();
    assert_eq!(cases.len(), 7);
    let deadline = || Instant::now() + std::time::Duration::from_secs(1);
    for case in cases {
        let raw = hex::decode(case["signed"].as_str().unwrap()).unwrap();
        let native = &case["result"]["messages"][0]["report"]["info"];
        assert_eq!(native["tx"], case["signed"]);
        let payload = Payload::OnChain {
            transaction: raw.clone().into(),
            transaction_type: native["type"].as_str().unwrap().into(),
            info: native["info"].as_str().unwrap().into(),
        };
        let weight = 256 + "on_chain_tx".len() + payload.bytes();
        for (previous, closing) in [(false, false), (false, true), (true, true)] {
            let change = forced_watch_change(&raw, closing);
            let signed = &change.latest.transaction;
            let hash = change.transaction_hash().0;
            let (expected, receipt) = Session::watcher_change(&change).unwrap();
            for (enabled, info) in [(true, true), (true, false), (false, true), (false, false)] {
                // Leave space for only the receipt, one byte less than the
                // subsequent report needs, or the exact weight of both.
                for spare in [0, weight - 1, weight] {
                    let mut policy = Policy {
                        log_keep: 300,
                        ..Default::default()
                    };
                    policy.flags.set("on_chain_tx", enabled).unwrap();
                    policy.flags.set("info", info).unwrap();
                    let (mut session, mut receiver) = Session::new(policy, None).unwrap();
                    session.set_channel(change.channel_id).unwrap();
                    session.last_round = Some(2.into());
                    session.reported_closing = Some(previous);
                    let count =
                        fill_error_history(&mut session, change.channel_id, receipt + spare);
                    session.log_channel_change(&change).unwrap();
                    session.last_change(Some(hash));
                    let received = session.log.clone();
                    assert_eq!(received.len(), count + 1);
                    assert_eq!(
                        received.iter().next().unwrap().entry.value.as_ref(),
                        &expected
                    );

                    // The execution stage has applied the new signed state.
                    session.force_progress_reported(3.into()).unwrap();
                    if enabled {
                        let held = session
                            .bytes
                            .clone()
                            .try_acquire_many_owned(BYTES as u32)
                            .unwrap();
                        assert!(matches!(
                            session.report_consumed_force(signed, deadline()).await,
                            Err(Error::Timeout)
                        ));
                        assert!(session.log.iter().eq(received.iter()));
                        assert!(receiver.0.try_recv().is_err());
                        drop(held);
                    }
                    session
                        .report_consumed_force(signed, deadline())
                        .await
                        .unwrap();
                    let mut reports = vec![];
                    if enabled {
                        let sent = receiver.recv(deadline()).await.unwrap().message;
                        assert_eq!(sent.tag, "on_chain_tx");
                        assert_eq!(sent.info, payload);
                        reports.push(sent);
                    } else {
                        assert!(session.log.iter().eq(received.iter()));
                    }
                    session.enter_phase(closing, deadline()).await.unwrap();
                    let phase = info && previous != closing;
                    if phase {
                        let sent = receiver.recv(deadline()).await.unwrap().message;
                        assert_eq!(sent.info, Payload::Info("closing".into()));
                        reports.push(sent);
                    }
                    assert!(receiver.0.try_recv().is_err());
                    assert_eq!(session.last_round, Some(3.into()));
                    assert_eq!(session.recovery_marker(), Some(hash));
                    assert_eq!(session.reported_closing, Some(closing));
                    let mut rows = session.log.iter();
                    for report in reports.iter().rev() {
                        let row = rows.next().unwrap();
                        assert!(Arc::ptr_eq(row.entry.value.as_report().unwrap(), report));
                    }
                    let needed = usize::from(enabled) * weight
                        + usize::from(phase) * (256 + "info".len() + "closing".len());
                    let kept = received.len() - usize::from(needed > spare);
                    assert!(rows.eq(received.iter().take(kept)));
                    assert!(session.log.iter().map(|row| row.bytes).sum::<usize>() <= BYTES);
                }
            }
        }
    }
}

#[tokio::test]
async fn terminal_peer_close_at_history_capacity_retains_error_and_single_reply() {
    use ae_channels::noise::{Role, connection::Connection, session};
    use tokio::net::{TcpListener, TcpStream};

    let deadline = Instant::now() + std::time::Duration::from_secs(10);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (a, b) = tokio::join!(
        TcpStream::connect(listener.local_addr().unwrap()),
        listener.accept()
    );
    let (a, b) = tokio::join!(
        Connection::handshake(
            a.unwrap(),
            Role::Initiator,
            b"",
            Default::default(),
            deadline
        ),
        Connection::handshake(
            b.unwrap().0,
            Role::Responder,
            b"",
            Default::default(),
            deadline
        )
    );
    let transport = session::Session::spawn(
        a.unwrap(),
        session::Budget::new(MESSAGE, MESSAGE).unwrap(),
        Default::default(),
    )
    .unwrap();
    let sender = transport.sender();
    let mut peer = b.unwrap();
    let channel = [3; 32];
    let reason = "chain_id_mismatch";
    let expected = codec::Message::Error(codec::Data {
        channel_id: &channel,
        data: reason.as_bytes(),
    });
    let marker = codec::Message::Leave {
        channel_id: &channel,
    };
    // Exercise a full log and enough space for the event alone or for the
    // event and report, without draining the terminal mailbox in between.
    let event_bytes = 256 + reason.len();
    let both_bytes = event_bytes + 256 + "error".len() + reason.len();
    for (room, error, info, debug, evicted) in [
        (0, true, true, true, 1),
        (event_bytes, true, false, false, 1),
        (both_bytes - 1, true, true, true, 1),
        (both_bytes, true, true, true, 0),
        (1024, true, true, true, 0),
        (0, false, true, true, 1),
        (event_bytes, false, true, true, 0),
        (0, false, false, false, 1),
    ] {
        let mut policy = Policy {
            log_keep: 300,
            ..Default::default()
        };
        for (tag, enabled) in [("error", error), ("info", info), ("debug", debug)] {
            policy.flags.set(tag, enabled).unwrap();
        }
        let (mut reports, mut receiver) = Session::new(policy, None).unwrap();
        reports.set_channel(channel).unwrap();
        let count = fill_error_history(&mut reports, channel, room);

        let original: Vec<_> = reports.log.iter().cloned().collect();
        let mut close = PeerClose::new(reason);
        close
            .resume(&mut reports, &sender, &channel, deadline)
            .await
            .unwrap();
        close
            .resume(&mut reports, &sender, &channel, deadline)
            .await
            .unwrap();
        sender
            .try_send(&marker, deadline)
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert_eq!(
            peer.receive(deadline).await.unwrap().message().unwrap(),
            expected
        );
        assert_eq!(
            peer.receive(deadline).await.unwrap().message().unwrap(),
            marker
        );

        let saved: Vec<_> = reports.log.iter().cloned().collect();
        // Only the close event and the enabled error report occupy history.
        // The mailbox can still hold the error when the snapshot is sent.
        let added = 1 + usize::from(error);
        assert_eq!(saved.len(), count + added - evicted);
        assert_eq!(&saved[added..], &original[..count - evicted]);
        if evicted == 1 {
            assert_eq!(saved.last().unwrap().entry.timestamp, (0, 0, 1));
        }
        assert_eq!(
            saved[usize::from(error)].entry.value.as_ref(),
            &HistoryValue::Event(Event::CloseError(reason.into()))
        );
        let exit = ExitReason::Error(reason.into());
        reports.terminate(exit.clone(), deadline).await.unwrap();
        if error {
            let report = receiver.recv(deadline).await.unwrap().message;
            assert_eq!(report.tag, "error");
            assert_eq!(report.info, Payload::Info(reason.into()));
            assert!(Arc::ptr_eq(
                saved[0].entry.value.as_report().unwrap(),
                &report
            ));
        }
        if info {
            assert_eq!(
                receiver.recv(deadline).await.unwrap().message.info,
                Payload::Died(exit)
            );
        }
        if debug {
            let report = receiver.recv(deadline).await.unwrap().message;
            let Payload::Log(rows) = &report.info else {
                panic!("missing close history")
            };
            assert_eq!(rows.as_ref(), saved.as_slice());
        }
        assert!(matches!(receiver.recv(deadline).await, Err(Error::Closed)));
    }
    transport.shutdown_until(deadline).await;
}

#[test]
fn discarded_peer_errors_at_history_capacity_keep_the_newest_diagnostics_without_reporting() {
    let (mut session, mut receiver) = Session::new(
        Policy {
            log_keep: 300,
            ..Default::default()
        },
        None,
    )
    .unwrap();
    let channel = [3; 32];
    session.set_channel(channel).unwrap();
    fn generic<'a>(channel: &'a [u8; 32], data: &'a [u8]) -> codec::Message<'a> {
        codec::Message::Error(codec::Data {
            channel_id: channel,
            data,
        })
    }
    let weight = 1 << 16;
    let overhead = PeerMessage::new(&generic(&channel, &[]))
        .unwrap()
        .logical
        .retained_bytes();
    let mut data = vec![0; weight - overhead];
    // Fill the logical budget with distinct, decodable peer frames. Neither
    // the approximate count window nor the client mailbox is full.
    for i in 0..BYTES / weight {
        data[..2].copy_from_slice(&(i as u16).to_be_bytes());
        let wire = generic(&channel, &data).encode(Default::default()).unwrap();
        session
            .log_dropped_peer(&codec::decode(&wire, Default::default()).unwrap())
            .unwrap();
    }
    let full = session.log.clone();
    assert_eq!(full.iter().map(|row| row.bytes).sum::<usize>(), BYTES);
    let rejected = codec::Rejected {
        channel_id: &channel,
        round: 42.into(),
        error_code: 4.into(),
    };
    for message in [
        generic(&channel, b"late"),
        codec::Message::DepositError(rejected.clone()),
        codec::Message::WithdrawError(rejected.clone()),
        codec::Message::UpdateError(rejected.clone()),
        codec::Message::ShutdownError(rejected),
    ] {
        session.log = full.clone();
        session.log_dropped_peer(&message).unwrap();
        let mut rows = session.log.iter();
        let newest = rows.next().unwrap();
        assert_eq!(newest.entry.operation, "drop");
        assert_eq!(newest.entry.tag, message.name());
        let HistoryValue::Peer(peer) = newest.entry.value.as_ref() else {
            panic!("expected peer message")
        };
        assert_eq!(peer.message().unwrap(), message);
        assert!(rows.eq(full.iter().take(full.len() - 1)));
        assert!(session.log.iter().map(|row| row.bytes).sum::<usize>() <= BYTES);
        assert!(matches!(
            receiver.0.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }
    // A failed capture must not evict anything.
    session.log = full.clone();
    let oversized = vec![0; MESSAGE];
    assert!(matches!(
        session.log_dropped_peer(&generic(&channel, &oversized)),
        Err(Error::Codec(_))
    ));
    assert!(session.log.iter().eq(full.iter()));
}

enum InbandRoom {
    Full,
    Short,
    Blocked,
    Exact,
    PeerOnly,
}

async fn check_inband_window(notice: ae_channels::inband::Notice, enabled: bool, room: InbandRoom) {
    use ae_channels::inband::Notice;
    let mut policy = Policy {
        log_keep: 64,
        ..Default::default()
    };
    policy.flags.set("message", enabled).unwrap();
    let (mut reports, mut receiver) = Session::new(policy, None).unwrap();
    let channel = [3; 32];
    reports.set_channel(channel).unwrap();
    let from = if notice == Notice::Forwarded {
        [4; 32]
    } else {
        [1; 32]
    };
    let to = if notice == Notice::PleaseForward {
        [4; 32]
    } else {
        [2; 32]
    };
    let info = b"delivery";
    let message = codec::Message::Inband {
        channel_id: &channel,
        from: &from,
        to: &to,
        info,
    };
    let payload = Payload::Message {
        from: Arc::from(from),
        to: Arc::from(to),
        info: Arc::from(info.as_slice()),
    };
    let peer = PeerMessage::new(&message).unwrap().logical.retained_bytes();
    let report = 256 + "message".len() + payload.bytes() + notice.name().len();
    let blocked = matches!(room, InbandRoom::Blocked);
    let room = match room {
        InbandRoom::Full => 0,
        InbandRoom::Short | InbandRoom::Blocked => peer + report - 1,
        InbandRoom::Exact => peer + report,
        InbandRoom::PeerOnly => peer,
    };
    // Share an actual history entry for the older retained events. The
    // count window is well below capacity.
    reports.log_close_error(&"x".repeat(MESSAGE - 256)).unwrap();
    let row = reports.log.iter().next().unwrap().clone();
    for _ in 1..BYTES / MESSAGE - 1 {
        reports.log.add(row.clone());
    }
    reports
        .log_close_error(&"y".repeat(MESSAGE - 256 - room))
        .unwrap();
    let before = reports.log.iter().count();
    assert_eq!(
        reports.log.iter().map(|r| r.bytes).sum::<usize>(),
        BYTES - room
    );
    let incoming = ae_channels::inband::incoming(
        true, &channel, &channel, &[2; 32], &[1; 32], &from, &to, true,
    )
    .unwrap();
    assert_eq!(incoming, notice);
    let prepared = reports.prepare_peer(Direction::Received, &message).unwrap();
    assert_eq!(reports.log.iter().count(), before);
    reports.commit_history(prepared);
    if blocked {
        // History would need to evict an entry for the report. A delivery
        // timeout must keep the accepted peer entry and the old diagnostics.
        let received = reports.log.clone();
        for slots in [true, false] {
            let held = if slots {
                (0..MAILBOX)
                    .map(|_| reports.sender.clone().try_reserve_owned().unwrap())
                    .collect::<Vec<_>>()
            } else {
                vec![]
            };
            let credit = (!slots).then(|| {
                reports
                    .bytes
                    .clone()
                    .try_acquire_many_owned(BYTES as u32)
                    .unwrap()
            });
            let result = reports
                .report(
                    "message",
                    payload.clone(),
                    Some(notice.name().into()),
                    Instant::now() + std::time::Duration::from_secs(1),
                )
                .await;
            assert!(matches!(result, Err(Error::Timeout)));
            assert!(reports.log.iter().eq(received.iter()));
            assert!(receiver.0.try_recv().is_err());
            drop((held, credit));
            assert_eq!(reports.bytes.available_permits(), BYTES);
            assert_eq!(reports.sender.capacity(), MAILBOX);
        }
    }
    let deadline = Instant::now() + std::time::Duration::from_secs(2);
    let sent = reports
        .report(
            "message",
            payload.clone(),
            Some(notice.name().into()),
            deadline,
        )
        .await
        .unwrap();
    assert_eq!(sent, enabled);
    let saved: Vec<_> = reports.log.iter().collect();
    let evicted = usize::from(room < peer + if enabled { report } else { 0 });
    assert_eq!(saved.len(), before + 1 + usize::from(enabled) - evicted);
    assert!(saved.iter().map(|r| r.bytes).sum::<usize>() <= BYTES);
    let received = &saved[usize::from(enabled)].entry;
    assert_eq!(received.operation, "rcv");
    assert_eq!(received.tag, "inband_msg");
    let HistoryValue::Peer(record) = received.value.as_ref() else {
        panic!("expected received message")
    };
    assert_eq!(record.message().unwrap(), message);
    if enabled {
        let delivered = receiver.recv(deadline).await.unwrap().message;
        assert_eq!(delivered.tag, "message");
        assert_eq!(delivered.info, payload);
        assert_eq!(delivered.notice.as_deref(), Some(notice.name()));
        assert_eq!(saved[0].entry.operation, "rpt");
        assert!(Arc::ptr_eq(
            saved[0].entry.value.as_report().unwrap(),
            &delivered
        ));
    }
    assert!(receiver.0.try_recv().is_err());
}

#[tokio::test]
async fn received_inband_message_and_notice_survive_full_history() {
    check_inband_window(ae_channels::inband::Notice::Direct, true, InbandRoom::Full).await;
}

#[tokio::test]
async fn received_inband_report_survives_one_byte_shortfall() {
    check_inband_window(
        ae_channels::inband::Notice::Forwarded,
        true,
        InbandRoom::Short,
    )
    .await;
}

#[tokio::test]
async fn received_inband_notice_fits_without_evicting_older_history() {
    check_inband_window(
        ae_channels::inband::Notice::PleaseForward,
        true,
        InbandRoom::Exact,
    )
    .await;
}

#[tokio::test]
async fn received_inband_muted_message_keeps_only_the_peer_record() {
    check_inband_window(
        ae_channels::inband::Notice::Direct,
        false,
        InbandRoom::PeerOnly,
    )
    .await;
    check_inband_window(ae_channels::inband::Notice::Direct, false, InbandRoom::Full).await;
}

#[tokio::test(start_paused = true)]
async fn received_inband_retry_displaces_history_only_after_delivery() {
    check_inband_window(
        ae_channels::inband::Notice::Direct,
        true,
        InbandRoom::Blocked,
    )
    .await;
}

fn check_outgoing_history(channel: Option<[u8; 32]>) {
    use crate::channels::message::Outgoing;
    let (mut reports, mut receiver) = Session::new(Policy::default(), None).unwrap();
    let message = Outgoing::new(
        &[1; 32],
        &[2; 32],
        None,
        &Arc::from([2; 32]),
        &Arc::from(b"delivery".as_slice()),
        false,
    )
    .unwrap();
    let prepare = |session: &Session| match &channel {
        Some(id) => session.prepare_peer(Direction::Sent, &message.frame(id)),
        None => session.prepare_unbound_message(
            message.from.clone(),
            message.to.clone(),
            message.info.clone(),
        ),
    };
    let weight = prepare(&reports).unwrap().0.iter().next().unwrap().bytes;
    for room in [weight, weight - 1, 0] {
        // Keep the count below rotation and vary only the byte budget.
        reports.log = Window::new(4).unwrap();
        for (i, bytes) in [(0, weight), (1, BYTES - room - weight)] {
            reports.log.add(Logged {
                entry: Entry {
                    operation: "evt".into(),
                    tag: "close".into(),
                    timestamp: (1, 0, i),
                    value: Arc::new(HistoryValue::Event(Event::CloseAtom(format!("old-{i}")))),
                },
                bytes,
            });
        }
        // A rejected post drops the staged history without publishing evictions.
        let prior = reports.log.clone();
        drop(prepare(&reports).unwrap());
        assert!(reports.log.iter().eq(prior.iter()));
        message
            .send(&mut reports, channel.as_ref(), None, Instant::now())
            .unwrap();
        let mut rows = reports.log.iter();
        let entry = &rows.next().unwrap().entry;
        assert_eq!(
            (entry.operation.as_str(), entry.tag.as_str()),
            ("snd", "inband_msg")
        );
        match (&channel, entry.value.as_ref()) {
            (Some(id), HistoryValue::Peer(record)) => {
                assert_eq!(record.message().unwrap(), message.frame(id))
            }
            (None, HistoryValue::UnboundMessage { from, to, info }) => {
                assert_eq!(
                    (from, to, info),
                    (&message.from, &message.to, &message.info)
                );
            }
            _ => panic!("unexpected sent message"),
        }
        assert!(rows.eq(prior.iter().take(1 + usize::from(room == weight))));
        assert!(reports.log.iter().map(|row| row.bytes).sum::<usize>() <= BYTES);
        assert!(receiver.0.try_recv().is_err());
    }
}

#[test]
fn outgoing_inband_admission_at_history_capacity_is_transactional() {
    check_outgoing_history(Some([3; 32]));
}

#[test]
fn outgoing_inband_before_channel_assignment_at_history_capacity_is_transactional() {
    check_outgoing_history(None);
}

fn check_local_rejection(
    tag: &'static str,
    event: Event,
    prepare: impl Fn(&Session) -> Result<Prepared, Error>,
) {
    let (mut reports, _receiver) = Session::new(Policy::default(), None).unwrap();
    // Model the remaining space after the signed response is recorded.
    // The bare rejection atom is always charged 256 bytes.
    for room in [256, 255, 0] {
        reports.log = Window::new(4).unwrap();
        for (i, bytes) in [(0, 4096), (1, BYTES - 4096 - room)] {
            reports.log.add(Logged {
                entry: Entry {
                    operation: "evt".into(),
                    tag: "close".into(),
                    timestamp: (1, 0, i),
                    value: Arc::new(HistoryValue::Event(Event::CloseAtom(format!("old-{i}")))),
                },
                bytes,
            });
        }
        let prior = reports.log.clone();
        // If recovery cannot be staged, the owner discards the candidate.
        drop(prepare(&reports).unwrap());
        assert!(reports.log.iter().eq(prior.iter()));
        let logged = prepare(&reports).unwrap();
        reports.commit_history(logged);
        let mut saved = reports.log.iter();
        let row = saved.next().unwrap();
        assert_eq!(row.bytes, 256);
        assert_eq!(
            (row.entry.operation.as_str(), row.entry.tag.as_str()),
            ("rcv", tag)
        );
        assert_eq!(
            row.entry.value.as_ref(),
            &HistoryValue::Event(event.clone())
        );
        assert!(saved.eq(prior.iter().take(1 + usize::from(room == 256))));
        assert!(reports.log.iter().map(|e| e.bytes).sum::<usize>() <= BYTES);
    }
}

#[test]
fn rejected_adjustments_can_start_recovery_at_history_capacity() {
    use ae_channels::adjustment::Kind;
    for (kind, tag) in [
        (Kind::Deposit, "deposit_error"),
        (Kind::Withdraw, "withdraw_error"),
    ] {
        check_local_rejection(tag, Event::AdjustmentRejected(kind), |s| {
            s.prepare_adjustment_rejection(kind)
        });
    }
}

#[test]
fn rejected_mutual_and_solo_submissions_can_start_recovery_at_history_capacity() {
    for tag in [
        "shutdown_error",
        "close_solo_error",
        "snapshot_error",
        "force_progress_error",
        "error",
    ] {
        check_local_rejection(tag, Event::PoolRejected(tag), |s| {
            s.prepare_pool_rejection(tag)
        });
    }
}

fn check_peer_history(direction: Direction, message: codec::Message<'_>) {
    let (mut reports, _receiver) = Session::new(Policy::default(), None).unwrap();
    let weight = PeerMessage::new(&message).unwrap().logical.retained_bytes();
    for room in [weight, weight - 1, 0] {
        // Only the current frame should consume space at this point.
        reports.log = Window::new(4).unwrap();
        for (i, bytes) in [(0, weight), (1, BYTES - weight - room)] {
            reports.log.add(Logged {
                entry: Entry {
                    operation: "evt".into(),
                    tag: "close".into(),
                    timestamp: (1, 0, i),
                    value: Arc::new(HistoryValue::Event(Event::CloseAtom(format!("old-{i}")))),
                },
                bytes,
            });
        }
        let before = reports.log.clone();
        let prepared = reports.prepare_peer(direction, &message).unwrap();
        assert!(reports.log.iter().eq(before.iter()));
        reports.commit_history(prepared);
        let mut rows = reports.log.iter();
        let newest = rows.next().unwrap();
        assert_eq!(newest.bytes, weight);
        assert_eq!(
            newest.entry.operation,
            match direction {
                Direction::Sent => "snd",
                Direction::Received => "rcv",
            }
        );
        assert_eq!(newest.entry.tag, message.name());
        let HistoryValue::Peer(peer) = newest.entry.value.as_ref() else {
            panic!("missing peer frame")
        };
        assert_eq!(peer.message().unwrap(), message);
        assert!(rows.eq(before.iter().take(1 + usize::from(room == weight))));
        assert!(reports.log.iter().map(|r| r.bytes).sum::<usize>() <= BYTES);
    }
}

#[test]
fn reestablishment_frames_at_capacity_keep_both_directions() {
    let body = codec::Reestablish {
        chain_hash: &[1; 32],
        channel_id: &[2; 32],
        tx: &[3; 512],
    };
    for direction in [Direction::Sent, Direction::Received] {
        check_peer_history(direction, codec::Message::ChannelReestablish(body.clone()));
        check_peer_history(
            direction,
            codec::Message::ChannelReestablishAck(body.clone()),
        );
    }
}

#[tokio::test(start_paused = true)]
async fn reestablishment_after_discarded_errors_commits_each_row_once() {
    let fixture: serde_json::Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../ae-execution/tests/fixtures/erlang_channel_ga_closing_force.json"
    )))
    .unwrap();
    let case = &fixture["cases"][0];
    let tx = hex::decode(case["steps"][1]["signed"][1].as_str().unwrap()).unwrap();
    let channel: [u8; 32] = hex::decode(case["channel_key"].as_str().unwrap())
        .unwrap()
        .try_into()
        .unwrap();
    let body = codec::Reestablish {
        chain_hash: &[0; 32],
        channel_id: &channel,
        tx: &tx,
    };
    let request = codec::Message::ChannelReestablish(body.clone());
    let ack = codec::Message::ChannelReestablishAck(body);
    let frame = PeerMessage::new(&request).unwrap().logical.retained_bytes();
    let notice = 256 + "info".len() + "channel_reestablished".len();
    let deadline = || Instant::now() + std::time::Duration::from_secs(1);

    for enabled in [true, false] {
        let prefix = frame + if enabled { notice } else { 0 };
        let total = prefix + frame;
        // Cross the history limit at request, report or ACK, then
        // exercise an exact fit. Muted reports must reserve nothing.
        for room in [0, frame, prefix, total - 1, total] {
            let mut policy = Policy {
                log_keep: 300,
                ..Default::default()
            };
            policy.flags.set("info", enabled).unwrap();
            let (mut reports, mut receiver) = Session::new(policy, None).unwrap();
            reports.set_channel(channel).unwrap();
            let count = fill_error_history(&mut reports, channel, room);
            let before = reports.log.clone();

            let received = reports.prepare_peer(Direction::Received, &request).unwrap();
            reports.commit_history(received);
            let after_receive = reports.log.clone();
            if enabled {
                let held = reports
                    .bytes
                    .clone()
                    .try_acquire_many_owned(BYTES as u32)
                    .unwrap();
                assert!(matches!(
                    reports.report_reestablished(deadline()).await,
                    Err(Error::Timeout)
                ));
                assert!(reports.log.iter().eq(after_receive.iter()));
                assert!(receiver.0.try_recv().is_err());
                drop(held);
            }
            reports.report_reestablished(deadline()).await.unwrap();
            if enabled {
                let report = receiver.recv(deadline()).await.unwrap().message;
                assert_eq!(report.info, Payload::Info("channel_reestablished".into()));
                let newest = reports.log.iter().next().unwrap();
                assert!(Arc::ptr_eq(
                    newest.entry.value.as_report().unwrap(),
                    &report
                ));
            } else {
                assert!(reports.log.iter().eq(after_receive.iter()));
            }
            assert!(receiver.0.try_recv().is_err());

            let before_send = reports.log.clone();
            drop(reports.prepare_peer(Direction::Sent, &ack).unwrap());
            assert!(reports.log.iter().eq(before_send.iter()));
            let posted = reports.prepare_peer(Direction::Sent, &ack).unwrap();
            reports.commit_history(posted);

            let mut rows = reports.log.iter();
            for (operation, message) in [("snd", &ack), ("rcv", &request)] {
                let row = rows.next().unwrap();
                assert_eq!(row.entry.operation, operation);
                let HistoryValue::Peer(peer) = row.entry.value.as_ref() else {
                    panic!("missing reestablishment frame")
                };
                assert_eq!(&peer.message().unwrap(), message);
                if enabled && operation == "snd" {
                    assert_eq!(rows.next().unwrap().entry.tag, "info");
                }
            }
            let retained = count - usize::from(room < total);
            assert!(rows.eq(before.iter().take(retained)));
            assert!(reports.log.iter().map(|r| r.bytes).sum::<usize>() <= BYTES);
        }
    }
}

#[test]
fn received_adjustment_signatures_at_capacity_keep_the_exact_frame() {
    let signed = codec::Signed {
        channel_id: &[1; 32],
        block_hash: &[2; 32],
        tx: &[3; 512],
    };
    check_peer_history(
        Direction::Received,
        codec::Message::DepositSigned(signed.clone()),
    );
    check_peer_history(Direction::Received, codec::Message::WithdrawSigned(signed));
}

#[test]
fn received_shutdown_ack_at_capacity_keeps_the_exact_frame() {
    check_peer_history(
        Direction::Received,
        codec::Message::ShutdownAck(codec::Signed {
            channel_id: &[4; 32],
            block_hash: &[5; 32],
            tx: &[6; 512],
        }),
    );
}

#[test]
fn funding_locks_at_capacity_keep_both_directions() {
    for direction in [Direction::Sent, Direction::Received] {
        check_peer_history(
            direction,
            codec::Message::FundingLocked {
                temporary_channel_id: &[1; 32],
                channel_id: &[2; 32],
            },
        );
    }
}

#[tokio::test]
async fn depth_reports_at_capacity_only_evict_on_delivery() {
    use std::time::Duration;
    let transaction = ae_types::Hash256([7; 32]);
    for (payload, notice) in [
        (Payload::Info("own_funding_locked".into()), None),
        (Payload::Info("funding_locked".into()), None),
        (
            Payload::MinimumDepth {
                event: "min_depth_achieved".into(),
                transaction_type: "channel_snapshot_solo_tx".into(),
                transaction,
            },
            None,
        ),
        (
            Payload::MinimumDepth {
                event: "minimum_depth_achieved".into(),
                transaction_type: "channel_deposit_tx".into(),
                transaction,
            },
            Some("already_assumed"),
        ),
    ] {
        let (mut reports, mut receiver) = Session::new(Policy::default(), None).unwrap();
        for (i, bytes) in [(0, 4096), (1, BYTES - 4096)] {
            reports.log.add(Logged {
                entry: Entry {
                    operation: "evt".into(),
                    tag: "close".into(),
                    timestamp: (1, 0, i),
                    value: Arc::new(HistoryValue::Event(Event::CloseAtom(format!("old-{i}")))),
                },
                bytes,
            });
        }
        let before = reports.log.clone();
        let deadline = Instant::now() + Duration::from_secs(3);
        let notify = async |reports: &mut Session| match &payload {
            Payload::Info(event) => {
                let direction = if event == "own_funding_locked" {
                    Direction::Sent
                } else {
                    Direction::Received
                };
                reports.report_funding_lock(direction, deadline).await
            }
            _ if notice.is_some() => {
                reports
                    .report_assumed_depth(transaction, "deposit", deadline)
                    .await
            }
            _ => reports.report_snapshot_depth(transaction, deadline).await,
        };
        let blocked = reports
            .bytes
            .clone()
            .try_acquire_many_owned(BYTES as u32)
            .unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(5), notify(&mut reports))
                .await
                .is_err()
        );
        assert!(reports.log.iter().eq(before.iter()));
        assert!(receiver.0.try_recv().is_err());
        drop(blocked);
        notify(&mut reports).await.unwrap();
        let sent = receiver.recv(deadline).await.unwrap().message;
        assert_eq!(sent.info, payload);
        assert_eq!(sent.notice.as_deref(), notice);
        assert!(receiver.0.try_recv().is_err());
        let mut rows = reports.log.iter();
        let newest = rows.next().unwrap();
        assert_eq!(newest.entry.value.as_ref(), &HistoryValue::Report(sent));
        assert!(rows.eq(before.iter().take(1)));
        assert!(reports.log.iter().map(|r| r.bytes).sum::<usize>() <= BYTES);
    }
}

#[test]
fn adjustment_locks_at_capacity_keep_both_directions() {
    let data = codec::Data {
        channel_id: &[1; 32],
        data: &[2; 32],
    };
    for direction in [Direction::Sent, Direction::Received] {
        check_peer_history(direction, codec::Message::DepositLocked(data.clone()));
        check_peer_history(direction, codec::Message::WithdrawLocked(data.clone()));
    }
}

#[test]
fn peer_adjustment_request_and_reply_keep_the_exact_frame_at_capacity() {
    let created = codec::Created {
        channel_id: &[1; 32],
        block_hash: &[2; 32],
        tx: &[3; 512],
        updates: vec![&[4; 128]],
    };
    let signed = codec::Signed {
        channel_id: created.channel_id,
        block_hash: created.block_hash,
        tx: &[5; 576],
    };
    check_peer_history(
        Direction::Received,
        codec::Message::DepositCreated(created.clone()),
    );
    check_peer_history(
        Direction::Received,
        codec::Message::WithdrawCreated(created),
    );
    check_peer_history(
        Direction::Sent,
        codec::Message::DepositSigned(signed.clone()),
    );
    check_peer_history(Direction::Sent, codec::Message::WithdrawSigned(signed));
}

#[test]
fn opening_frames_keep_both_directions_when_early_messages_fill_history() {
    let open = codec::Open {
        chain_hash: &[1; 32],
        temporary_channel_id: &[2; 32],
        lock_period: 10.into(),
        push_amount: 1.into(),
        initiator_amount: 100.into(),
        responder_amount: 50.into(),
        channel_reserve: 7.into(),
        initiator: &[3; 32],
        responder: &[4; 32],
    };
    let accept = codec::Accept {
        chain_hash: open.chain_hash,
        temporary_channel_id: open.temporary_channel_id,
        minimum_depth: 3.into(),
        minimum_depth_strategy: None,
        initiator_amount: open.initiator_amount.clone(),
        responder_amount: open.responder_amount.clone(),
        channel_reserve: open.channel_reserve.clone(),
        initiator: open.initiator,
        responder: open.responder,
    };
    for direction in [Direction::Sent, Direction::Received] {
        check_peer_history(direction, codec::Message::ChannelOpen(open.clone()));
        check_peer_history(direction, codec::Message::ChannelAccept(accept.clone()));
    }
}

fn funding_pair(
    protocol: u8,
) -> (
    SignedTransaction<Transaction>,
    SignedTransaction<Transaction>,
) {
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../../ae-channels/tests/fixtures/erlang_channel_funding.json"
    ))
    .unwrap();
    let accepted = |field: &str| {
        let row = fixture["cases"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| {
                r["protocol"] == protocol
                    && r["account"] == "basic"
                    && r["mode"]
                        == if field == "created" {
                            "initiator"
                        } else {
                            "plain"
                        }
                    && r["kind"] == "normal"
                    && r["block"] == "valid"
                    && r["same"] == false
                    && r[field] == "ok"
            })
            .unwrap();
        SignedTransaction::<Transaction>::decode(
            &hex::decode(row["signed"].as_str().unwrap()).unwrap(),
        )
        .unwrap()
    };
    let half = accepted("created");
    let both = accepted("ack");
    assert_eq!(half.transaction(), both.transaction());
    assert_eq!((half.signatures().len(), both.signatures().len()), (1, 2));
    (half, both)
}

#[tokio::test]
async fn funding_history_stages_create_and_cosignature_with_the_exact_peer_frame() {
    let (half, both) = funding_pair(1);
    let unsigned = SignedTransaction::new(half.transaction().clone(), vec![]);
    let offer = half.encode();
    let reply = both.encode();
    let created = codec::Message::FundingCreated(codec::Created {
        channel_id: &[1; 32],
        block_hash: &[4; 32],
        tx: &offer,
        updates: vec![],
    });
    let signed = codec::Message::FundingSigned(codec::Signed {
        channel_id: &[1; 32],
        block_hash: &[4; 32],
        tx: &reply,
    });
    let create = signing::Request::new(signing::Tag::Create, &unsigned, &[], [4; 32]).unwrap();
    let cosign = signing::Request::new(signing::Tag::FundingCreated, &half, &[], [4; 32]).unwrap();
    check_signed_frame(false, create, &half, &created).await;
    check_signed_frame(true, cosign, &both, &signed).await;
    check_peer_history(Direction::Received, created);
    check_peer_history(Direction::Received, signed);
}

#[tokio::test]
async fn funding_history_evicts_only_on_delivery_of_the_watched_transaction() {
    let (_, both) = funding_pair(1);
    for event in ["funding_signed", "funding_created"] {
        for enabled in [true, false] {
            let mut policy = Policy {
                log_keep: 512,
                ..Default::default()
            };
            policy.flags.set("on_chain_tx", enabled).unwrap();
            let (mut reports, mut client) = Session::new(policy, None).unwrap();
            reports.set_channel([7; 32]).unwrap();
            let count = fill_error_history(&mut reports, [7; 32], 0);
            let before = reports.log.clone();
            if enabled {
                let credit = reports
                    .bytes
                    .clone()
                    .try_acquire_many_owned(BYTES as u32)
                    .unwrap();
                let deadline = Instant::now() + std::time::Duration::from_millis(10);
                assert!(matches!(
                    reports
                        .report_funding_transaction(&both, event, deadline)
                        .await,
                    Err(Error::Timeout)
                ));
                assert!(reports.log.iter().eq(before.iter()));
                drop(credit);
            }
            let deadline = Instant::now() + std::time::Duration::from_secs(2);
            reports
                .report_funding_transaction(&both, event, deadline)
                .await
                .unwrap();
            if enabled {
                let sent = client.recv(deadline).await.unwrap();
                assert_eq!(
                    sent.message.info,
                    Payload::OnChain {
                        transaction: both.encode().into(),
                        transaction_type: "channel_create_tx".into(),
                        info: event.into(),
                    }
                );
                let mut rows = reports.log.iter();
                assert_eq!(
                    rows.next().unwrap().entry.value.as_report(),
                    Some(&sent.message)
                );
                assert!(rows.eq(before.iter().take(count - 1)));
            } else {
                assert!(reports.log.iter().eq(before.iter()));
            }
            assert!(client.0.try_recv().is_err());
            assert!(reports.log.iter().map(|row| row.bytes).sum::<usize>() <= BYTES);
        }
    }
}

// aesc_fsm:accepted, awaiting_signature and half_signed. Model the
// accepted callbacks after validation, broadcast and watcher registration.
#[tokio::test]
async fn funding_history_keeps_the_native_callback_order_after_early_messages() {
    let policy = Policy {
        log_keep: 512,
        ..Default::default()
    };
    let (mut prior, _rx) = Session::new(policy, None).unwrap();
    // 256 distinct legal in-band sends fill the diagnostic byte limit
    // without rotating the entry-count window.
    let mut info = vec![7; 64_928];
    for i in 1u16..=256 {
        info[..2].copy_from_slice(&i.to_be_bytes());
        let frame = codec::Message::Inband {
            channel_id: &[3; 32],
            from: &[1; 32],
            to: &[2; 32],
            info: &info,
        };
        prior.commit_history(prior.prepare_peer(Direction::Sent, &frame).unwrap());
    }
    assert_eq!(prior.log.iter().map(|r| r.bytes).sum::<usize>(), BYTES);
    for protocol in 1..=8 {
        let (half, both) = funding_pair(protocol);
        let unsigned = SignedTransaction::new(half.transaction().clone(), vec![]);
        let offer = half.encode();
        let reply = both.encode();
        let created = codec::Message::FundingCreated(codec::Created {
            channel_id: &[3; 32],
            block_hash: &[4; 32],
            tx: &offer,
            updates: vec![],
        });
        let signed = codec::Message::FundingSigned(codec::Signed {
            channel_id: &[3; 32],
            block_hash: &[4; 32],
            tx: &reply,
        });
        for peer in [false, true] {
            let (tag, source, input, output, sent, received) = if peer {
                (
                    signing::Tag::FundingCreated,
                    signing::Source::Signed,
                    &half,
                    &both,
                    &signed,
                    &created,
                )
            } else {
                (
                    signing::Tag::Create,
                    signing::Source::Unsigned,
                    &unsigned,
                    &half,
                    &created,
                    &signed,
                )
            };
            let request = signing::Request::new(tag, input, &[], [4; 32]).unwrap();
            for flags in 0..8 {
                let (info, watch, full) = (flags & 1 != 0, flags & 2 != 0, flags & 4 != 0);
                let mut policy = Policy {
                    log_keep: 512,
                    ..Default::default()
                };
                policy.flags.set("info", info).unwrap();
                policy.flags.set("on_chain_tx", watch).unwrap();
                let (mut reports, mut client) = Session::new(policy, None).unwrap();
                if full {
                    reports.log = prior.log.clone();
                }
                let deadline = Instant::now() + std::time::Duration::from_secs(3);
                let mut expected = vec![];
                // The responder receives before requesting a signature.
                // The initiator receives after posting the signed create.
                for receive in [peer, !peer] {
                    if receive {
                        reports.set_channel([8; 32]).unwrap();
                        reports.commit_history(
                            reports.prepare_peer(Direction::Received, received).unwrap(),
                        );
                        expected.push(("rcv", received.name()));
                        let notice = Payload::Info(received.name().into());
                        assert_eq!(
                            reports
                                .report_transition("info", notice.clone(), deadline)
                                .await
                                .unwrap(),
                            info
                        );
                        if info {
                            expected.push(("rpt", "info"));
                            assert_eq!(client.recv(deadline).await.unwrap().message.info, notice);
                        }
                    } else {
                        reports
                            .stage_signing(
                                request.clone(),
                                source,
                                [1; 32],
                                ae_types::AccountPublicKey([2; 32]),
                                false,
                            )
                            .unwrap();
                        assert!(reports.deliver_signature_request(deadline).await.unwrap());
                        assert_eq!(
                            client.recv(deadline).await.unwrap().message.info,
                            Payload::Sign(request.clone())
                        );
                        let signature = reports.prepare_signature(tag, output).unwrap();
                        reports.commit_history(
                            reports
                                .prepare_peer_after(Some(signature), Direction::Sent, sent)
                                .unwrap(),
                        );
                        reports.finish_signing(&request).unwrap();
                        expected.extend([("req", "sign"), ("rcv", "signed"), ("snd", sent.name())]);
                    }
                }
                reports
                    .report_funding_transaction(&both, received.name(), deadline)
                    .await
                    .unwrap();
                if watch {
                    expected.push(("rpt", "on_chain_tx"));
                    assert_eq!(
                        client.recv(deadline).await.unwrap().message.info,
                        Payload::OnChain {
                            transaction: reply.clone().into(),
                            transaction_type: "channel_create_tx".into(),
                            info: received.name().into(),
                        }
                    );
                }
                assert!(client.0.try_recv().is_err());
                let mut rows = reports.log.iter();
                for (op, tag) in expected.into_iter().rev() {
                    let entry = &rows.next().unwrap().entry;
                    assert_eq!((entry.operation.as_str(), entry.tag.as_str()), (op, tag));
                }
                // The original count window still contains all 256 prior
                // messages. Rust additionally bounds retained bytes.
                assert!(rows.eq(prior.log.iter().take(if full { 255 } else { 0 })));
                assert!(reports.log.iter().map(|r| r.bytes).sum::<usize>() <= BYTES);
            }
        }
    }
}

#[tokio::test]
async fn peer_adjustment_signing_preserves_the_request_when_a_reply_is_abandoned() {
    check_adjustment_signing(true).await;
}

#[tokio::test]
async fn local_adjustment_signing_preserves_the_request_when_an_offer_is_abandoned() {
    check_adjustment_signing(false).await;
}

async fn check_adjustment_signing(peer: bool) {
    use ae_channels::adjustment::Kind;
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../../ae-channels/tests/fixtures/erlang_channel_adjustment_prepare.json"
    ))
    .unwrap();
    for kind in [Kind::Deposit, Kind::Withdraw] {
        let row = fixture["cases"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["kind"] == kind.name() && c["result"]["signed"].is_string())
            .unwrap();
        let raw = hex::decode(row["result"]["signed"].as_str().unwrap()).unwrap();
        let signed = ae_execution::channels::state::Signed::decode(&raw).unwrap();
        let updates: Vec<_> = row["updates"]
            .as_array()
            .unwrap()
            .iter()
            .map(|u| {
                ae_tx::channels::Update::decode(&hex::decode(u.as_str().unwrap()).unwrap()).unwrap()
            })
            .collect();
        let tag = if peer { kind.created_tag() } else { kind.tag() };
        let request = signing::Request::new(tag, &signed, &updates, [4; 32]).unwrap();
        let reply = codec::Signed {
            channel_id: &[1; 32],
            block_hash: &[4; 32],
            tx: &raw,
        };
        let encoded: Vec<_> = updates
            .iter()
            .map(ae_tx::channels::Update::encode)
            .collect();
        let offer = codec::Created {
            channel_id: reply.channel_id,
            block_hash: reply.block_hash,
            tx: &raw,
            updates: encoded.iter().map(Vec::as_slice).collect(),
        };
        let message = match (kind, peer) {
            (Kind::Deposit, true) => codec::Message::DepositSigned(reply),
            (Kind::Withdraw, true) => codec::Message::WithdrawSigned(reply),
            (Kind::Deposit, false) => codec::Message::DepositCreated(offer),
            (Kind::Withdraw, false) => codec::Message::WithdrawCreated(offer),
        };
        check_signed_frame(peer, request, &signed, &message).await;
    }
}

#[tokio::test]
async fn mutual_close_signing_retries_keep_the_request_and_stage_both_post_rows() {
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../../ae-channels/tests/fixtures/erlang_channel_mutual_prepare.json"
    ))
    .unwrap();
    let raw = hex::decode(fixture["cases"][0]["result"]["signed"].as_str().unwrap()).unwrap();
    let signed = ae_execution::channels::state::Signed::decode(&raw).unwrap();
    for peer in [false, true] {
        let frame = codec::Signed {
            channel_id: &[1; 32],
            block_hash: &[4; 32],
            tx: &raw,
        };
        let (tag, message) = if peer {
            (
                signing::Tag::ShutdownAck,
                codec::Message::ShutdownAck(frame),
            )
        } else {
            (signing::Tag::Shutdown, codec::Message::Shutdown(frame))
        };
        let request = signing::Request::new(tag, &signed, &[], [4; 32]).unwrap();
        check_signed_frame(peer, request, &signed, &message).await;
    }
}

async fn check_signed_frame(
    peer: bool,
    request: Arc<signing::Request>,
    signed: &ae_execution::channels::state::Signed,
    message: &codec::Message<'_>,
) {
    let tag = request.tag;
    let (mut reports, mut rx) = Session::new(
        Policy {
            log_keep: 64,
            ..Default::default()
        },
        None,
    )
    .unwrap();
    // Fill the window so the request, signature and peer frame each
    // have to evict a distinct oldest row, even on a retry.
    let request_bytes = request.weight() + tag.name().len() + 256;
    let signature_bytes = signed.encode().len() + 256;
    for bytes in [
        request_bytes,
        signature_bytes,
        MESSAGE - request_bytes - signature_bytes,
    ] {
        reports.log_close_error(&"x".repeat(bytes - 256)).unwrap();
    }
    reports.log_close_error(&"x".repeat(MESSAGE - 256)).unwrap();
    let large = reports.log.iter().next().unwrap().clone();
    for _ in 2..BYTES / MESSAGE {
        reports.log.add(large.clone());
    }
    assert_eq!(reports.log.iter().map(|r| r.bytes).sum::<usize>(), BYTES);
    if peer {
        reports
            .stage_signing(
                request.clone(),
                signing::Source::Signed,
                [1; 32],
                ae_types::AccountPublicKey([2; 32]),
                false,
            )
            .unwrap();
    } else {
        reports
            .replace_unsigned_signing(
                request.clone(),
                [1; 32],
                ae_types::AccountPublicKey([2; 32]),
            )
            .unwrap();
    }
    let deadline = Instant::now() + std::time::Duration::from_secs(2);
    assert!(reports.deliver_signature_request(deadline).await.unwrap());
    assert_eq!(
        rx.recv(deadline).await.unwrap().message.info,
        Payload::Sign(request)
    );
    assert_eq!(reports.log.iter().map(|r| r.bytes).sum::<usize>(), BYTES);
    let before = reports.log.clone();
    let stage = |s: &Session| {
        let signature = s.prepare_signature(tag, signed).unwrap();
        s.prepare_peer_after(Some(signature), Direction::Sent, message)
            .unwrap()
    };
    drop(stage(&reports));
    assert!(reports.log.iter().eq(before.iter()));
    let accepted = stage(&reports);
    reports.commit_history(accepted);
    assert!(
        reports
            .log
            .iter()
            .skip(3)
            .eq(before.iter().skip(1).take(BYTES / MESSAGE - 1))
    );
    let rows: Vec<_> = reports
        .log
        .iter()
        .take(3)
        .map(|r| r.entry.tag.as_str())
        .collect();
    assert_eq!(rows, [message.name(), "signed", "sign"]);
    assert!(reports.log.iter().map(|row| row.bytes).sum::<usize>() <= BYTES);
}

#[test]
fn mutual_close_offers_and_sent_ack_keep_the_exact_frame_at_capacity() {
    let frame = codec::Signed {
        channel_id: &[4; 32],
        block_hash: &[5; 32],
        tx: &[6; 512],
    };
    for direction in [Direction::Sent, Direction::Received] {
        check_peer_history(direction, codec::Message::Shutdown(frame.clone()));
    }
    check_peer_history(Direction::Sent, codec::Message::ShutdownAck(frame));
}

#[test]
fn local_adjustment_offers_keep_the_exact_frame_at_capacity() {
    let created = codec::Created {
        channel_id: &[1; 32],
        block_hash: &[2; 32],
        tx: &[3; 512],
        updates: vec![&[4; 128], b"memo"],
    };
    check_peer_history(
        Direction::Sent,
        codec::Message::DepositCreated(created.clone()),
    );
    check_peer_history(Direction::Sent, codec::Message::WithdrawCreated(created));
}

#[test]
fn snapshot_solo_command_at_capacity_can_be_abandoned_before_eligibility_is_known() {
    let (mut reports, _rx) = Session::new(Policy::default(), None).unwrap();
    for room in [256, 255, 0] {
        reports.log = Window::new(4).unwrap();
        reports.log_close_error("old").unwrap();
        let mut large = reports.log.iter().next().unwrap().clone();
        large.bytes = BYTES - large.bytes - room;
        reports.log.add(large);
        let before = reports.log.clone();
        drop(reports.prepare_snapshot_solo().unwrap());
        assert!(reports.log.iter().eq(before.iter()));
        reports.commit_history(reports.prepare_snapshot_solo().unwrap());
        let mut rows = reports.log.iter();
        let command = rows.next().unwrap();
        assert_eq!(command.entry.operation, "rcv");
        assert_eq!(command.entry.tag, "snapshot_solo");
        assert_eq!(command.entry.value.as_ref(), &HistoryValue::SnapshotSolo);
        assert_eq!(command.bytes, 256);
        assert!(rows.eq(before.iter().take(1 + usize::from(room == 256))));
    }
}

#[tokio::test]
async fn unilateral_signing_keeps_the_request_and_stages_the_reply_at_capacity() {
    use signing::Tag;
    let solo: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../../ae-channels/tests/fixtures/erlang_channel_solo_service.json"
    ))
    .unwrap();
    let force: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../../ae-channels/tests/fixtures/erlang_channel_force_command.json"
    ))
    .unwrap();
    for tag in [
        Tag::CloseSolo,
        Tag::SnapshotSolo,
        Tag::ForceProgress,
        Tag::Slash,
        Tag::Settle,
    ] {
        let row = if tag == Tag::ForceProgress {
            &force["cases"][0]["result"]
        } else {
            solo["signed"]
                .as_array()
                .unwrap()
                .iter()
                .find(|row| row["tag"] == tag.name())
                .unwrap()
        };
        let raw = hex::decode(row["signed"].as_str().unwrap()).unwrap();
        let signed = ae_execution::channels::state::Signed::decode(&raw).unwrap();
        let updates: Vec<_> = row["update"]
            .as_str()
            .into_iter()
            .map(|s| ae_tx::channels::Update::decode(&hex::decode(s).unwrap()).unwrap())
            .collect();
        let request = signing::Request::new(tag, &signed, &updates, [4; 32]).unwrap();
        let (mut reports, mut rx) = Session::new(Policy::default(), None).unwrap();
        // Give the oldest row the exact weight of the signing request so
        // the signature must stage its own eviction on a full window.
        let weight = request.weight() + tag.name().len() + 256;
        reports.log_close_error(&"x".repeat(weight - 256)).unwrap();
        let mut large = reports.log.iter().next().unwrap().clone();
        large.bytes = BYTES - weight;
        reports.log.add(large);
        reports
            .replace_unsigned_signing(
                request.clone(),
                [1; 32],
                ae_types::AccountPublicKey([2; 32]),
            )
            .unwrap();
        let deadline = Instant::now() + std::time::Duration::from_secs(2);
        assert!(reports.deliver_signature_request(deadline).await.unwrap());
        assert_eq!(
            rx.recv(deadline).await.unwrap().message.info,
            Payload::Sign(request)
        );
        let before = reports.log.clone();
        assert_eq!(before.iter().map(|r| r.bytes).sum::<usize>(), BYTES);
        drop(reports.prepare_signature(tag, &signed).unwrap());
        assert!(reports.log.iter().eq(before.iter()));
        reports.commit_history(reports.prepare_signature(tag, &signed).unwrap());
        let mut rows = reports.log.iter();
        let entry = rows.next().unwrap();
        assert_eq!(
            entry.entry.value.as_ref(),
            &HistoryValue::Signature {
                tag,
                transaction: raw.into()
            }
        );
        assert!(rows.eq(before.iter().take(1)));
        assert!(reports.log.iter().map(|r| r.bytes).sum::<usize>() <= BYTES);
    }
}

fn check_late_cast(
    tag: &str,
    value: HistoryValue,
    bytes: usize,
    discard: impl Fn(&mut Session) -> Result<(), Error>,
) {
    for room in [bytes, bytes - 1, 0] {
        let (mut reports, _rx) = Session::new(Policy::default(), None).unwrap();
        for (i, charge) in [(0, bytes), (1, BYTES - bytes - room)] {
            reports.log.add(Logged {
                entry: Entry {
                    operation: "evt".into(),
                    tag: "close".into(),
                    timestamp: (1, 0, i),
                    value: Arc::new(HistoryValue::Event(Event::CloseAtom(format!("old-{i}")))),
                },
                bytes: charge,
            });
        }
        let prior = reports.history_snapshot(&Query::default()).unwrap();
        discard(&mut reports).unwrap();
        let mut rows = reports.log.iter();
        let newest = rows.next().unwrap();
        assert_eq!(newest.bytes, bytes);
        assert_eq!(newest.entry.operation, "drop");
        assert_eq!(newest.entry.tag, tag);
        assert_eq!(newest.entry.value.as_ref(), &value);
        assert!(rows.eq(prior.entries().iter().take(1 + usize::from(room == bytes))));
        assert!(reports.log.iter().map(|r| r.bytes).sum::<usize>() <= BYTES);
        drop(prior);
        let query = Query::new(1, Some(vec!["drop".into()]), Some(vec![tag.into()])).unwrap();
        assert_eq!(
            reports.history_snapshot(&query).unwrap().entries(),
            std::slice::from_ref(newest)
        );
    }
}

#[test]
fn late_signature_at_capacity_keeps_the_transaction_and_state_specific_tag() {
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../../ae-channels/tests/fixtures/erlang_channel_mutual_prepare.json"
    ))
    .unwrap();
    let raw = hex::decode(fixture["cases"][0]["result"]["signed"].as_str().unwrap()).unwrap();
    let signed = ae_execution::channels::state::Signed::decode(&raw).unwrap();
    let tag = signing::Tag::Shutdown;
    for label in ["signed", "unknown"] {
        check_late_cast(
            label,
            HistoryValue::Signature {
                tag,
                transaction: raw.clone().into(),
            },
            raw.len() + 256,
            |s| s.log_dropped_signature(label, tag, &signed),
        );
    }
}

#[test]
fn late_signature_error_at_capacity_preserves_the_raw_code() {
    let tag = signing::Tag::ForceProgress;
    for label in ["signed", "unknown"] {
        check_late_cast(
            label,
            HistoryValue::SignatureError { tag, code: 42 },
            256,
            |s| s.log_dropped_signature_error(label, tag, 42),
        );
    }
}

#[test]
fn late_connection_notice_at_capacity_stays_an_unknown_drop() {
    check_late_cast(
        "unknown",
        HistoryValue::NoiseConnected,
        256,
        Session::log_dropped_noise_connected,
    );
}

async fn terminal_window(room: usize, info: bool) -> (Session, Receiver, Vec<Logged>) {
    let mut policy = Policy {
        log_keep: 300,
        ..Default::default()
    };
    policy.flags.set("info", info).unwrap();
    policy.flags.set("debug", true).unwrap();
    policy.flags.set("error", true).unwrap();
    let (mut session, receiver) = Session::new(policy, None).unwrap();
    session.set_channel([1; 32]).unwrap();
    fill_error_history(&mut session, [1; 32], room);
    let before = session.log.iter().cloned().collect();
    (session, receiver, before)
}

// Death and the debug envelope are mailbox messages. Neither takes up
// space in the snapshot. At one byte short only the oldest row must go.
async fn check_terminal_window(
    session: Session,
    mut receiver: Receiver,
    prior: &[Logged],
    tags: &[&str],
    exit: ExitReason,
    notice: Option<&str>,
    info: bool,
) {
    let deadline = Instant::now() + std::time::Duration::from_secs(3);
    let credits = session.bytes.clone();
    let expected: Vec<_> = session.log.iter().cloned().collect();
    assert_eq!(expected.len(), prior.len() + tags.len());
    assert_eq!(&expected[tags.len()..], prior);
    assert_eq!(
        expected
            .iter()
            .take(tags.len())
            .map(|r| r.entry.tag.as_str())
            .collect::<Vec<_>>(),
        tags
    );
    assert!(expected.iter().map(|r| r.bytes).sum::<usize>() <= BYTES);
    session.terminate(exit.clone(), deadline).await.unwrap();
    if let Some(text) = notice {
        assert_eq!(
            receiver.recv(deadline).await.unwrap().message.info,
            Payload::Info(text.into())
        );
    }
    if info {
        assert_eq!(
            receiver.recv(deadline).await.unwrap().message.info,
            Payload::Died(exit)
        );
    }
    let debug = receiver.recv(deadline).await.unwrap();
    assert_eq!(
        credits.available_permits(),
        BYTES - 256 - "debug".len() - LOG_HEADER
    );
    let Payload::Log(rows) = &debug.message.info else {
        panic!("missing terminal snapshot")
    };
    assert_eq!(rows.as_ref(), expected.as_slice());
    drop(debug);
    assert_eq!(credits.available_permits(), BYTES);
    assert!(matches!(receiver.recv(deadline).await, Err(Error::Closed)));
}

#[tokio::test]
async fn terminal_history_budget_preserves_timeout_and_disconnect_diagnostics() {
    for info in [true, false] {
        for short in [0, 1] {
            for state in [Some("awaiting_reestablish"), None] {
                let notice = info && state.is_some();
                let room = 256
                    + state.unwrap_or("timeout").len()
                    + if notice {
                        256 + "info".len() + "timeout".len()
                    } else {
                        0
                    };
                let (mut s, rx, prior) = terminal_window(room - short, info).await;
                s.log_closed_timeout(state).unwrap();
                if state.is_some() {
                    let deadline = Instant::now() + std::time::Duration::from_secs(3);
                    assert_eq!(
                        s.report("info", Payload::Info("timeout".into()), None, deadline)
                            .await
                            .unwrap(),
                        info
                    );
                }
                let tags: &[&str] = if notice {
                    &["info", "close"]
                } else {
                    &["close"]
                };
                let exit =
                    ExitReason::Atom(if state.is_some() { "normal" } else { "timeout" }.into());
                check_terminal_window(
                    s,
                    rx,
                    &prior[..prior.len() - short],
                    tags,
                    exit,
                    notice.then_some("timeout"),
                    info,
                )
                .await;
            }
            let (mut s, rx, prior) = terminal_window(256 + 320 - short, info).await;
            s.observe_peer_down(ae_channels::lifecycle::Disconnect::Stop);
            check_terminal_window(
                s,
                rx,
                &prior[..prior.len() - short],
                &["close", "disconnect"],
                ExitReason::Atom("disconnect".into()),
                None,
                info,
            )
            .await;
        }
    }
}

#[tokio::test]
async fn terminal_history_budget_counts_only_committed_close_and_report_rows() {
    use ae_channels::lifecycle::Stop;
    for short in [0, 1] {
        let (mut s, rx, prior) = terminal_window(256 + "protocol_error".len() - short, true).await;
        s.log_protocol_error().unwrap();
        check_terminal_window(
            s,
            rx,
            &prior[..prior.len() - short],
            &["close"],
            ExitReason::Atom("protocol_error".into()),
            None,
            true,
        )
        .await;
        for stop in [Stop::ClosedConfirmed, Stop::UnexpectedTransaction] {
            let error = stop == Stop::UnexpectedTransaction;
            let tag = if error { "error" } else { "info" };
            let reason = stop.report();
            let room = 256 + reason.len() + 256 + tag.len() + reason.len();
            let (mut s, rx, prior) = terminal_window(room - short, true).await;
            s.begin_closed_stop(stop).unwrap();
            let deadline = Instant::now() + std::time::Duration::from_secs(3);
            s.report(tag, Payload::Info(reason.into()), None, deadline)
                .await
                .unwrap();
            let exit = if error {
                ExitReason::Error(reason.into())
            } else {
                ExitReason::Atom("normal".into())
            };
            check_terminal_window(
                s,
                rx,
                &prior[..prior.len() - short],
                &[tag, "close"],
                exit,
                Some(reason),
                true,
            )
            .await;
        }
    }
}
