use super::*;
use ae_types::{AccountPublicKey, Hash256};
mod codec_fixture {
    include!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../ae-channels/tests/support/codec.rs"
    ));
}

fn logical_fixture() -> Value {
    let packed: Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/erlang_channel_logical_history.json"
    )))
    .unwrap();
    codec_fixture::unpack(&packed["root"], packed["values"].as_array().unwrap())
}

#[test]
fn original_logical_history_survives_lossy_wire_encoding_for_all_message_kinds() {
    let fixture = logical_fixture();
    let rows = fixture["cases"].as_array().unwrap();
    assert_eq!(rows.len(), 400);
    let mut kinds = std::collections::BTreeSet::new();
    let mut capacity_rejections = 0;
    let mut formatted = 0;
    for row in rows {
        let input = &row["input"];
        let kind = input["kind"].as_str().unwrap();
        kinds.insert(kind);
        let retained = {
            let body = codec_fixture::Body::new(&input["message"]);
            let message = body.message(kind);
            if input["index"] == 297 {
                // The original accepts 16385 empty updates. The node's
                // explicit retention/intake limit is 16384 updates.
                assert_eq!(
                    input["message"]["data"]["updates"]
                        .as_array()
                        .unwrap()
                        .len(),
                    16385
                );
                assert!(matches!(
                    PeerMessage::new(&message),
                    Err(Error::Codec(codec::Error::ResourceLimit))
                ));
                capacity_rejections += 1;
                continue;
            }
            let retained = PeerMessage::new(&message).unwrap();
            assert_eq!(retained.message().unwrap(), message);
            retained
        };
        assert_eq!(
            retained.encoded().unwrap(),
            hex::decode(input["wire"].as_str().unwrap()).unwrap(),
            "wire {} {kind}",
            input["index"]
        );
        let row = serde_json::json!({
            "name": format!("{} {kind}", input["index"]),
            "operation": row["operation"],
            "tag": kind,
            "time": [0, 0, 0],
            "result": row["result"],
        });
        compare(&row, &logged(&row, HistoryValue::Peer(retained)));
        formatted += 1;
    }
    assert_eq!(kinds.len(), 25);
    assert_eq!((formatted, capacity_rejections), (398, 2));
}

#[test]
fn logical_peer_history_preflights_aggregate_conversion_work() {
    let fixture = logical_fixture();
    let rows = fixture["resource_cases"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    for row in rows {
        let body = codec_fixture::Body::new(&row["message"]);
        let retained = PeerMessage::new(&body.message(row["kind"].as_str().unwrap())).unwrap();
        let mut work = WORK;
        assert!(matches!(
            peer(retained.message().unwrap(), &mut work),
            Err(FormatError::Capacity)
        ));
        assert_eq!(work, WORK);
    }
    let id = [1; 32];
    let ordinary = codec::Message::UpdateError(codec::Rejected {
        channel_id: &id,
        round: num_bigint::BigInt::from_bytes_be(num_bigint::Sign::Minus, &[255; 64]),
        error_code: 1.into(),
    });
    let mut work = WORK;
    peer_work(&ordinary, &mut work).unwrap();
    let mut exact = WORK - work;
    assert!(peer(ordinary.clone(), &mut exact).is_ok());
    assert_eq!(exact, 0);
    assert!(matches!(
        peer(ordinary, &mut exact),
        Err(FormatError::Capacity)
    ));
    let huge = codec::Message::UpdateError(codec::Rejected {
        channel_id: &id,
        round: num_bigint::BigInt::from_bytes_be(num_bigint::Sign::Minus, &[255; 8193]),
        error_code: 1.into(),
    });
    let mut work = WORK;
    assert!(matches!(peer(huge, &mut work), Err(FormatError::Capacity)));
    assert_eq!(work, WORK);
}

fn fixture() -> Value {
    serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/erlang_channel_history_json.json"
    )))
    .unwrap()
}
fn key(n: u8) -> [u8; 32] {
    let mut b = [0; 32];
    b[31] = n;
    b
}
fn logged(row: &Value, value: HistoryValue) -> Logged {
    Logged {
        entry: Entry {
            operation: row["operation"].as_str().unwrap().into(),
            tag: row["tag"].as_str().unwrap().into(),
            timestamp: (
                row["time"][0].as_u64().unwrap(),
                row["time"][1].as_u64().unwrap() as u32,
                row["time"][2].as_u64().unwrap() as u32,
            ),
            value: Arc::new(value),
        },
        bytes: 1024,
    }
}
fn compare(row: &Value, log: &Logged) {
    let mut work = WORK;
    let actual = entry(log, &mut work);
    if row.get("exception").is_some() {
        assert_eq!(row["exception"], "error");
        assert!(
            matches!(actual, Err(FormatError::NativeCase)),
            "{}: {actual:?}",
            row["name"]
        );
    } else {
        let actual = actual.unwrap().into_iter().collect::<Vec<_>>();
        assert_eq!(
            Value::Array(actual),
            row["result"],
            "{} / {}",
            row["name"],
            row["operation"]
        );
    }
}
#[test]
fn original_peer_history_formats_all_wire_messages_and_timestamps() {
    let f = fixture();
    let rows = f["peers"].as_array().unwrap();
    assert_eq!(rows.len(), 150);
    for row in rows {
        let raw = hex::decode(row["wire"].as_str().unwrap()).unwrap();
        compare(
            row,
            &logged(
                row,
                HistoryValue::Peer(
                    PeerMessage::new(&codec::decode(&raw, Default::default()).unwrap()).unwrap(),
                ),
            ),
        );
    }
}
#[test]
fn original_report_request_and_hidden_history_preserves_native_quirks() {
    let f = fixture();
    let raw = hex::decode(f["signed"].as_str().unwrap()).unwrap();
    for row in f["reports"].as_array().unwrap() {
        let name = row["name"].as_str().unwrap();
        let info = match name {
            "info" => Payload::Info("open".into()),
            "funding_info" => Payload::Info("funding_created".into()),
            "fsm_up" => Payload::FsmUp(cache::Token::from_bytes(key(5))),
            "error" => Payload::Info("invalid_reestablish".into()),
            "debug" => Payload::Info("hello".into()),
            "update" | "leave" => Payload::Signed(raw.clone().into()),
            "on_chain_tx" => Payload::OnChain {
                transaction: raw.clone().into(),
                transaction_type: "channel_create_tx".into(),
                info: "channel_changed".into(),
            },
            "conflict" => Payload::Conflict {
                channel: key(9),
                round: "123456789012345678901234567890".parse().unwrap(),
                code: 1,
            },
            "depth" => Payload::MinimumDepth {
                event: "minimum_depth_achieved".into(),
                transaction_type: "channel_deposit_tx".into(),
                transaction: Hash256(key(7)),
            },
            "message" | "message_binary" => Payload::Message {
                from: key(1).into(),
                to: key(2).into(),
                info: if name == "message" {
                    b"hello".to_vec()
                } else {
                    vec![255, 0, 128]
                }
                .into(),
            },
            _ => panic!("fixture report"),
        };
        let message = Report {
            kind: core::Kind::Report,
            tag: row["tag"].as_str().unwrap().into(),
            info,
            notice: (name == "depth").then(|| "already_assumed".into()),
            channel: Some(key(9)),
            fsm_id: (name == "funding_info").then(|| cache::Token::from_bytes(key(5))),
        };
        compare(row, &logged(row, HistoryValue::Report(Arc::new(message))));
    }
    let signed = ae_execution::channels::state::Signed::decode(&raw).unwrap();
    for row in f["requests"].as_array().unwrap() {
        let updates = if row["name"] == "sign_empty" {
            vec![]
        } else {
            vec![ae_tx::channels::Update::Transfer {
                from: AccountPublicKey(key(1)),
                to: AccountPublicKey(key(2)),
                amount: 1.into(),
            }]
        };
        let request =
            signing::Request::new(signing::Tag::Update, &signed, &updates, [0; 32]).unwrap();
        compare(
            row,
            &logged(
                row,
                HistoryValue::Report(Arc::new(Report::signing(
                    "update".into(),
                    Payload::Sign(request),
                    Some(key(9)),
                ))),
            ),
        );
    }
    for row in f["hidden"].as_array().unwrap() {
        compare(
            row,
            &logged(
                row,
                HistoryValue::Event(Event::CloseError("bad_signature".into())),
            ),
        );
    }
}
#[test]
fn original_history_parameter_types_enums_and_integer_coercions() {
    let f = fixture();
    let rows = f["params"].as_array().unwrap();
    assert_eq!(rows.len(), 13);
    for row in rows {
        assert_eq!(
            Query::from_params(&row["params"]).is_ok(),
            row["accepted"].as_bool().unwrap(),
            "{}",
            row["params"]
        );
    }
    for (value, n) in [
        (serde_json::json!(0), 0),
        (serde_json::json!(-100), 1),
        (serde_json::json!("+0005"), 5),
        (serde_json::json!("99999999999999999999999999"), i64::MAX),
        (serde_json::json!(format!("{}1", "0".repeat(100))), 1),
    ] {
        assert_eq!(
            Query::from_params(&serde_json::json!({"n":value}))
                .unwrap()
                .n,
            n
        );
    }
    let numeric: Value = serde_json::from_str(&format!(r#"{{"n":{}}}"#, "1".repeat(4097))).unwrap();
    assert!(matches!(
        Query::from_params(&numeric),
        Err(QueryError::Capacity)
    ));
    for text in [
        format!("{}x", "9".repeat(4097)),
        format!("-{}.0", "9".repeat(4097)),
        format!("{}+2", "0".repeat(4096)),
    ] {
        assert_eq!(
            Query::from_params(&serde_json::json!({"n":text})).unwrap_err(),
            QueryError::Invalid("n")
        );
    }
    let repeated = Query::from_params(&serde_json::json!({"type":vec!["rpt";65]})).unwrap();
    assert_eq!(repeated.operations, Some(vec!["rpt".to_owned()]));
    assert!(matches!(
        Query::new(10, Some(vec!["rpt".to_owned(); 65]), None),
        Err(QueryError::Capacity)
    ));
    for (key, valid, invalid) in [
        ("type", "rpt", serde_json::json!("info")),
        ("tag", "info", serde_json::json!("rpt")),
        ("tag", "info", serde_json::json!(0)),
    ] {
        let mut values = vec![serde_json::json!(valid); 65];
        values.push(invalid);
        assert_eq!(
            Query::from_params(&serde_json::json!({(key):values})).unwrap_err(),
            QueryError::Invalid(key)
        );
    }
}
#[tokio::test]
async fn history_snapshots_retain_byte_credits_and_filter_before_formatting() {
    let (mut session, mut receiver) = Session::new(Policy::default(), None).unwrap();
    let deadline = Instant::now() + std::time::Duration::from_secs(1);
    session
        .report("info", Payload::Info("open".into()), None, deadline)
        .await
        .unwrap();
    drop(receiver.recv(deadline).await.unwrap());
    session.log_close_error("test").unwrap();
    let query = Query::new(1, None, None).unwrap();
    let snapshot = session.history_snapshot(&query).unwrap();
    assert_eq!(snapshot.entries().len(), 1);
    assert_eq!(snapshot.json(2).unwrap(), b"[]");
    assert!(matches!(snapshot.json(1), Err(FormatError::Capacity)));
    let credits = session.history_bytes.available_permits();
    assert!(credits < BYTES);
    drop(snapshot);
    assert_eq!(session.history_bytes.available_permits(), BYTES);
    let query = Query::from_params(&serde_json::json!({"n":"+1","type":["rpt"]})).unwrap();
    let snapshot = session.history_snapshot(&query).unwrap();
    let output = snapshot.json(4096).unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&output).unwrap()[0]["info"]["event"],
        api::encode(ApiType::Bytearray, b"open")
    );
    assert!(matches!(
        snapshot.json(output.len() - 1),
        Err(FormatError::Capacity)
    ));
    assert_eq!(snapshot.json(output.len()).unwrap(), output);
    drop(session);
    assert_eq!(snapshot.json(output.len()).unwrap(), output);
}

fn check_sent_message(channel: Option<&[u8; 32]>, channel_id: &str, message: &str) {
    let (mut session, _receiver) = Session::new(Policy::default(), None).unwrap();
    let (me, other) = (key(1), key(2));
    let outgoing = crate::channels::message::Outgoing::new(
        &me,
        &other,
        None,
        &Arc::from(other.as_slice()),
        &Arc::from(message.as_bytes()),
        false,
    )
    .unwrap();
    outgoing
        .send(&mut session, channel, None, Instant::now())
        .unwrap();
    let query = Query::from_params(&serde_json::json!({"type":["snd"],"n":1})).unwrap();
    let snapshot = session.history_snapshot(&query).unwrap();
    let [logged] = snapshot.entries() else {
        panic!("expected one sent message")
    };
    assert!(matches!(
        (channel, logged.entry.value.as_ref()),
        (None, HistoryValue::UnboundMessage { .. }) | (Some(_), HistoryValue::Peer(_))
    ));
    let bytes = snapshot.json(4096).unwrap();
    assert_eq!(snapshot.json(bytes.len()).unwrap(), bytes);
    assert!(matches!(
        snapshot.json(bytes.len() - 1),
        Err(FormatError::Capacity)
    ));
    let rows: Value = serde_json::from_slice(&bytes).unwrap();
    // Compare with the original fold_history output before and after channel assignment.
    let expected = serde_json::json!({
        "type": "send",
        "tag": "inband_msg",
        "info": {
            "from": "ak_Yg8fyUD7UnDdq6iwehkUSGB1iJLHgV8UBgSpAHFkUL5GEcJHRTNDFhCQ7nN5",
            "to": "ak_Yg8fyUD7UnDdq6iwehkUSGB1iJLHgV8UBgSpAHFkUL5GEcKBa9mKgaKtkJvP",
            "info": message,
            "channel_id": channel_id
        },
        "time": timestamp(logged.entry.timestamp).unwrap()
    });
    assert_eq!(rows, serde_json::json!([expected]));
    for (ts, utc) in [
        ((0, 0, 0), "1970-01-01T00:00:00Z"),
        ((1700, 123456, 1), "2023-11-16T08:30:56.000001Z"),
    ] {
        let mut fixed = logged.clone();
        fixed.entry.timestamp = ts;
        let mut expected = expected.clone();
        expected["time"] = Value::from(utc);
        let mut work = WORK;
        assert_eq!(entry(&fixed, &mut work).unwrap(), Some(expected));
    }
}

#[test]
fn sent_message_history_before_channel_assignment_encodes_the_fallback() {
    for message in ["hello", "", "Good morning"] {
        check_sent_message(None, "ch_5D1ZjCyUasfacjLRmEuDWEH1J", message);
    }
}

#[test]
fn sent_message_history_with_channel_assignment_keeps_both_passes() {
    for message in ["hello", "", "Good morning"] {
        check_sent_message(
            Some(&key(3)),
            "ch_ZKdNxojEqHpJnT5PgN3Pmn86ZUotFAJsK6MfLgpSXdc4NCy7PgQuJgTqm8sF",
            message,
        );
    }
}

#[test]
fn unmatched_closed_depth_preserves_the_discarded_cast_only_in_raw_history() {
    use ae_channels::lifecycle::{ClosedEvent, closed_depth};
    let native: Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../ae-channels/tests/fixtures/erlang_channel_lifecycle.json"
    )))
    .unwrap();
    let expected = Hash256(key(42));
    let mut dropped = 0;
    for row in native["closed"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["event"] == "depth")
    {
        let channel_id = key(row["channel"].as_u64().unwrap().try_into().unwrap());
        let tag = row["tag"].as_str().unwrap().to_owned();
        let transaction = Some(if row["same"] == true {
            expected
        } else {
            Hash256(key(123))
        });
        if closed_depth(expected, transaction, channel_id == key(9), &tag) != ClosedEvent::Keep {
            assert_eq!(row["result"]["next"], "normal");
            continue;
        }
        let (mut session, _receiver) = Session::new(Policy::default(), None).unwrap();
        session
            .log_dropped_depth(channel_id, transaction, tag.clone())
            .unwrap();
        assert_eq!(row["result"]["messages"], serde_json::json!([]));
        let snapshot = session.history_snapshot(&Query::default()).unwrap();
        let [entry] = snapshot.entries() else {
            panic!("one dropped notification")
        };
        assert_eq!(entry.entry.operation, "drop");
        assert_eq!(
            serde_json::json!([entry.entry.tag]),
            row["result"]["log_tags"]
        );
        assert_eq!(
            entry.entry.value.as_ref(),
            &HistoryValue::DroppedDepth {
                channel_id,
                transaction,
                tag
            }
        );
        assert_eq!(snapshot.json(256).unwrap(), b"[]");
        dropped += 1;
    }
    assert_eq!(dropped, 7);
}

fn restored_channel() -> (ae_chain::channel::report::Change, Value) {
    use ae_chain::channel::{
        Channel,
        report::{Change, ChangeKind, Latest},
    };
    // Exercise formatting with the captured native channel and signed
    // transaction objects. The service test covers a real rollback.
    let native: Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../ae-chain/tests/fixtures/erlang_http_channels.json"
    )))
    .unwrap();
    let row = &native["dispatcher"][0];
    let raw = hex::decode(row["channels"][0][1].as_str().unwrap()).unwrap();
    let id = key(1);
    let tx = hex::decode(fixture()["signed"].as_str().unwrap()).unwrap();
    let change = Change {
        kind: ChangeKind::Changed,
        channel_id: id,
        channel: Arc::new(Channel::deserialize(id, &raw).unwrap()),
        latest: Latest {
            block: Hash256(key(4)),
            transaction: Arc::new(ae_execution::channels::state::Signed::decode(&tx).unwrap()),
        },
    };
    (change, row["body"].clone())
}

fn unlock_callback(changed: bool) -> ae_chain::channel::report::Unlocked {
    use ae_chain::channel::{
        Channel,
        report::{Latest, Previous, Signed, Status, Unlocked, Version},
    };
    // Original watcher at height 52, lock through 51. Only the changed
    // status carries the earlier close transaction at height 41.
    let id = hex::decode("98d7bf94fd9d9f65473441f0004b949547d85bbfb19518694b82fb78907ff154")
        .unwrap()
        .try_into()
        .unwrap();
    let raw = hex::decode(concat!(
        "f8743a03a1014cb5abf6ad79fbf5abbccafcc269d85cd2651ed4b885b5869f24",
        "1aedf0a5ba29a1017422b9887598068e32c4448a949adb290d0f4e35b9e01b0e",
        "e5f1a1e600fe26748196643207c0c0a0631f8b43dc79717b6c9128c258f41825",
        "94c566495363545c07e2dbffac29a2e501000a338080",
    ))
    .unwrap();
    let channel = Arc::new(Channel::deserialize(id, &raw).unwrap());
    assert_eq!(channel.serialize().unwrap(), raw);
    let previous = if changed {
        Previous::Unknown
    } else {
        Previous::Version(Version::of(&channel))
    };
    let mut status = Status::basic(channel, &previous);
    if changed {
        let tx = hex::decode(concat!(
            "f8a30b01f842b8409931dd3cc85c052774879a8639644ac6d52ce3044614dc09",
            "ba6178b32664a829d51ac01b9e8a4f73fc907b0731bf33f0187b18d42ef41392",
            "abdd1cf11ab2110eb85bf8593601a10698d7bf94fd9d9f65473441f0004b9495",
            "47d85bbfb19518694b82fb78907ff154a1014cb5abf6ad79fbf5abbccafcc269",
            "d85cd2651ed4b885b5869f241aedf0a5ba298089c83c01c0c0c0c0c0c00085e8",
            "d4a5100002",
        ))
        .unwrap();
        let transaction = Arc::new(Signed::decode(&tx).unwrap());
        assert_eq!(transaction.encode(), tx);
        status.latest = Some(Latest {
            block: Hash256(key(41)),
            transaction,
        });
    }
    Unlocked {
        channel_id: id,
        block: Hash256(key(52)),
        status,
    }
}

#[test]
fn channel_unlocked_keeps_nested_status_and_formats_native_receive_fallback() {
    assert!(matches!(
        Query::from_params(&serde_json::json!({"tag":["channel_unlocked"]})),
        Err(QueryError::Invalid("tag"))
    ));
    let received = Query::from_params(&serde_json::json!({"type":["rcv"],"n":1})).unwrap();
    for changed in [false, true] {
        let callback = unlock_callback(changed);
        let status = &callback.status;
        let channel = status.channel.serialize().unwrap();
        let latest = status.latest.as_ref().map(|tx| tx.transaction.encode());
        let weight = 512 + channel.len() + latest.as_ref().map_or(0, Vec::len);
        let (mut session, _receiver) = Session::new(Policy::default(), None).unwrap();
        session.change_log_keep(4).unwrap();
        session.log_channel_unlocked(&callback).unwrap();
        let snapshot = session.history_snapshot(&received).unwrap();
        assert_eq!(snapshot.entries().len(), 1);
        let mut row = snapshot.entries()[0].clone();
        assert_eq!(row.bytes, weight);
        assert_eq!(
            *row.entry.value,
            HistoryValue::ChannelUnlocked {
                channel_id: callback.channel_id,
                block: Hash256(key(52)),
                channel: channel.into(),
                changed,
                latest: latest.map(|bytes| (Hash256(key(41)), bytes.into())),
            }
        );
        row.entry.timestamp = (0, 0, 0);
        let mut work = WORK;
        assert_eq!(
            entry(&row, &mut work).unwrap().unwrap(),
            serde_json::json!({
                "type":"receive", "tag":"channel_unlocked",
                "time":"1970-01-01T00:00:00Z", "info":"encode_error"
            })
        );
        let output = snapshot.json(65536).unwrap();
        assert!(matches!(
            snapshot.json(output.len() - 1),
            Err(FormatError::Capacity)
        ));
    }
}

#[test]
fn discarded_unlock_preserves_the_watcher_payload_and_stays_out_of_json() {
    for changed in [false, true] {
        let mut callback = unlock_callback(changed);
        let (mut session, _receiver) = Session::new(Policy::default(), None).unwrap();
        session.change_log_keep(4).unwrap();
        session.log_channel_unlocked(&callback).unwrap();
        session.log_dropped_unlock(&callback).unwrap();
        let rows = session.history(3, None, None);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].entry.operation, "drop");
        assert_eq!(rows[0].entry.tag, "channel_unlocked");
        assert_eq!(rows[1].entry.operation, "rcv");
        assert_eq!(rows[0].entry.value, rows[1].entry.value);
        assert_eq!(rows[0].bytes, rows[1].bytes);
        let query = Query::new(2, Some(vec!["drop".into()]), None).unwrap();
        let snapshot = session.history_snapshot(&query).unwrap();
        assert_eq!(snapshot.entries().len(), 1);
        assert_eq!(snapshot.json(4096).unwrap(), b"[]");

        // An oversized diagnostic cannot displace an earlier valid entry.
        let prior = session.history(3, None, None)[0].clone();
        Arc::make_mut(&mut callback.status.channel)
            .state_hash
            .resize(MESSAGE + 1, 0);
        session.log_dropped_unlock(&callback).unwrap();
        assert_eq!(session.history(3, None, None)[0], &prior);
        assert_eq!(session.log.len(), 2);
    }
}

#[test]
fn channel_unlocked_counts_the_latest_transaction_and_fails_atomically() {
    let mut callback = unlock_callback(true);
    let status = &callback.status;
    let channel = status.channel.serialize().unwrap();
    let latest = status.latest.as_ref().unwrap().transaction.encode();
    let weight = 512 + channel.len() + latest.len();
    let (mut session, _receiver) = Session::new(Policy::default(), None).unwrap();
    session.change_log_keep(4).unwrap();
    let mut prior = Logged {
        entry: Entry {
            operation: "evt".into(),
            tag: "prior".into(),
            timestamp: (1, 0, 0),
            value: Arc::new(HistoryValue::Event(Event::PeerDisconnected)),
        },
        bytes: BYTES - weight + 1,
    };
    // One byte short evicts the oldest row. An exact fit retains both.
    session.log.add(prior.clone());
    session.log_channel_unlocked(&callback).unwrap();
    let receipt = session.log.pop().unwrap();
    assert_eq!(receipt.entry.tag, "channel_unlocked");
    assert_eq!(receipt.bytes, weight);
    assert!(session.log.is_empty());
    prior.bytes -= 1;
    session.log.add(prior);
    session.log_channel_unlocked(&callback).unwrap();
    assert_eq!(session.log.len(), 2);
    // Leave enough space that only the per-row limit can reject the next event.
    assert_eq!(session.log.pop_oldest().unwrap().entry.tag, "prior");
    let previous = session.history(1, None, None)[0].clone();
    Arc::make_mut(&mut callback.status.channel)
        .state_hash
        .resize(MESSAGE + 1, 0);
    assert!(matches!(
        session.log_channel_unlocked(&callback),
        Err(Error::Capacity)
    ));
    assert_eq!(session.history(2, None, None), vec![&previous]);
}

#[test]
fn zombie_history_encodes_the_watcher_fields_twice_and_channel_map_once() {
    let (change, body) = restored_channel();
    let id = change.channel_id;
    let tx = change.latest.transaction.encode();
    let (mut session, _receiver) = Session::new(Policy::default(), None).unwrap();
    session.change_log_keep(3).unwrap();
    session.log_zombie_channel(&change).unwrap();
    let snapshot = session.history_snapshot(&Query::default()).unwrap();
    assert_eq!(snapshot.entries().len(), 2);
    let output = snapshot.json(65536).unwrap();
    let reply: Value = serde_json::from_slice(&output).unwrap();
    assert_eq!(reply.as_array().unwrap().len(), 1);
    assert_eq!(reply[0]["type"], "receive");
    assert_eq!(reply[0]["tag"], "channel_changed");
    let twice = |kind, bytes: &[u8]| api::encode(kind, api::encode(kind, bytes).as_bytes());
    assert_eq!(
        reply[0]["info"],
        serde_json::json!({
            "chan_id": twice(ApiType::Channel, &id),
            "tx_hash": twice(ApiType::TxHash, &change.transaction_hash().0),
            "block_hash": twice(ApiType::MicroBlockHash, &change.latest.block.0),
            "tx": twice(ApiType::Transaction, &tx),
            "channel": body,
        })
    );
    let mut work = 3 * id_work(&id);
    assert!(matches!(
        entry(&snapshot.entries()[1], &mut work),
        Err(FormatError::Capacity)
    ));
    assert!(matches!(
        snapshot.json(output.len() - 1),
        Err(FormatError::Capacity)
    ));
    drop(snapshot);
    assert_eq!(session.history_bytes.available_permits(), BYTES);
}

#[test]
fn watcher_history_preserves_disabled_reports_and_rejects_oversized_rows_atomically() {
    use ae_chain::channel::report::ChangeKind;
    for kind in [ChangeKind::Changed, ChangeKind::Closing] {
        let (mut change, body) = restored_channel();
        change.kind = kind;
        let mut policy = Policy::default();
        policy.flags.set("on_chain_tx", false).unwrap();
        policy.flags.set("info", false).unwrap();
        let (_, weight) = Session::watcher_change(&change).unwrap();
        for room in [0, weight - 1, weight] {
            let mut change = change.clone();
            let (mut session, _receiver) = Session::new(policy.clone(), None).unwrap();
            session.change_log_keep(4).unwrap();
            session.log.add(Logged {
                entry: Entry {
                    operation: "evt".into(),
                    tag: "prior".into(),
                    timestamp: (1, 0, 0),
                    value: Arc::new(HistoryValue::Event(Event::PeerDisconnected)),
                },
                bytes: BYTES - room,
            });
            session
                .log_reported_change(
                    &change,
                    &change.latest.transaction,
                    "channel_changed",
                    Some("closing"),
                )
                .unwrap();
            let rows = session.history(4, None, None);
            let kept = 1 + usize::from(room == weight);
            assert_eq!(rows.len(), kept);
            assert_eq!(rows[0].bytes, weight);
            if room == weight {
                assert_eq!(rows[1].entry.tag, "prior");
            }
            let received = Query::new(1, Some(vec!["rcv".into()]), None).unwrap();
            let row = session.history_snapshot(&received).unwrap();
            assert_eq!(row.entries().len(), 1);
            let raw = row.json(65536).unwrap();
            let result: Value = serde_json::from_slice(&raw).unwrap();
            let tag = match kind {
                ChangeKind::Changed => "channel_changed",
                ChangeKind::Closing => "channel_closing",
            };
            assert_eq!(result[0]["type"], "receive");
            assert_eq!(result[0]["tag"], tag);
            assert_eq!(result[0]["info"]["channel"], body);
            // A new row that is too large must leave all retained entries intact.
            drop(row);
            Arc::make_mut(&mut change.channel)
                .state_hash
                .resize(MESSAGE + 1, 0);
            assert!(matches!(
                session.log_channel_change(&change),
                Err(Error::Capacity)
            ));
            assert_eq!(session.log.len(), kept);
            let after = session.history_snapshot(&received).unwrap();
            assert_eq!(after.json(65536).unwrap(), raw);
        }
    }
}

#[tokio::test]
async fn closed_watch_reports_survive_full_history_and_oversized_changes() {
    use ae_channels::lifecycle::Stop;
    let deadline = Instant::now() + std::time::Duration::from_secs(5);
    for (stop, oversized, keep, info) in [
        (Stop::ClosedConfirmed, false, 8, true),
        (Stop::UnexpectedTransaction, false, 8, true),
        (Stop::ZombieChannel, false, 8, true),
        (Stop::ZombieChannel, true, 8, true),
        (Stop::ZombieChannel, false, 0, true),
        (Stop::ZombieChannel, false, 8, false),
    ] {
        let mut policy = Policy {
            log_keep: keep,
            ..Default::default()
        };
        let tag = if stop == Stop::UnexpectedTransaction {
            "error"
        } else {
            "info"
        };
        policy.flags.set("error", true).unwrap();
        policy.flags.set("debug", true).unwrap();
        policy.flags.set("info", info).unwrap();
        let (mut session, mut receiver) = Session::new(policy, None).unwrap();
        // Synthetic byte weights fill the local history. When info is
        // disabled, leave exactly enough room for the receive, close and
        // debug overhead. A disabled report must not evict an extra entry.
        let reserve = if info {
            0
        } else {
            let (_, received) = Session::watcher_change(&restored_channel().0).unwrap();
            received + 256 + stop.report().len() + 256 + "debug".len() + 64
        };
        for i in 0..2 {
            session.log.add(Logged {
                entry: Entry {
                    operation: "evt".into(),
                    tag: "prior".into(),
                    timestamp: (1, 0, i),
                    value: Arc::new(HistoryValue::Event(Event::PeerDisconnected)),
                },
                bytes: if i == 0 { BYTES - 256 - reserve } else { 256 },
            });
        }
        session.begin_closed_stop(stop).unwrap();
        let reason = stop.report();
        assert_eq!(
            session
                .report(tag, Payload::Info(reason.into()), None, deadline)
                .await
                .unwrap(),
            info
        );
        let exit = if stop == Stop::ZombieChannel {
            let (mut change, _) = restored_channel();
            if oversized {
                Arc::make_mut(&mut change.channel)
                    .state_hash
                    .resize(MESSAGE, 0);
                assert!(matches!(
                    Session::watcher_change(&change),
                    Err(Error::Capacity)
                ));
                Arc::make_mut(&mut change.channel).state_hash.push(0);
            }
            session.log_zombie_channel(&change).unwrap();
            ExitReason::Atom(reason.into())
        } else if stop == Stop::UnexpectedTransaction {
            ExitReason::Error(reason.into())
        } else {
            ExitReason::Atom("normal".into())
        };
        session.terminate(exit.clone(), deadline).await.unwrap();
        if info {
            assert_eq!(
                receiver.recv(deadline).await.unwrap().message.info,
                Payload::Info(reason.into())
            );
            assert_eq!(
                receiver.recv(deadline).await.unwrap().message.info,
                Payload::Died(exit)
            );
        }
        let msg = receiver.recv(deadline).await.unwrap();
        let Payload::Log(rows) = &msg.message.info else {
            panic!("expected debug snapshot");
        };
        let expected = match (stop, oversized, keep, info) {
            (Stop::ClosedConfirmed | Stop::UnexpectedTransaction, ..) => {
                vec![tag, "close", "prior"]
            }
            (_, true, ..) => vec!["close", "info", "prior"],
            (_, _, 0, _) => vec!["close", "channel_changed"],
            (_, _, _, false) => vec!["close", "channel_changed", "prior", "prior"],
            _ => vec!["close", "channel_changed", "info", "prior"],
        };
        assert_eq!(
            rows.iter()
                .map(|row| row.entry.tag.as_str())
                .collect::<Vec<_>>(),
            expected
        );
        assert!(matches!(receiver.recv(deadline).await, Err(Error::Closed)));
    }
}

#[test]
fn retained_history_replies_exhaust_and_return_credits_without_changing_the_log() {
    let (mut session, _receiver) = Session::new(Policy::default(), None).unwrap();
    session.log_close_error(&"x".repeat(MESSAGE - 256)).unwrap();
    let query = Query::default();
    let before = session.history(100, None, None)[0].clone();
    let mut replies = (0..BYTES / MESSAGE)
        .map(|_| session.history_snapshot(&query).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(session.history_bytes.available_permits(), 0);
    assert!(matches!(
        session.history_snapshot(&query),
        Err(Error::Capacity)
    ));
    assert_eq!(session.history(100, None, None), [&before]);
    drop(replies.pop());
    let recovered = session.history_snapshot(&query).unwrap();
    assert_eq!(recovered.entries(), std::slice::from_ref(&before));
    assert_eq!(recovered.json(2).unwrap(), b"[]");
    drop((recovered, replies));
    assert_eq!(session.history_bytes.available_permits(), BYTES);
    let empty = Query::new(1, Some(vec![]), None).unwrap();
    let reply = session.history_snapshot(&empty).unwrap();
    assert_eq!(session.history_bytes.available_permits(), BYTES - 256);
    drop(reply);
    assert_eq!(session.history_bytes.available_permits(), BYTES);
}

#[tokio::test]
async fn illegal_field_charges_the_integer_once_and_projects_only_the_died_event() {
    let reason = ExitReason::IllegalField {
        field: "nonce",
        value: -(num_bigint::BigInt::from(1u8) << 130usize),
    };
    let (_, _, _, first, _, second) = reason.illegal_field_term().unwrap();
    assert!(std::ptr::eq(first, second));
    let (session, mut receiver) = Session::new(Policy::default(), None).unwrap();
    let credits = session.bytes.clone();
    let deadline = Instant::now() + std::time::Duration::from_secs(5);
    session.terminate(reason.clone(), deadline).await.unwrap();
    let received = receiver.recv(deadline).await.unwrap();
    assert_eq!(received.message.info, Payload::Died(reason));
    assert_eq!(
        BYTES - credits.available_permits(),
        64 + "nonce".len() + 17 + "info".len() + 256
    );
    let mut work = WORK;
    let public = super::report(&received.message, &mut work)
        .unwrap()
        .json()
        .unwrap();
    assert_eq!(public, serde_json::json!({"event":"died"}));
    drop(received);
    assert_eq!(credits.available_permits(), BYTES);
}

#[test]
fn history_encoding_work_is_bounded_across_entries_before_conversion() {
    let report = |bytes: usize| Report {
        kind: core::Kind::Report,
        tag: "conflict".into(),
        info: Payload::Conflict {
            channel: [0; 32],
            round: num_bigint::BigInt::from_bytes_be(num_bigint::Sign::Plus, &vec![255; bytes]),
            code: 1,
        },
        notice: None,
        channel: None,
        fsm_id: None,
    };
    let mut work = WORK;
    assert!(matches!(
        super::report(&report(8193), &mut work),
        Err(FormatError::Capacity)
    ));
    assert_eq!(work, WORK);
    let ordinary = report(64);
    let mut work = 64 * 64;
    assert!(super::report(&ordinary, &mut work).is_ok());
    assert_eq!(work, 0);
    assert!(matches!(
        super::report(&ordinary, &mut work),
        Err(FormatError::Capacity)
    ));
    let mut oversized = report(1);
    oversized.tag = "message".into();
    oversized.channel = Some([0; 32]);
    oversized.info = Payload::Message {
        from: vec![1; 8193].into(),
        to: vec![2; 32].into(),
        info: b"hello".as_slice().into(),
    };
    let mut work = WORK;
    assert!(matches!(
        super::report(&oversized, &mut work),
        Err(FormatError::Capacity)
    ));
    assert_eq!(work, WORK);
}

#[tokio::test]
async fn native_signature_and_untruncated_recovery_history_json_matches() {
    let fixture: Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/erlang_channel_traffic_history.json"
    )))
    .unwrap();
    for row in fixture["signatures"].as_array().unwrap() {
        let (mut session, _rx) = Session::new(Policy::default(), None).unwrap();
        let prepared = if row["kind"] == "valid" {
            let signed = ae_execution::channels::state::Signed::decode(
                &hex::decode(row["signed"].as_str().unwrap()).unwrap(),
            )
            .unwrap();
            session
                .prepare_signature(signing::Tag::Update, &signed)
                .unwrap()
        } else {
            session
                .prepare_signature_error(signing::Tag::Update, 42)
                .unwrap()
        };
        session.commit_history(prepared);
        let mut log = session.history(1, None, None)[0].clone();
        log.entry.timestamp = (0, 0, 0);
        let mut work = WORK;
        assert_eq!(
            serde_json::json!([entry(&log, &mut work).unwrap().unwrap()]),
            row["result"]
        );
    }
    for row in fixture["received_errors"].as_array().unwrap() {
        let (mut session, _rx) = Session::new(Policy::default(), None).unwrap();
        let message = codec::Message::UpdateError(codec::Rejected {
            channel_id: &key(9),
            round: row["round"].to_string().parse().unwrap(),
            error_code: 1.into(),
        });
        let prepared = session.prepare_recovery("undefined", &message).unwrap();
        session.commit_history(prepared);
        let mut log = session.history(1, None, None)[0].clone();
        log.entry.timestamp = (0, 0, 0);
        let mut work = WORK;
        assert_eq!(
            serde_json::json!([entry(&log, &mut work).unwrap().unwrap()]),
            row["formatted"]
        );
    }
}
