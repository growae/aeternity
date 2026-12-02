use super::*;
use serde_json::{Value, json};

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_channel_reports.json"
    ))
    .unwrap()
}
fn hash(value: &Value) -> Hash256 {
    Hash256(
        hex::decode(value.as_str().unwrap())
            .unwrap()
            .try_into()
            .unwrap(),
    )
}
fn decimal(value: &Unsigned) -> String {
    num_bigint::BigUint::from_bytes_be(value.as_bytes()).to_string()
}
fn integer(value: &Value) -> Unsigned {
    Unsigned::from_decimal(value.as_str().unwrap()).unwrap()
}
fn number(n: u64) -> Hash256 {
    let mut bytes = [0; 32];
    bytes[24..].copy_from_slice(&n.to_be_bytes());
    Hash256(bytes)
}
fn channel(id: &Value, encoded: &Value) -> Arc<Channel> {
    Arc::new(
        Channel::deserialize(hash(id).0, &hex::decode(encoded.as_str().unwrap()).unwrap()).unwrap(),
    )
}
fn signed(value: &Value) -> Arc<Signed> {
    Arc::new(Signed::decode(&hex::decode(value.as_str().unwrap()).unwrap()).unwrap())
}
fn basic(status: &Status) -> Value {
    let v = &status.version;
    json!({
        "channel": hex::encode(status.channel.serialize().unwrap()),
        "version": { "round": decimal(&v.round), "solo_round": decimal(&v.solo_round), "active": v.active, "locked_until": decimal(&v.locked_until), "state_hash": hex::encode(&v.state_hash) },
        "changed": status.changed, "active": v.active,
        "lock_period": decimal(&status.channel.lock_period),
        "locked_until": status.locked_until().map(decimal)
    })
}
fn closed_at(at: &Option<ClosedAt>) -> Value {
    match at {
        Some(at) => json!({"block":hex::encode(at.block.0),"height":decimal(&at.height)}),
        None => Value::Null,
    }
}

#[test]
fn native_channel_versions_preserve_stored_map_comparison_and_optional_lock_height() {
    let f = fixture();
    let rows = f["status"].as_array().unwrap();
    assert_eq!(rows.len(), 240);
    for row in rows {
        let state = channel(&row["id"], &row["result"]["channel"]);
        let previous = match row["previous"].as_str().unwrap() {
            "unknown" => Previous::Unknown,
            "equal_tuple" => Previous::Version(Version::of(&state)),
            "different_tuple" => {
                let mut v = Version::of(&state);
                v.round = v.round.add(&1.into());
                Previous::Version(v)
            }
            "stored_map" | "closed_map" => Previous::Stored,
            _ => panic!("previous"),
        };
        let status = Status::basic(state.clone(), &previous);
        assert_eq!(basic(&status), row["result"]);
        assert_eq!(
            Status::basic(state, &Previous::Stored).changed,
            row["second_changed"].as_bool().unwrap()
        );
        if status.changed {
            assert_eq!(
                status.change(hash(&row["id"]).0).unwrap_err(),
                MissingLatest
            );
        } else {
            assert!(status.change(hash(&row["id"]).0).unwrap().is_none());
        }
    }
}

#[test]
fn native_changed_closing_and_nested_unlock_payloads_match() {
    let f = fixture();
    let rows = f["payloads"].as_array().unwrap();
    assert_eq!(rows.len(), 384);
    for row in rows {
        let id = hash(&row["id"]).0;
        let state = channel(&row["id"], &row["channel"]);
        let mut status = Status::basic(state, &Previous::Unknown);
        status.latest = Some(Latest {
            transaction: signed(&row["result"]["signed"]),
            block: hash(&row["result"]["block"]),
        });
        let change = status.change(id).unwrap().unwrap();
        assert_eq!(
            row["event"],
            match change.kind {
                ChangeKind::Changed => "changed_on_chain",
                ChangeKind::Closing => "closing_on_chain",
            }
        );
        assert_eq!(
            json!({"signed":hex::encode(change.latest.transaction.encode()),"tx_hash":hex::encode(change.transaction_hash().0),"block":hex::encode(change.latest.block.0),"id":hex::encode(change.channel_id),"channel":hex::encode(change.channel.serialize().unwrap())}),
            row["result"]
        );
    }
    let rows = f["unlocked"].as_array().unwrap();
    assert_eq!(rows.len(), 48);
    for row in rows {
        let state = channel(&row["id"], &row["status"]["channel"]);
        let unlocked = Unlocked {
            channel_id: hash(&row["id"]).0,
            status: Status::basic(state, &Previous::Unknown),
            block: number(10),
        };
        assert_eq!(
            json!({"id":hex::encode(unlocked.channel_id),"block":hex::encode(unlocked.block.0),"status":basic(&unlocked.status)}),
            *row
        );
    }
}

#[test]
fn native_shared_report_window_rotates_and_only_records_successful_delivery() {
    let f = fixture();
    let rows = f["log"].as_array().unwrap();
    assert_eq!(rows.len(), 59);
    let mut log = Log::default();
    assert!(log.is_empty());
    for row in rows {
        let key = Key {
            channel: number(row["channel"].as_u64().unwrap()).0,
            client: row["client"].as_u64().unwrap(),
        };
        let mut called = false;
        let result = log.deliver(key, number(row["tx"].as_u64().unwrap()), || {
            called = true;
            if row["fail"] == true { Err(()) } else { Ok(()) }
        });
        let outcome = match result {
            Ok(true) => "reported",
            Ok(false) => "suppressed",
            Err(()) => "failed",
        };
        assert_eq!(row["result"], outcome);
        assert_eq!(called, outcome != "suppressed");
        let window: Vec<_> = log.current.iter().rev().chain(log.previous.iter().rev()).map(|entry| {
            json!({"channel":u64::from_be_bytes(entry.key.channel[24..].try_into().unwrap()),"client":entry.key.client,"tx":u64::from_be_bytes(entry.transaction.0[24..].try_into().unwrap())})
        }).collect();
        assert_eq!(json!(window), row["window"]);
        assert_eq!(log.len(), window.len());
        assert!(log.len() <= 20);
    }
}

#[test]
fn native_closed_callbacks_override_old_fields_and_stamp_requests_even_when_suppressed() {
    let f = fixture();
    let rows = f["closed"].as_array().unwrap();
    assert_eq!(rows.len(), 4);
    let mut log = Log::default();
    let mut request = CloseInfo {
        extra: Some(42),
        fields: Some(ClosedFields {
            transaction_type: TransactionKind::Spend,
            transaction_hash: number(1),
            block: number(2),
            height: 999.into(),
        }),
        closed_at: None,
    };
    for row in rows {
        let tx_hash = hash(&row["request"]["tx_hash"]);
        let source = rows
            .iter()
            .find(|r| r["report"]["tx_hash"] == row["request"]["tx_hash"])
            .unwrap();
        let transaction = signed(&source["report"]["signed"]);
        let fields = ClosedFields {
            transaction_type: TransactionKind::ChannelCloseMutual,
            transaction_hash: tx_hash,
            block: hash(&row["block"]),
            height: integer(&row["height"]),
        };
        let key = Key {
            channel: number(3).0,
            client: 1,
        };
        let before = request.clone();
        // Failure before delivery leaves both the report log and request intact.
        if !row["report"].is_null() {
            assert_eq!(
                log.closed(
                    key.clone(),
                    &mut request,
                    fields.clone(),
                    transaction.clone(),
                    |_| Err(())
                ),
                Err(())
            );
            assert_eq!(request.extra, before.extra);
            assert_eq!(request.fields, before.fields);
            assert_eq!(request.closed_at, before.closed_at);
        }
        let mut report = Value::Null;
        let delivered = log.closed(key, &mut request, fields, transaction, |value| {
            report = json!({"signed":hex::encode(value.transaction.encode()),"tx_hash":hex::encode(value.fields.transaction_hash.0),"block":hex::encode(value.fields.block.0),"event":"closed_on_chain","tx_type":"channel_close_mutual_tx","height":decimal(&value.fields.height),"custom":value.extra,"closed_at":closed_at(&value.closed_at)});
            Ok::<_, ()>(())
        }).unwrap();
        assert_eq!(delivered, !row["report"].is_null());
        assert_eq!(report, row["report"]);
        let fields = request.fields.as_ref().unwrap();
        assert_eq!(
            json!({"custom":request.extra,"closed_at":closed_at(&request.closed_at),"tx_type":"channel_close_mutual_tx","tx_hash":hex::encode(fields.transaction_hash.0),"height":decimal(&fields.height),"block":hex::encode(fields.block.0)}),
            row["request"]
        );
    }
}
