use super::*;
use serde_json::{Value, json};
fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_channel_schedule.json"
    ))
    .unwrap()
}
fn hash(n: u64) -> Hash256 {
    let mut b = [0; 32];
    b[24..].copy_from_slice(&n.to_be_bytes());
    Hash256(b)
}
fn number(h: Hash256) -> u64 {
    u64::from_be_bytes(h.0[24..].try_into().unwrap())
}
fn uint(v: &Value) -> Unsigned {
    Unsigned::from_decimal(&v.to_string()).unwrap()
}
fn value(n: &Unsigned) -> Value {
    serde_json::from_str(&num_bigint::BigUint::from_bytes_be(n.as_bytes()).to_string()).unwrap()
}
fn optional(n: Option<&Unsigned>) -> Value {
    n.map_or(Value::Null, value)
}
fn key(k: Key) -> Value {
    let (mode, tx) = match k.mode {
        Mode::Close => ("close", Value::Null),
        Mode::Unlock => ("unlock", Value::Null),
        Mode::Watch => ("watch", Value::Null),
        Mode::Transaction(h) => ("transaction", json!(number(h))),
    };
    json!({"channel":number(Hash256(k.channel)),"client":k.client,"mode":mode,"transaction":tx})
}
fn request(v: &Value) -> Request {
    match v["mode"].as_str().unwrap() {
        "watch" => Request::Watch,
        "unlock" => Request::Unlock,
        "close" => Request::Close {
            minimum_depth: uint(&v["minimum"]),
        },
        "transaction" => Request::Transaction {
            transaction: hash(v["transaction"].as_u64().unwrap()),
            minimum_depth: uint(&v["minimum"]),
            tag: v["tag"].as_str().unwrap().into(),
        },
        _ => panic!("request"),
    }
}
fn row(k: Key, p: &Pending) -> Value {
    let mut v = key(k);
    let map = v.as_object_mut().unwrap();
    let (minimum, tag) = match p.request.as_ref() {
        Request::Close { minimum_depth } => (value(minimum_depth), json!("close")),
        Request::Transaction {
            minimum_depth, tag, ..
        } => (value(minimum_depth), json!(tag)),
        Request::Unlock => (Value::Null, json!("closing")),
        _ => (Value::Null, Value::Null),
    };
    map.insert("minimum".into(), minimum);
    map.insert("tag".into(), tag);
    map.insert("check_at".into(), optional(p.check_at.as_ref()));
    map.insert(
        "locked_until".into(),
        optional(p.closing.as_ref().and_then(|r| r.locked_until())),
    );
    v
}
#[test]
fn native_request_tables_match_replacements_gating_fork_checks_and_duplicate_callbacks() {
    let f = fixture();
    let traces = f["traces"].as_array().unwrap();
    assert_eq!(traces.len(), 7);
    let mut steps = 0;
    for trace in traces {
        let mut table = Table::default();
        for step in trace.as_array().unwrap() {
            if step["op"] == "put" {
                let input = &step["input"];
                table
                    .store(
                        hash(input["channel"].as_u64().unwrap()).0,
                        input["client"].as_u64().unwrap(),
                        request(&input["request"]),
                    )
                    .unwrap();
            } else {
                let height = uint(&step["height"]);
                let scenario = step["scenario"].as_str().unwrap();
                let channels: Vec<_> = step["channels"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|c| hash(c.as_u64().unwrap()).0)
                    .collect();
                let selected = if scenario == "next_block" {
                    table.due(&height)
                } else {
                    table.channels(&channels)
                };
                assert_eq!(
                    json!(selected.iter().map(|s| key(s.key)).collect::<Vec<_>>()),
                    step["selected"],
                    "{step}"
                );
                let mut callbacks = vec![];
                for s in selected {
                    let Some(mut pending) = table.begin(&s, &height, scenario == "fork_switch")
                    else {
                        continue;
                    };
                    let mut callback =
                        json!({"channel":number(Hash256(s.key.channel)),"client":s.key.client});
                    match pending.request.as_ref() {
                        Request::Watch => {}
                        Request::Close { .. } | Request::Unlock => {
                            let status = &step["statuses"]
                                .as_array()
                                .unwrap()
                                .iter()
                                .find(|x| {
                                    x["channel"].as_u64() == Some(number(Hash256(s.key.channel)))
                                })
                                .unwrap()["status"];
                            let status = if status.is_null() {
                                closing::Status::Absent
                            } else if status["active"] == true {
                                closing::Status::Active
                            } else {
                                closing::Status::Locked {
                                    until: uint(&status["locked_until"]),
                                }
                            };
                            match pending.close_check(&height, &status).unwrap() {
                                closing::Progress::Unchanged => {}
                                closing::Progress::Waiting { .. } => {
                                    table.write(s.key, pending).unwrap()
                                }
                                closing::Progress::MinimumDepth => {
                                    callback["kind"] = json!("minimum_depth");
                                    callback["tag"] = json!("close");
                                    callback["transaction"] = Value::Null;
                                    callbacks.push(callback);
                                    table.done(s.key, &pending);
                                }
                                closing::Progress::Unlocked => {
                                    callback["kind"] = json!("unlocked");
                                    callback["block"] = value(&height.add(&10000.into()));
                                    callbacks.push(callback);
                                    table.done(s.key, &pending);
                                }
                            }
                        }
                        Request::Transaction {
                            transaction, tag, ..
                        } => {
                            let tx = *transaction;
                            let tag = tag.clone();
                            let loc = &step["locations"]
                                .as_array()
                                .unwrap()
                                .iter()
                                .find(|x| x["transaction"].as_u64() == Some(number(tx)))
                                .unwrap()["height"];
                            let included = (!loc.is_null()).then(|| uint(loc));
                            match pending.depth_check(&height, included.as_ref()) {
                                confirmation::Progress::Waiting { .. } => {
                                    table.write(s.key, pending).unwrap()
                                }
                                confirmation::Progress::Confirmed { .. } => {
                                    callback["kind"] = json!("minimum_depth");
                                    callback["tag"] = json!(tag);
                                    callback["transaction"] = json!(number(tx));
                                    callbacks.push(callback);
                                    table.done(s.key, &pending);
                                }
                            }
                        }
                    }
                }
                assert_eq!(json!(callbacks), step["callbacks"], "{step}");
            }
            assert_eq!(
                json!(table.entries().map(|(k, p)| row(*k, p)).collect::<Vec<_>>()),
                step["requests"],
                "{step}"
            );
            assert_eq!(
                json!(
                    table
                        .rows()
                        .map(|(h, k)| json!({"height":value(h),"key":key(*k)}))
                        .collect::<Vec<_>>()
                ),
                step["schedule"],
                "{step}"
            );
            steps += 1;
        }
    }
    assert_eq!(steps, 41);
}
#[test]
fn native_location_cache_reset_interval_is_strict_and_forks_flush() {
    let f = fixture();
    let rows = f["cache"].as_array().unwrap();
    assert_eq!(rows.len(), 9);
    let mut cache: Cache<Option<u64>> = Cache::default();
    for row in rows {
        cache.begin(&uint(&row["height"]), row["scenario"] == "fork_switch");
        assert_eq!(optional(cache.initialized_at()), row["initialized_at"]);
        assert_eq!(json!(cache.get(hash(11)).is_some()), row["known"]);
        assert_eq!(json!(cache.get(hash(22)).is_some()), row["unknown"]);
        cache.insert(hash(11), Some(20)).unwrap();
        cache.insert(hash(22), None).unwrap();
    }
    cache.invalidate(hash(11));
    assert!(cache.get(hash(11)).is_none());
    assert_eq!(cache.get(hash(22)), Some(&None));
}
#[test]
fn bounded_request_updates_are_atomic_and_disconnected_clients_release_orphan_rows() {
    let mut table = Table::new(Limits {
        requests: 1,
        rows: 2,
        bytes: 4096,
    });
    let channel = hash(1).0;
    table
        .store(
            channel,
            1,
            Request::Close {
                minimum_depth: 1.into(),
            },
        )
        .unwrap();
    let before = table.retained_bytes();
    assert_eq!(
        table.store_many(channel, 1, vec![Request::Watch, Request::Unlock]),
        Err(Error::Capacity)
    );
    assert_eq!(table.retained_bytes(), before);
    assert_eq!(table.len(), 1);
    let selected = table.due(&0.into()).remove(0);
    let mut pending = table.begin(&selected, &0.into(), false).unwrap();
    pending
        .close_check(&0.into(), &closing::Status::Locked { until: 2.into() })
        .unwrap();
    table.write(selected.key, pending).unwrap();
    table
        .store(
            channel,
            1,
            Request::Close {
                minimum_depth: 2.into(),
            },
        )
        .unwrap();
    assert_eq!(table.rows().count(), 2);
    let selected = table.due(&4.into());
    assert_eq!(selected.len(), 2);
    table.remove_registration(channel, 1);
    assert!(table.is_empty());
    assert_eq!(table.rows().count(), 0);
    assert_eq!(table.retained_bytes(), 0);
}
