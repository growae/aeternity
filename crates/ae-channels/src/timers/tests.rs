use super::*;
use serde_json::{Value as J, json};

fn value(value: &J) -> Value {
    if let Some(n) = value["integer"].as_str() {
        Value::Milliseconds(n.parse().unwrap())
    } else if value["atom"] == "infinity" {
        Value::Infinity
    } else {
        Value::Invalid
    }
}
fn action(state: &str, ms: i64) -> Action {
    Action {
        state: state.into(),
        timeout: Value::Milliseconds(ms.into()),
    }
}

#[test]
fn original_state_aliases_overrides_and_delayed_errors_match() {
    let native: J = serde_json::from_str(include_str!(
        "../../tests/fixtures/erlang_channel_event_timers.json"
    ))
    .unwrap();
    let rows = native["timers"].as_array().unwrap();
    assert_eq!(rows.len(), 253);
    for row in rows {
        let overrides = row["overrides"]["map"]
            .as_array()
            .unwrap()
            .iter()
            .map(|pair| (pair[0]["atom"].as_str().unwrap().into(), value(&pair[1])))
            .collect();
        let policy = Policy::normalize(overrides).unwrap();
        let state = row["state"].as_str().unwrap();
        let actual = match policy.action(state) {
            Ok(Action { state, timeout }) => {
                let value = match timeout {
                    Value::Milliseconds(n) => json!({"integer":n.to_string()}),
                    Value::Infinity => json!({"atom":"infinity"}),
                    Value::Invalid | Value::InvalidTerm(_) => unreachable!(),
                };
                json!({"ok":{"tuple":[{"atom":"timeout"},value,{"atom":state}]}})
            }
            Err(Error::UnknownState) => json!({"error":"error","reason":{"tuple":[
                {"atom":"case_clause"},{"atom":state}
            ]}}),
            Err(Error::InvalidValue) => {
                json!({"error":"error","reason":{"atom":"function_clause"}})
            }
            other => panic!("unexpected action: {other:?}"),
        };
        assert_eq!(actual, row["action"], "{row}");
        let mut cache = cache::Options::from([("connection".into(), vec![1, 2])]);
        policy.write_cache(&mut cache);
        assert_eq!(Policy::from_cache(&cache).unwrap(), policy);
        assert_eq!(cache["connection"], [1, 2]);
    }
}

#[test]
fn cache_and_policy_budgets_reject_corruption_without_losing_wide_integers() {
    assert_eq!(
        Policy::from_cache(&cache::Options::new()).unwrap(),
        Policy::default()
    );
    let mut options = cache::Options::new();
    Policy::default().write_cache(&mut options);
    let encoded = options["timeouts"].clone();
    for end in 0..encoded.len() {
        options.insert("timeouts".into(), encoded[..end].to_vec());
        assert!(Policy::from_cache(&options).is_err());
    }
    let mut trailing = encoded.clone();
    trailing.push(0);
    options.insert("timeouts".into(), trailing);
    assert_eq!(Policy::from_cache(&options), Err(Error::Malformed));
    options.insert("timeouts".into(), vec![0; MAX_BYTES + 1]);
    assert_eq!(Policy::from_cache(&options), Err(Error::Malformed));
    assert_eq!(
        Policy::normalize(BTreeMap::from([(
            "a".repeat(MAX_NAME + 1),
            Value::Infinity
        )])),
        Err(Error::Capacity)
    );
    assert_eq!(
        Policy::normalize(
            (0..MAX_ENTRIES)
                .map(|n| (format!("custom{n}"), Value::Infinity))
                .collect()
        ),
        Err(Error::Capacity)
    );
    assert_eq!(
        Policy::normalize(BTreeMap::from([(
            "open".into(),
            Value::Milliseconds(BigInt::from(1) << MAX_INTEGER)
        )])),
        Err(Error::Capacity)
    );
    let wide = Value::Milliseconds(BigInt::from(1) << 100);
    let policy = Policy::normalize(BTreeMap::from([("open".into(), wide.clone())])).unwrap();
    policy.write_cache(&mut options);
    assert_eq!(
        Policy::from_cache(&options)
            .unwrap()
            .action("open")
            .unwrap()
            .timeout,
        wide
    );
    assert_eq!(
        Clock::default().arm(policy.action("open").unwrap()),
        Err(Error::ClockRange)
    );
}

#[tokio::test(start_paused = true)]
async fn cancelled_wait_keeps_deadline_but_consumed_event_cancels_and_rearms() {
    let mut clock = Clock::default();
    clock.arm(action("signed", 100)).unwrap();
    let original = clock.deadline();
    assert!(
        tokio::time::timeout(Duration::from_millis(40), clock.wait())
            .await
            .is_err()
    );
    assert_eq!(clock.deadline(), original);
    tokio::time::advance(Duration::from_millis(59)).await;
    assert!(clock.deadline().unwrap() > Instant::now());
    assert_eq!(clock.wait().await, "signed");
    // Expiry remains visible until its event is consumed; retries do not reset it.
    assert_eq!(clock.wait().await, "signed");
    clock.on_event();
    assert_eq!(clock.state(), None);
    assert!(
        tokio::time::timeout(Duration::from_millis(200), clock.wait())
            .await
            .is_err()
    );
    clock.arm(action("open", 100)).unwrap();
    assert!(clock.deadline() > original);
    assert_eq!(clock.wait().await, "open");
}

#[tokio::test(start_paused = true)]
async fn infinity_zero_and_long_timers_keep_distinct_semantics() {
    let mut clock = Clock::default();
    clock.arm(action("open", 0)).unwrap();
    assert_eq!(clock.zero(), Some("open"));
    assert_eq!(clock.wait().await, "open");
    clock.on_event();
    clock
        .arm(Action {
            state: "signed".into(),
            timeout: Value::Infinity,
        })
        .unwrap();
    assert_eq!(clock.state(), Some("signed"));
    assert_eq!(clock.zero(), None);
    assert_eq!(clock.deadline(), None);
    assert!(
        tokio::time::timeout(Duration::from_secs(1), clock.wait())
            .await
            .is_err()
    );
    assert_eq!(clock.arm(action("bad", -1)), Err(Error::Negative));
    assert_eq!(clock.state(), Some("signed"));
    // Longer than u32 milliseconds, captured as valid by the original backend.
    let ms = 4_294_967_296;
    clock.arm(action("awaiting_locked", ms)).unwrap();
    let before = Instant::now();
    assert_eq!(clock.wait().await, "awaiting_locked");
    assert_eq!(
        Instant::now().duration_since(before),
        Duration::from_millis(ms as u64)
    );
    // Also cross Tokio's timer-wheel horizon using bounded sleep segments.
    clock.arm(action("open", (1_i64 << 36) + 10)).unwrap();
    assert_eq!(clock.wait().await, "open");
}

#[tokio::test(start_paused = true)]
async fn original_otp_internal_zero_and_external_event_traces_match() {
    let native: J = serde_json::from_str(include_str!(
        "../../tests/fixtures/erlang_channel_event_timers.json"
    ))
    .unwrap();
    let rows = native["event_traces"].as_array().unwrap();
    assert_eq!(rows.len(), 5);
    for row in rows {
        let mode = row["mode"].as_str().unwrap();
        let mut clock = Clock::default();
        clock
            .arm(Action {
                state: "first".into(),
                timeout: match mode {
                    "infinity" => Value::Infinity,
                    "positive" => Value::Milliseconds(10_000.into()),
                    _ => Value::Milliseconds(0.into()),
                },
            })
            .unwrap();
        let mut queue = std::collections::VecDeque::from(["internal"]);
        let mut trace = vec![];
        loop {
            if let Some(event) = queue.pop_front() {
                trace.push(event);
                clock.on_event();
                match (event, mode) {
                    ("internal", "rearm") => clock.arm(action("first", 0)).unwrap(),
                    ("internal", "postpone") => {
                        queue.push_back("postponed");
                        clock.arm(action("second", 0)).unwrap();
                    }
                    ("postponed", _) => clock.arm(action("second", 0)).unwrap(),
                    _ => (),
                }
            } else if clock.zero().is_some() {
                assert!(matches!(clock.wait().await, "first" | "second"));
                trace.push("timeout");
                clock.on_event();
            } else {
                // External input was already queued by init in the OTP trace.
                trace.push("external");
                clock.on_event();
                break;
            }
        }
        assert_eq!(json!(trace), row["trace"], "{mode}");
    }
}
