use super::*;
use serde_json::Value;
impl Default for Policy {
    fn default() -> Self {
        Self {
            counter: Some(10.into()),
            rate: None,
            max_size: Some(5.into()),
            max_time_ms: None,
        }
    }
}
#[test]
fn native_rate_counter_and_expiration_vectors_are_unchanged() {
    let data: Value = serde_json::from_str(include_str!(
        "../../ae-node/tests/fixtures/erlang_channel_websocket_jobs.json"
    ))
    .unwrap();
    for row in data["rate"].as_array().unwrap() {
        let rate = row[0].as_f64().unwrap();
        let elapsed = row[1].as_i64().unwrap();
        assert_eq!(
            rate_quota(1000.0 / rate, (elapsed >= 0).then_some(elapsed as u64)),
            row[2].as_u64().unwrap() as usize,
            "{row}"
        );
    }
    for row in data["counter"].as_array().unwrap() {
        let limit = row[0].as_i64().unwrap();
        let active = row[1].as_u64().unwrap() as usize;
        assert_eq!(
            bound(&Some(limit.into())).saturating_sub(active),
            row[2].as_u64().unwrap() as usize,
            "{row}"
        );
    }
    for row in data["expired"].as_array().unwrap() {
        assert_eq!(
            expired(
                row[0].as_u64().unwrap(),
                row[1].as_u64().unwrap(),
                row[2].as_i64().unwrap()
            ),
            row[3] == 1,
            "{row}"
        );
    }
}

#[test]
fn accumulated_rate_credits_dispatch_fifo_burst_and_reset_fraction() {
    let owner = Owner::new(
        Policy {
            counter: Some(2.into()),
            rate: Some(3.into()),
            ..Default::default()
        },
        Limits::default(),
    )
    .unwrap();
    let mut state = owner.0.state.lock().unwrap();
    let entries = (0..4)
        .map(|_| {
            Arc::new(Entry {
                state: AtomicU8::new(WAITING),
                since: 0,
            })
        })
        .collect::<Vec<_>>();
    state.queue.extend(entries.iter().cloned());
    assert!(state.pump(0, owner.0.limits));
    assert_eq!(state.active, 1);
    assert!(!state.pump(333_333, owner.0.limits));
    assert!(state.pump(333_334, owner.0.limits));
    assert_eq!(state.active, 2);
    state.active = 0;
    assert!(state.pump(1_333_334, owner.0.limits));
    assert_eq!(state.active, 2);
    assert!(state.queue.is_empty());
    assert!(
        entries
            .iter()
            .all(|e| e.state.load(Ordering::Relaxed) == ACTIVE)
    );
    assert_eq!(rate_quota(state.interval_ms.unwrap(), Some(333_333)), 0);
    drop(state);
}
