use super::*;
use serde_json::json;
#[test]
fn replay_matches_real_otp_mixed_revisit_and_repostpone_traces() {
    let cases: Vec<serde_json::Value> = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/erlang_channel_inbox.json"
    )))
    .unwrap();
    assert_eq!(cases.len(), 3);
    for case in cases {
        let mut queue = Replay::default();
        let mut actual = vec![];
        let mut state = "alpha";
        for event in ["peer", "client", "watch"] {
            actual.push(json!({"state":state,"event":event,"action":"postpone"}));
            queue.postpone(state, event).unwrap();
        }
        actual.push(json!({"state":state,"event":"advance","action":"beta"}));
        state = "beta";
        queue.enter(state);
        if case["scenario"] == "revisit" {
            actual.push(json!({"state":state,"event":"back","action":"alpha"}));
            state = "alpha";
            queue.enter(state);
        }
        while let Some(event) = queue.replay(state) {
            let action = if case["scenario"] == "repostpone" && state == "beta" {
                match event {
                    "peer" => "postpone",
                    "client" => "gamma",
                    _ => "consume",
                }
            } else {
                "consume"
            };
            actual.push(json!({"state":state,"event":event,"action":action}));
            match action {
                "postpone" => queue.postpone(state, event).unwrap(),
                "gamma" => state = "gamma",
                _ => (),
            }
        }
        assert_eq!(queue.len(), 0);
        actual.push(json!({"state":state,"event":"timeout","action":"stop"}));
        assert_eq!(json!(actual), case["trace"], "{}", case["scenario"]);
    }
}
#[test]
fn combined_ready_and_postponed_capacity_preserves_and_releases_owned_credits() {
    let bytes = Arc::new(Semaphore::new(3));
    let mut queue = Replay::default();
    queue.limit(2);
    for _ in 0..2 {
        queue
            .postpone("alpha", bytes.clone().try_acquire_owned().unwrap())
            .unwrap();
    }
    let first = queue.replay("beta").unwrap();
    queue.postpone("beta", first).unwrap();
    assert!(
        queue
            .push_front(bytes.clone().try_acquire_owned().unwrap())
            .is_err()
    );
    assert_eq!(bytes.available_permits(), 1);
    // The single ready item cannot be hidden by returning to its prior state;
    // its predecessor is retried first and both remain owned until consumption.
    queue.enter("alpha");
    assert_eq!(bytes.available_permits(), 1);
    drop(queue.replay("alpha").unwrap());
    assert_eq!(bytes.available_permits(), 2);
    drop(queue.replay("alpha").unwrap());
    assert_eq!(bytes.available_permits(), 3);
    assert!(queue.replay("alpha").is_none());
}
