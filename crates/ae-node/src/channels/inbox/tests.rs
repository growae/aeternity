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

use crate::channels::{
    client,
    update_service::{CommandError, Commands, Reply},
};
use tokio::time::{Duration, Instant, timeout_at};

#[tokio::test]
async fn funding_client_order_peek_retains_capacity_and_earlier_calls() {
    let (reports, receiver) = client::Session::new(Default::default(), None).unwrap();
    let id = reports.client_id();
    let mut control = Control::default();
    control.monitor(&reports);
    let commands = Commands::for_control(&control, 1024);
    let end = Instant::now() + Duration::from_secs(5);
    let mut tickets: Vec<_> = (0..MAILBOX)
        .map(|_| commands.prune_local_calls(end).unwrap())
        .collect();
    drop(receiver);
    assert_eq!(control.pending(), MAILBOX + 1);
    assert!(!control.take_leading_down(id));
    assert_eq!(control.pending(), MAILBOX + 1);
    assert!(matches!(
        commands.prune_local_calls(end),
        Err(CommandError::Capacity)
    ));
    for t in &mut tickets {
        let Some(Input::Command(command)) = timeout_at(end, control.receive(id)).await.unwrap()
        else {
            panic!()
        };
        command.answer(Ok(Reply::Done));
        t.wait(end).await.unwrap();
    }
    assert!(control.take_leading_down(id));
    assert!(!control.take_leading_down(id));
    assert_eq!(control.pending(), 0);
    assert_eq!(control.bytes.available_permits(), BYTES);
}

#[tokio::test]
async fn funding_client_order_only_detaches_leading_monitored_signer() {
    let (reports, receiver) = client::Session::new(Default::default(), None).unwrap();
    let id = reports.client_id();
    let mut control = Control::default();
    control.monitor(&reports);
    let commands = Commands::for_control(&control, 1024);
    let end = Instant::now() + Duration::from_secs(5);
    drop(receiver);
    let mut ticket = commands.prune_local_calls(end).unwrap();
    assert!(!control.take_leading_down(None));
    assert!(control.take_leading_down(id));
    assert_eq!(control.pending(), 1);
    let Some(Input::Command(command)) = timeout_at(end, control.receive(id)).await.unwrap() else {
        panic!()
    };
    command.answer(Ok(Reply::Done));
    ticket.wait(end).await.unwrap();
    assert_eq!(control.pending(), 0);
}

#[tokio::test]
async fn opening_client_order_ready_drain_respects_retained_calls_and_releases_credits() {
    let (reports, receiver) = client::Session::new(Default::default(), None).unwrap();
    let id = reports.client_id();
    let mut control = Control::default();
    control.monitor(&reports);
    let commands = Commands::for_control(&control, 1024);
    let end = Instant::now() + Duration::from_secs(5);
    let mut first = commands.prune_local_calls(end).unwrap();
    drop(receiver);
    let mut last = commands.change_log_keep(64, end).unwrap();
    assert!(!control.take_leading_down(id));
    assert_eq!(control.pending(), 3);
    let Some(Input::Command(call)) = control.try_receive(id) else {
        panic!()
    };
    assert_eq!(control.command_slots.available_permits(), MAILBOX - 1);
    call.answer(Err(CommandError::NotReady));
    assert!(matches!(first.wait(end).await, Err(CommandError::NotReady)));
    assert!(matches!(control.try_receive(id), Some(Input::Down)));
    assert!(!control.orders_down(id));
    assert_eq!(control.pending(), 1);
    drop(control);
    assert!(matches!(last.wait(end).await, Err(CommandError::Closed)));
    assert!(matches!(
        commands.change_log_keep(64, end),
        Err(CommandError::Closed)
    ));
}
#[tokio::test]
async fn opening_client_order_ready_drain_skips_stale_monitor_without_waiting() {
    let (reports, receiver) = client::Session::new(Default::default(), None).unwrap();
    let mut control = Control::default();
    control.monitor(&reports);
    drop(receiver);
    assert!(control.try_receive(None).is_none());
    assert_eq!(control.pending(), 0);
    assert!(!control.orders_down(reports.client_id()));
    assert_eq!(control.command_slots.available_permits(), MAILBOX);
}

#[test]
fn closed_session_selects_ready_peer_frames_in_order_across_deferred_commands() {
    let mut queue = Replay::default();
    queue.limit(4);
    for event in ["query", "peer_error", "command", "peer_leave"] {
        queue.postpone("awaiting_signature", event).unwrap();
    }
    let is_peer = |event: &&str| event.starts_with("peer_");
    assert_eq!(queue.pop_matching(is_peer), None);
    assert!(!queue.has_capacity());
    queue.enter("open");
    assert_eq!(queue.pop_matching(is_peer), Some("peer_error"));
    assert!(queue.has_capacity());
    assert_eq!(queue.pop_matching(is_peer), Some("peer_leave"));
    assert_eq!(queue.pop_matching(is_peer), None);
    assert_eq!(queue.pop(), Some("query"));
    assert_eq!(queue.pop(), Some("command"));
    assert_eq!(queue.len(), 0);
}
