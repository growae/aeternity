mod opening;
use super::*;
use serde_json::{Value, json};
use std::time::Duration;
fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(5)
}
fn reason(value: &Value) -> ExitReason {
    let text = value["value"].as_str().unwrap().to_owned();
    match value["kind"].as_str().unwrap() {
        "atom" => ExitReason::Atom(text),
        "error" => ExitReason::Error(text),
        _ => unreachable!(),
    }
}
fn effect(message: &Report<Payload>) -> Value {
    let mut value = match &message.info {
        Payload::Died(reason) => {
            let (kind, text) = match reason {
                ExitReason::Atom(s) => ("atom", s),
                ExitReason::Error(s) => ("error", s),
                _ => panic!("native reason"),
            };
            let logged = Logged {
                entry: Entry {
                    operation: "rpt".into(),
                    tag: "info".into(),
                    timestamp: (0, 0, 0),
                    value: Arc::new(HistoryValue::Report(Arc::new(message.clone()))),
                },
                bytes: 512,
            };
            let (mut formatter, _) = Session::new(Policy::default(), None).unwrap();
            formatter.log.add(logged);
            let formatted: Value = serde_json::from_slice(
                &formatter
                    .history_snapshot(&HistoryQuery::default())
                    .unwrap()
                    .json(BYTES)
                    .unwrap(),
            )
            .unwrap();
            json!({"kind":"died","reason":{"kind":kind,"value":text},"payload":formatted[0]["info"]})
        }
        Payload::Log(entries) => {
            let entries: Vec<_> = entries
                .iter()
                .map(|entry| {
                    let report = entry.entry.value.as_report().unwrap();
                    let Payload::Info(info) = &report.info else {
                        panic!("snapshot includes termination")
                    };
                    json!({"operation":entry.entry.operation,"tag":entry.entry.tag,"info":info})
                })
                .collect();
            json!({"kind":"log","entries":entries})
        }
        _ => panic!("terminal report"),
    };
    value["channel"] = json!(message.channel.is_some());
    value["fsm_id"] = json!(message.fsm_id.is_some());
    value
}
#[tokio::test]
async fn original_termination_report_policies_snapshot_boundary_and_died_json_match() {
    let rows: Vec<Value> = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/erlang_channel_termination.json"
    ))
    .unwrap();
    assert_eq!(rows.len(), 192);
    for row in rows {
        let (mut session, mut receiver) = Session::new(
            Policy {
                log_keep: row["keep"].as_u64().unwrap() as usize,
                ..Default::default()
            },
            Some(cache::Token::generate().unwrap()),
        )
        .unwrap();
        session.disconnect();
        for n in 1..=5 {
            session
                .report("info", Payload::Info(format!("seed{n}")), None, deadline())
                .await
                .unwrap();
        }
        session.connected = row["connected"].as_bool().unwrap();
        session
            .policy
            .flags
            .set("info", row["info"].as_bool().unwrap())
            .unwrap();
        session
            .policy
            .flags
            .set("debug", row["debug"].as_bool().unwrap())
            .unwrap();
        if row["channel"] == true {
            session.set_channel([3; 32]).unwrap();
        }
        session
            .terminate(reason(&row["reason"]), deadline())
            .await
            .unwrap();
        let mut effects = vec![];
        loop {
            match receiver.recv(deadline()).await {
                Ok(report) => effects.push(effect(&report.message)),
                Err(Error::Closed) => break,
                Err(other) => panic!("{other:?}"),
            }
        }
        // This test compares the original report prefix. The node lifecycle
        // integration separately verifies the actual transport close.
        let expected = row["effects"].as_array().unwrap();
        assert_eq!(expected.last().unwrap()["kind"], "close");
        assert_eq!(&effects, &expected[..expected.len() - 1], "{row}");
    }
}
#[tokio::test]
async fn blocked_terminal_delivery_retains_original_snapshot_and_releases_credits() {
    let (mut session, mut receiver) = Session::new(
        Policy {
            log_keep: 64,
            ..Default::default()
        },
        None,
    )
    .unwrap();
    session.policy.flags.set("debug", true).unwrap();
    let bytes = session.bytes.clone();
    for n in 0..MAILBOX {
        session
            .report("info", Payload::Info(format!("seed{n}")), None, deadline())
            .await
            .unwrap();
    }
    let mut task = tokio::spawn(session.terminate(ExitReason::Atom("normal".into()), deadline()));
    assert!(
        timeout_at(Instant::now() + Duration::from_millis(20), &mut task)
            .await
            .is_err()
    );
    for n in 0..MAILBOX {
        assert_eq!(
            receiver.recv(deadline()).await.unwrap().message.info,
            Payload::Info(format!("seed{n}"))
        );
    }
    assert!(matches!(
        receiver.recv(deadline()).await.unwrap().message.info,
        Payload::Died(_)
    ));
    let message = receiver.recv(deadline()).await.unwrap();
    let Payload::Log(entries) = &message.message.info else {
        panic!("debug snapshot")
    };
    assert_eq!(entries.len(), MAILBOX);
    assert!(
        entries
            .iter()
            .all(|e| matches!(&e.entry.value.as_report().unwrap().info, Payload::Info(_)))
    );
    drop(message);
    task.await.unwrap().unwrap();
    assert_eq!(bytes.available_permits(), BYTES);
}
#[tokio::test]
async fn terminal_delivery_deadline_releases_pending_reservations() {
    let (mut session, mut receiver) = Session::new(Policy::default(), None).unwrap();
    let bytes = session.bytes.clone();
    for _ in 0..MAILBOX {
        session
            .report("info", Payload::Info("seed".into()), None, deadline())
            .await
            .unwrap();
    }
    assert!(matches!(
        session
            .terminate(
                ExitReason::Local("stopped".into()),
                Instant::now() + Duration::from_millis(20)
            )
            .await,
        Err(Error::Timeout)
    ));
    for _ in 0..MAILBOX {
        drop(receiver.recv(deadline()).await.unwrap());
    }
    assert!(matches!(
        receiver.recv(deadline()).await,
        Err(Error::Closed)
    ));
    assert_eq!(bytes.available_permits(), BYTES);
}
#[tokio::test]
async fn terminal_log_retains_large_bounded_history_without_ordinary_message_limit() {
    let (mut session, mut receiver) = Session::new(Policy::default(), None).unwrap();
    session.policy.flags.set("debug", true).unwrap();
    for _ in 0..3 {
        session
            .report(
                "update",
                Payload::Signed(vec![1; MESSAGE / 2].into()),
                None,
                deadline(),
            )
            .await
            .unwrap();
        drop(receiver.recv(deadline()).await.unwrap());
    }
    session
        .terminate(ExitReason::Atom("normal".into()), deadline())
        .await
        .unwrap();
    assert!(matches!(
        receiver.recv(deadline()).await.unwrap().message.info,
        Payload::Died(_)
    ));
    let report = receiver.recv(deadline()).await.unwrap();
    let Payload::Log(entries) = &report.message.info else {
        panic!("debug snapshot")
    };
    assert_eq!(entries.len(), 3);
    assert!(report.message.info.bytes() > MESSAGE);
}
