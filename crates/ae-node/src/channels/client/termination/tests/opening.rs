use super::*;
use ae_channels::opening::events::{State, Stop};
fn history(entries: &[Logged]) -> Value {
    json!(
        entries
            .iter()
            .map(|logged| {
                let entry = &logged.entry;
                let mut value = json!({"operation":entry.operation,"tag":entry.tag});
                match entry.value.as_ref() {
                    HistoryValue::Event(Event::CloseAtom(atom)) => {
                        value["reason"] = json!({"kind":"atom","value":atom})
                    }
                    HistoryValue::Event(Event::CloseTimeout(state)) => {
                        value["reason"] = json!({"kind":"timeout","state":state})
                    }
                    HistoryValue::Event(Event::PeerDisconnected | Event::ClientDisconnected(_)) => {
                    }
                    HistoryValue::Report(report) => {
                        let Payload::Info(info) = &report.info else {
                            panic!("pre-termination report")
                        };
                        value["info"] = json!(info);
                    }
                    _ => panic!("opening history"),
                }
                value
            })
            .collect::<Vec<_>>()
    )
}
#[tokio::test]
async fn original_opening_callbacks_then_termination_preserve_reports_and_history() {
    let rows: Vec<Value> = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/erlang_channel_opening_termination.json"
    )))
    .unwrap();
    assert_eq!(rows.len(), 42);
    let mut compared = 0;
    for row in rows {
        if row["outcome"] != "stop" {
            continue;
        }
        let state = match row["state"].as_str().unwrap() {
            "awaiting_connect" => State::AwaitingConnect,
            "awaiting_open" => State::AwaitingOpen,
            "initialized" => State::Initialized,
            _ => unreachable!(),
        };
        let stop = match row["event"].as_str().unwrap() {
            "timeout" => Stop::Timeout,
            "peer_disconnect" => Stop::PeerDisconnected,
            "client_disconnect" => Stop::ClientDisconnected,
            _ => Stop::Protocol,
        };
        let (mut session, mut client) = Session::new(Policy::default(), None).unwrap();
        session.policy.flags.set("debug", true).unwrap();
        session.log_opening_stop(state, stop).unwrap();
        if stop == Stop::Timeout {
            session
                .report("info", Payload::Info("timeout".into()), None, deadline())
                .await
                .unwrap();
        }
        session
            .terminate(reason(&row["reason"]), deadline())
            .await
            .unwrap();
        let mut effects = vec![];
        loop {
            let report = match client.recv(deadline()).await {
                Ok(report) => report,
                Err(Error::Closed) => break,
                Err(error) => panic!("{error:?}"),
            };
            effects.push(match &report.message.info {
                Payload::Info(info) => {
                    json!({"kind":"report","tag":report.message.tag,"info":info})
                }
                Payload::Died(ExitReason::Atom(reason)) => {
                    json!({"kind":"died","reason":{"kind":"atom","value":reason}})
                }
                Payload::Log(entries) => json!({"kind":"log","history":history(entries)}),
                _ => panic!("termination effects"),
            });
        }
        let expected = row["effects"].as_array().unwrap();
        assert_eq!(expected.last().unwrap()["kind"], "close");
        assert_eq!(&effects, &expected[..expected.len() - 1], "{row}");
        compared += 1;
    }
    assert_eq!(compared, 23);
}

#[tokio::test]
async fn opening_close_callbacks_survive_history_pressure() {
    for stop in [Stop::Timeout, Stop::Protocol, Stop::PeerDisconnected] {
        for (info, debug) in [(true, true), (true, false), (false, true), (false, false)] {
            let (mut session, mut client) = Session::new(Policy::default(), None).unwrap();
            session.policy.flags.set("info", info).unwrap();
            session.policy.flags.set("debug", debug).unwrap();
            // Only the older entry must be evicted to admit this whole
            // transition. Weight the rows directly to keep the test small.
            for (name, bytes) in [("old", BYTES - 512), ("recent", 512)] {
                session.log.add(Logged {
                    entry: Entry {
                        operation: "evt".into(),
                        tag: "close".into(),
                        timestamp: (1, 0, 0),
                        value: Arc::new(HistoryValue::Event(Event::CloseAtom(name.into()))),
                    },
                    bytes,
                });
            }
            session.log_opening_stop(State::AwaitingOpen, stop).unwrap();
            if stop == Stop::Timeout {
                assert_eq!(
                    session
                        .report("info", Payload::Info("timeout".into()), None, deadline())
                        .await
                        .unwrap(),
                    info
                );
            }
            let reason = ExitReason::Atom(stop.atom().unwrap_or("normal").into());
            session.terminate(reason.clone(), deadline()).await.unwrap();
            if info {
                if stop == Stop::Timeout {
                    assert_eq!(
                        client.recv(deadline()).await.unwrap().message.info,
                        Payload::Info("timeout".into())
                    );
                }
                assert_eq!(
                    client.recv(deadline()).await.unwrap().message.info,
                    Payload::Died(reason)
                );
            }
            if debug {
                let report = client.recv(deadline()).await.unwrap().message;
                let Payload::Log(entries) = &report.info else {
                    panic!("missing opening history")
                };
                let mut rows = entries.iter().map(|e| e.entry.value.as_ref());
                if stop == Stop::Timeout && info {
                    assert_eq!(
                        rows.next().unwrap().as_report().unwrap().info,
                        Payload::Info("timeout".into())
                    );
                }
                let event = match stop.atom() {
                    Some(value) => Event::CloseAtom(value.into()),
                    None => Event::CloseTimeout("awaiting_open".into()),
                };
                assert_eq!(rows.next(), Some(&HistoryValue::Event(event)));
                if stop == Stop::PeerDisconnected {
                    assert_eq!(
                        rows.next(),
                        Some(&HistoryValue::Event(Event::PeerDisconnected))
                    );
                }
                assert_eq!(
                    rows.next(),
                    Some(&HistoryValue::Event(Event::CloseAtom("recent".into())))
                );
                assert!(rows.next().is_none());
            }
            assert!(matches!(client.recv(deadline()).await, Err(Error::Closed)));
        }
    }
}
