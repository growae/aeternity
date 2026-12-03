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
                    HistoryValue::Event(Event::PeerDisconnected) => (),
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
        // Opaque OTP monitor/ref values in client DOWN history remain outside
        // this peer/timeout projection; no substitute wire value is invented.
        if row["outcome"] != "stop" || row["event"] == "client_disconnect" {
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
    assert_eq!(compared, 17);
}
