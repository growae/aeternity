// Original aesc_fsm failure callbacks, fa2a6d7, with captured peer/client I/O.
// Copyright (c) Aeternity developers. ISC notice: repository LICENSE.
use super::*;
use ae_channels::opening::reconnect::Transport;
use ae_node::channels::{
    client::{Event, HistoryValue},
    reestablish,
};

fn native(reason: Option<&str>) -> serde_json::Value {
    let all: serde_json::Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/erlang_channel_reconnect_errors.json"
    )))
    .unwrap();
    all[match reason {
        Some("chain_hash_mismatch") => "ack_rejected",
        Some("invalid_reestablish") => "request_malformed",
        None => "ack_malformed",
        _ => panic!("native failure case"),
    }]
    .clone()
}
pub(super) async fn reported(receiver: &mut Receiver, reason: &str) {
    let expected = native(Some(reason));
    let report = &expected["events"][0]["report"];
    let message = receiver.recv(deadline()).await.unwrap();
    assert_eq!(message.message.tag, report["tag"].as_str().unwrap());
    assert_eq!(
        message.message.info,
        Payload::Info(
            String::from_utf8(hex::decode(report["info"]["hex"].as_str().unwrap()).unwrap())
                .unwrap()
        )
    );
}
pub(super) async fn peer_error(transport: &mut Transport, channel: [u8; 32], reason: &str) {
    let expected = native(Some(reason));
    assert_eq!(expected["events"][1]["peer"], "generic_error");
    let error = hex::decode(
        expected["events"][1]["message"]["data"]["hex"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    let frame = transport.receive(deadline()).await.unwrap();
    assert!(
        matches!(frame.message().unwrap(), codec::Message::Error(m) if m.channel_id == channel && m.data == error)
    );
}
pub(super) async fn failed(running: &mut owner::Running, reason: Option<&str>) {
    let expected = native(reason);
    let owner::Outcome::Failed(owner::Error::Validation(error)) =
        running.finish(deadline()).await.unwrap()
    else {
        panic!("terminal peer failure must release its owner");
    };
    match reason {
        Some(reason) => {
            assert_eq!(expected["result"], "stop");
            assert_eq!(expected["reason"]["tuple"][1]["atom"], reason);
            assert!(
                matches!(error.as_ref(), reestablish::Error::Native(actual) if *actual == reason)
            );
        }
        None => {
            assert_eq!(expected["result"], "exception");
            assert_eq!(expected["class"], "error");
            assert!(expected["events"].as_array().unwrap().is_empty());
            assert!(matches!(error.as_ref(), reestablish::Error::Decode(_)));
        }
    }
}
pub(super) async fn retired(transport: &mut Transport, receiver: &mut Receiver) {
    assert!(matches!(
        transport.receive(deadline()).await,
        Err(opening::Error::Closed)
    ));
    assert!(matches!(
        receiver.recv(deadline()).await,
        Err(ae_node::channels::client::Error::Closed)
    ));
}
pub(super) async fn fill_history(reports: &mut ae_node::channels::client::Session) {
    reports.change_log_keep(4096).unwrap();
    reports.disconnect();
    for size in [(1 << 20) - 1024, 1024, 0] {
        loop {
            match reports
                .report("info", Payload::Info("x".repeat(size)), None, deadline())
                .await
            {
                Err(ae_node::channels::client::Error::Capacity) => break,
                Ok(false) => (),
                other => panic!("bounded history fill: {other:?}"),
            }
        }
    }
}
pub(super) async fn delivery_failed(running: &mut owner::Running) {
    let owner::Outcome::Failed(owner::Error::CloseDelivery {
        validation,
        delivery,
    }) = running.finish(deadline()).await.unwrap()
    else {
        panic!("failed error reporting must still retire the rejected owner");
    };
    assert!(matches!(
        *validation,
        reestablish::Error::Native("chain_hash_mismatch")
    ));
    assert!(matches!(
        *delivery,
        ae_node::channels::client::Error::Capacity
    ));
}
pub(super) async fn interrupted_after_close(running: &mut owner::Running) -> Box<owner::Session> {
    within(async {
        loop {
            assert!(matches!(
                running
                    .finish(Instant::now() + Duration::from_millis(10))
                    .await,
                Err(owner::Error::Timeout)
            ));
            running.stop();
            let owner::Outcome::Interrupted { mut session, error } =
                running.finish(deadline()).await.unwrap()
            else {
                panic!("blocked report owner");
            };
            assert!(matches!(error, owner::Error::Stopped));
            let reports = session.reports().unwrap();
            let closes = reports.history(100, Some(&["evt".into()]), Some(&["close".into()]));
            if closes.is_empty() {
                *running = session.resume(deadline()).unwrap();
                continue;
            }
            assert_eq!(closes.len(), 1);
            let expected = native(Some("chain_hash_mismatch"));
            let native_close = &expected["history"][1];
            assert_eq!(native_close["operation"], closes[0].entry.operation);
            assert_eq!(native_close["tag"], closes[0].entry.tag);
            assert_eq!(
                *closes[0].entry.value,
                HistoryValue::Event(Event::CloseError(
                    native_close["value"]["tuple"][1]["atom"]
                        .as_str()
                        .unwrap()
                        .into()
                ))
            );
            assert!(
                reports
                    .history(
                        100,
                        Some(&["rpt".into(), "snd".into()]),
                        Some(&["error".into()])
                    )
                    .is_empty()
            );
            assert!(
                reports
                    .history(
                        100,
                        Some(&["rcv".into()]),
                        Some(&["channel_reest_ack".into()])
                    )
                    .is_empty()
            );
            return session;
        }
    })
    .await
}
