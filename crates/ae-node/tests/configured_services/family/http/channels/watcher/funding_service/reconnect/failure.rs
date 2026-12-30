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
pub(super) async fn debug_on_restart(lease: &ae_node::channels::cache::Lease, error: bool) {
    reports_on_restart(lease, error, true, true).await;
}
pub(super) async fn reports_on_restart(
    lease: &ae_node::channels::cache::Lease,
    error: bool,
    info: bool,
    debug: bool,
) {
    let mut saved = lease.fetch(deadline()).await.unwrap();
    let mut policy = ae_channels::options::Cached::from_cache(&saved.options)
        .unwrap()
        .report;
    policy.flags.set("info", info).unwrap();
    policy.flags.set("debug", debug).unwrap();
    policy.flags.set("error", error).unwrap();
    policy.log_keep = 64;
    policy.write_cache(&mut saved.options).unwrap();
    lease
        .update_options_if_current(saved.state, saved.options, deadline())
        .await
        .unwrap();
}

// The original callback raises before close/2. The owner still invokes
// terminate/3, reporting the exception and the unmodified history in order.
pub(super) async fn ack_exception(
    receiver: &mut Receiver,
    channel: [u8; 32],
    token: &Token,
    info: bool,
    debug: bool,
    case: Case,
) {
    if info {
        let died = receiver
            .recv(deadline())
            .await
            .expect("missing callback death")
            .message;
        assert_eq!(died.channel, Some(channel));
        assert_eq!(died.tag, "info");
        let Payload::Died(reason) = &died.info else {
            panic!("expected callback death")
        };
        match case {
            Case::DecodeBytes(bytes) => decode_term(reason, bytes),
            Case::LostChannel => assert_eq!(
                reason.missing_channel_term(),
                Some(("badmatch", ("error", "not_found")))
            ),
            _ => {
                let expected = native(None);
                let fields = &expected["reason"]["tuple"];
                let (tag, value, input, tail) =
                    reason.trailing_binary_term().expect("trailing binary term");
                assert_eq!(fields[0]["atom"], tag);
                for (part, index) in [(value, 1), (input, 2), (tail, 3)] {
                    assert_eq!(fields[index]["binary"], hex::encode(part));
                }
            }
        }
    }
    if debug {
        let snapshot = receiver.recv(deadline()).await.unwrap().message;
        assert_eq!(snapshot.channel, Some(channel));
        assert_eq!(snapshot.tag, "debug");
        let Payload::Log(rows) = &snapshot.info else {
            panic!("missing terminal snapshot")
        };
        let tags = rows
            .iter()
            .map(|r| (r.entry.operation.as_str(), r.entry.tag.as_str()))
            .collect::<Vec<_>>();
        let mut expected = vec![("snd", "channel_reestablish")];
        if info {
            expected.push(("rpt", "info"));
        }
        assert_eq!(tags, expected);
        if info {
            assert_eq!(
                rows[1].entry.value.as_report().unwrap().info,
                Payload::FsmUp(token.clone())
            );
        }
    }
}

pub(super) async fn terminal(receiver: &mut Receiver, channel: [u8; 32], case: Case) {
    use ae_node::channels::client::ExitReason;
    let responder = matches!(case, Case::BadRequest);
    let reason = if responder {
        "invalid_reestablish"
    } else {
        "chain_hash_mismatch"
    };
    let expected = native(Some(reason));
    let stop = &expected["reason"]["tuple"];
    assert_eq!(stop[0]["atom"], "error");
    let died = receiver
        .recv(deadline())
        .await
        .expect("termination follows the peer error")
        .message;
    assert_eq!(died.channel, Some(channel));
    assert_eq!(died.tag, "info");
    assert_eq!(
        died.info,
        Payload::Died(ExitReason::Error(stop[1]["atom"].as_str().unwrap().into()))
    );
    if matches!(case, Case::BadAckSlow) {
        // Default flags omit the snapshot. retired() checks the queue is empty.
        return;
    }
    let snapshot = receiver.recv(deadline()).await.unwrap().message;
    assert_eq!(snapshot.channel, Some(channel));
    assert_eq!(snapshot.tag, "debug");
    let Payload::Log(rows) = &snapshot.info else {
        panic!("missing terminal snapshot")
    };
    let tags = rows
        .iter()
        .map(|r| (r.entry.operation.as_str(), r.entry.tag.as_str()))
        .collect::<Vec<_>>();
    let mut entries = vec![];
    if !matches!(case, Case::BadAckMutedError) {
        entries.push(("rpt", "error"));
        assert_eq!(
            rows[0].entry.value.as_report().unwrap().info,
            Payload::Info(reason.into())
        );
    }
    let close = entries.len();
    entries.push(("evt", "close"));
    if !responder {
        entries.push(("snd", "channel_reestablish"));
    }
    entries.push(("rpt", "info"));
    // terminate/3 snapshots the state before reporting death. The failed
    // request and generic peer error are not appended as peer history.
    assert_eq!(tags, entries);
    assert_eq!(
        *rows[close].entry.value,
        HistoryValue::Event(Event::CloseError(reason.into()))
    );
    assert!(matches!(
        rows.last().unwrap().entry.value.as_report().unwrap().info,
        Payload::FsmUp(_)
    ));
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

// OTP 26 aesc_fsm:reestablish_init/3 and terminate/3, fa2a6d7.
// The inner list's sibling byte is outside the failed pattern match.
pub(super) const ACK_INPUTS: [&[u8]; 7] = [
    &[0xc4, 1, 0xc2, 2, 3, 5],
    &[0x84, 4, 2],
    &[0xc3, 0xc1, 0x81, 10],
    &[0xc3, 0xb9, 5, 1, 3],
    &[0xb9, 255],
    &[0xb8, 0],
    &[],
];
pub(super) async fn lost_channel(running: &mut owner::Running) {
    let owner::Outcome::Failed(owner::Error::Validation(error)) =
        running.finish(deadline()).await.unwrap()
    else {
        panic!("expected raised lookup")
    };
    assert!(matches!(error.as_ref(), reestablish::Error::MissingChannel));
}
fn decode_term(reason: &ae_node::channels::client::ExitReason, bytes: &[u8]) {
    use ae_codec::rlp::Rlp::{Bytes, List};
    use ae_node::channels::client::ExitReason;
    if let Some((name, _)) = ENVELOPES.iter().find(|(_, input)| input == bytes) {
        assert!(
            !matches!(reason, ExitReason::TransactionDecode(_)),
            "lost original envelope reason for {name}"
        );
        return check_envelope(reason, name);
    }
    if let Some((name, _)) = NESTED_ACKS.iter().find(|(_, input)| input == bytes) {
        return check_nested(reason, name);
    }
    match bytes {
        [0xc4, ..] => {
            let (tag, value, input, tail) = reason.trailing_list_term().expect("trailing list");
            assert_eq!((tag, input, tail), ("trailing", bytes, &[5u8][..]));
            assert_eq!(
                value,
                vec![Bytes(&[1]), List(vec![Bytes(&[2]), Bytes(&[3])])]
            );
        }
        [0xb8, 0] => assert_eq!(
            *reason,
            ExitReason::Exception("leading_zeroes_in_size".into())
        ),
        [] => assert_eq!(*reason, ExitReason::Exception("function_clause".into())),
        _ => {
            let expected: &[u8] = match bytes {
                [0x84, ..] => &[4, 2],
                [0xb9, ..] => &[255],
                [0xc3, ..] => &[],
                _ => panic!("unexpected packet"),
            };
            assert_eq!(reason.badmatch_binary_term(), Some(("badmatch", expected)));
        }
    }
}

// OTP 26, aetx_sign and aesc_fsm at fa2a6d7. Each input is the complete
// acknowledgement transaction, including all signed wrappers.
pub(super) static NESTED_ACKS: std::sync::LazyLock<Vec<(String, Vec<u8>)>> =
    std::sync::LazyLock::new(|| {
        let entries: Vec<(String, String)> = serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/reestablish_nested_ack.json"
        )))
        .unwrap();
        assert_eq!(entries.len(), 12);
        entries
            .into_iter()
            .map(|(name, bytes)| (name, hex::decode(bytes).unwrap()))
            .collect()
    });
fn check_nested(reason: &ae_node::channels::client::ExitReason, name: &str) {
    use ae_codec::rlp::Rlp::{Bytes, List};
    use ae_node::channels::client::ExitReason;
    match name {
        "inner_binary" => assert_eq!(
            reason.trailing_binary_term(),
            Some(("trailing", &[1u8][..], &[1u8, 2][..], &[2u8][..]))
        ),
        "inner_list" | "ga_both_list" => assert_eq!(
            reason.trailing_list_term(),
            Some((
                "trailing",
                vec![Bytes(&[1]), List(vec![Bytes(&[2]), Bytes(&[3])])],
                &[0xc4, 1, 0xc2, 2, 3, 5][..],
                &[5u8][..]
            ))
        ),
        "inner_empty" => assert_eq!(*reason, ExitReason::Exception("function_clause".into())),
        "ga2_length" => assert_eq!(
            *reason,
            ExitReason::Exception("leading_zeroes_in_size".into())
        ),
        "inner_tx" | "payer_inner" => assert_eq!(
            reason.badmatch_binary_term(),
            Some(("badmatch", &[4u8, 2][..]))
        ),
        _ => {
            let expected: &[u8] = match name {
                "short_signature" | "ga1_signature" | "payer_ga" => &[3, 4],
                "empty_signature" => &[],
                "long_signature" => &[6; 65],
                _ => panic!("unexpected case {name}"),
            };
            assert!(
                !matches!(reason, ExitReason::TransactionDecode(_)),
                "lost the signed transaction match for {name}"
            );
            assert_eq!(
                reason.badmatch_signature_term(),
                Some(("badmatch", (expected.len(), expected)))
            );
        }
    }
}

// Full signed transactions from OTP 26 aesc_fsm at fa2a6d7.
pub(super) static ENVELOPES: std::sync::LazyLock<Vec<(String, Vec<u8>)>> =
    std::sync::LazyLock::new(|| {
        let entries: Vec<(String, String)> = serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/reestablish_envelopes.json"
        )))
        .unwrap();
        assert_eq!(entries.len(), 20);
        entries
            .into_iter()
            .map(|(name, bytes)| (name, hex::decode(bytes).unwrap()))
            .collect()
    });
fn check_envelope(reason: &ae_node::channels::client::ExitReason, name: &str) {
    use ae_codec::rlp::Rlp::{Bytes, List};
    use ae_tx::envelope::{Failure::*, Kind::*, TEMPLATE};
    let result = reason
        .signed_envelope_term()
        .expect("aetx_sign envelope reason");
    let suffix = match name {
        "scalar" | "nested_scalar" | "empty_list" => 0,
        "tag_only" => 1,
        "no_body" => 2,
        "missing_transaction" | "ga1_missing" => 3,
        "extra" | "ga2_extra" => 4,
        "wrong_tag" | "wrong_version" | "unknown_tag" | "payer_version" => {
            let (tag, version, frame) = match name {
                "wrong_tag" => (12, 1, "wrong_tag"),
                "unknown_tag" => (250, 1, "unknown_tag"),
                _ => (11, 2, "wrong_version"),
            };
            let (_, input) = ENVELOPES.iter().find(|(n, _)| n == frame).unwrap();
            let tags = [tag];
            let versions = [version];
            let decoded = vec![Bytes(&tags), Bytes(&versions), List(vec![]), Bytes(&[3])];
            assert_eq!(
                result,
                IllegalSerialization {
                    tag: (tag as u64).into(),
                    version: (version as u64).into(),
                    decoded,
                    input
                }
            );
            return;
        }
        _ => {
            let (field, value) = match name {
                "bad_tag" => (("tag", Integer), List(vec![Bytes(&[5])])),
                "bad_vsn" => (("vsn", Integer), Bytes(&[0, 2])),
                "bad_signatures" | "tag_and_field" => (("signatures", Binaries), Bytes(&[4])),
                "bad_transaction" => (("transaction", Binary), List(vec![])),
                "bad_element" | "nested_element" => {
                    assert_eq!(
                        result,
                        IllegalField {
                            field: ("signatures", Binaries),
                            value: List(vec![Bytes(&[4]), List(vec![]), List(vec![Bytes(&[1])])]),
                            expected: Binary,
                            offending: List(vec![])
                        }
                    );
                    return;
                }
                _ => panic!("unexpected case {name}"),
            };
            assert_eq!(
                result,
                IllegalField {
                    field,
                    value: value.clone(),
                    expected: field.1,
                    offending: value
                }
            );
            return;
        }
    };
    let values = match name {
        "scalar" | "nested_scalar" => Bytes(&[4]),
        "extra" | "ga2_extra" => List(vec![Bytes(&[1]), List(vec![Bytes(&[2])])]),
        _ => List(vec![]),
    };
    assert_eq!(
        result,
        IllegalTemplateOrValues {
            remaining: &TEMPLATE[suffix..],
            values
        }
    );
}
