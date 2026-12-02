// Original aesc_fsm callbacks, fa2a6d7; four projected native history traces.
// Copyright (c) Aeternity developers. ISC notice: repository LICENSE.
use ae_channels::{codec, opening::reconnect::Binding};
use ae_node::channels::{client::HistoryValue, update_session::Session};

pub(in super::super) fn check(session: &mut Session, case: &str, binding: Binding, raw: &[u8]) {
    let fixture: serde_json::Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/erlang_channel_reconnect_history.json"
    )))
    .unwrap();
    let expected = fixture[case]["log_tags"].as_array().unwrap();
    let history = session.reports().history(100, None, None);
    assert_eq!(
        history
            .iter()
            .take(expected.len())
            .map(|e| e.entry.tag.as_str())
            .collect::<Vec<_>>(),
        expected
            .iter()
            .map(|s| s.as_str().unwrap())
            .collect::<Vec<_>>(),
        "{case}"
    );
    let peer = history
        .iter()
        .filter(|e| {
            matches!(
                e.entry.tag.as_str(),
                "channel_reestablish" | "channel_reest_ack"
            )
        })
        .filter(|e| matches!(e.entry.value.as_ref(), HistoryValue::Peer(_)))
        .collect::<Vec<_>>();
    assert_eq!(
        peer.len(),
        2,
        "exactly one reconnect send and receive, including after backpressure"
    );
    let initiator = case == "restart_initiator";
    for (index, entry) in peer.iter().enumerate() {
        assert_eq!(
            entry.entry.operation,
            if (index == 0) == initiator {
                "rcv"
            } else {
                "snd"
            }
        );
        let HistoryValue::Peer(peer) = entry.entry.value.as_ref() else {
            unreachable!()
        };
        let message = peer.message().unwrap();
        assert_eq!(message.name(), entry.entry.tag);
        let body = match message {
            codec::Message::ChannelReestablishAck(body) if index == 0 => body,
            codec::Message::ChannelReestablish(body) if index == 1 => body,
            _ => panic!("handshake history order"),
        };
        assert_eq!(body.chain_hash, binding.chain);
        assert_eq!(body.channel_id, binding.channel);
        assert_eq!(body.tx, raw);
    }
    for entry in history.iter().filter(|e| e.entry.operation == "rpt") {
        assert!(entry.entry.value.as_report().is_some());
    }
}
