use super::present;
use serde_json::{Value, json};

#[test]
fn status_network_and_build_labels_follow_original_jsx() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_http_binary_text.json"
    ))
    .unwrap();
    let rows = fixture["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 281);
    for row in rows {
        let input = hex::decode(row["input"].as_str().unwrap()).unwrap();
        let encoded = hex::decode(row["encoded"].as_str().unwrap()).unwrap();
        let expected: String = serde_json::from_slice(&encoded).unwrap();

        let mut status = json!({"listening":true});
        present(&mut status, &input, b"version", b"revision", 60_001);
        assert_eq!(
            status,
            json!({"listening":true,"network_id":expected,"node_version":"version","node_revision":"revision","uptime":"1m:0s.1"}),
            "{row}"
        );
        present(&mut status, b"ae_mainnet", &input, b"revision", 60_001);
        assert_eq!(
            status,
            json!({"listening":true,"network_id":"ae_mainnet","node_version":expected,"node_revision":"revision","uptime":"1m:0s.1"}),
            "{row}"
        );
        present(&mut status, b"ae_uat", b"version", &input, 60_001);
        assert_eq!(
            status,
            json!({"listening":true,"network_id":"ae_uat","node_version":"version","node_revision":expected,"uptime":"1m:0s.1"}),
            "{row}"
        );
    }
}

#[test]
fn status_uses_elapsed_time_and_preserves_empty_and_unicode_labels() {
    for (elapsed, expected) in [
        (0, "0s.0"),
        (59_999, "59s.999"),
        (60_000, "1m:0s.0"),
        (3_599_999, "59m:59s.999"),
        (3_600_001, "1h:0m:0s"),
        (86_399_999, "23h:59m:59s"),
        (86_400_001, "1d:0h:0m:0s"),
        (31_536_000_999, "365d:0h:0m:0s"),
    ] {
        let mut status = json!({});
        present(
            &mut status,
            "ae_réseau".as_bytes(),
            b"",
            "édition-β".as_bytes(),
            elapsed,
        );
        assert_eq!(
            status,
            json!({
                "network_id": "ae_réseau", "node_version": "", "node_revision": "édition-β", "uptime": expected
            })
        );
    }
}

#[test]
fn status_keeps_custom_network_bytes_unchanged() {
    use ae_protocol::{Activation, NetworkProfile, Protocol};
    let id = b"ae_test_\xed\xa0A\xff";
    let profile = NetworkProfile::custom(
        id.to_vec(),
        vec![Activation {
            height: 0,
            protocol: Protocol::Roma,
        }],
    )
    .unwrap();
    let mut status = json!({});
    present(&mut status, profile.network_id(), b"v", b"rev", 0);
    // JSX consumes all three bytes of a surrogate-shaped sequence.
    assert_eq!(status["network_id"], "ae_test_\u{fffd}\u{fffd}");
    assert_eq!(profile.network_id(), id);
}
