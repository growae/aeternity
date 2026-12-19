use super::present;
use serde_json::{Value, json};

#[test]
fn status_build_labels_follow_original_jsx_in_both_positions() {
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
        present(&mut status, &input, b"revision", 60_001);
        assert_eq!(
            status,
            json!({"listening":true,"node_version":expected,"node_revision":"revision","uptime":"1m:0s.1"}),
            "{row}"
        );
        present(&mut status, b"version", &input, 60_001);
        assert_eq!(
            status,
            json!({"listening":true,"node_version":"version","node_revision":expected,"uptime":"1m:0s.1"}),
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
        present(&mut status, b"", "édition-β".as_bytes(), elapsed);
        assert_eq!(
            status,
            json!({
                "node_version": "", "node_revision": "édition-β", "uptime": expected
            })
        );
    }
}
