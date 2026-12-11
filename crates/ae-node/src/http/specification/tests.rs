use super::*;
use serde_json::Value;
use std::{cell::Cell, collections::BTreeMap};

fn template() -> &'static [u8] {
    // This asset must be supplied by independent native capture, never by a
    // Rust-generated expected-value fixture.
    include_bytes!("oas3.json")
}

#[test]
fn specification_cache_only_keeps_success_and_shares_the_prepared_snapshot() {
    let cache = Cache::default();
    assert!(matches!(cache.snapshot(), Err(Error::Unprepared)));
    let calls = Cell::new(0);
    assert!(matches!(
        cache.prepare_with(|| {
            calls.set(calls.get() + 1);
            Err(Error::Asset)
        }),
        Err(Error::Asset)
    ));
    assert!(matches!(cache.snapshot(), Err(Error::Unprepared)));
    let prepared = cache
        .prepare_with(|| {
            calls.set(calls.get() + 1);
            Snapshot::new(template(), b"0.1.0")
        })
        .unwrap();
    assert_eq!(calls.get(), 2);
    let again = cache
        .prepare_with(|| {
            calls.set(calls.get() + 1);
            Err(Error::Asset)
        })
        .unwrap();
    assert_eq!(calls.get(), 2);
    assert!(Arc::ptr_eq(&prepared, &again));
    assert!(Arc::ptr_eq(&prepared, &cache.snapshot().unwrap()));
    assert!(Arc::ptr_eq(
        &prepared,
        &cache.prepare(&vec![b'x'; VERSION_BYTES + 1]).unwrap()
    ));
    let other = Cache::default().prepare(b"0.1.1").unwrap();
    assert!(!Arc::ptr_eq(&prepared, &other));
    assert_ne!(prepared.body(), other.body());
    assert_ne!(prepared.tag(), other.tag());
}

#[test]
fn specification_version_bounds_fail_without_caching_and_allow_real_retry() {
    let cache = Cache::default();
    assert!(matches!(
        cache.prepare(&vec![b'x'; VERSION_BYTES + 1]),
        Err(Error::Limit)
    ));
    assert!(matches!(cache.snapshot(), Err(Error::Unprepared)));
    assert!(matches!(cache.prepare(&[0xff]), Err(Error::Version)));
    assert!(matches!(cache.snapshot(), Err(Error::Unprepared)));
    let version = vec![b'x'; VERSION_BYTES];
    let snapshot = cache.prepare(&version).unwrap();
    let body: Value = serde_json::from_slice(snapshot.body()).unwrap();
    assert_eq!(
        body["info"]["version"].as_str().unwrap().as_bytes(),
        version
    );
    assert!(Arc::ptr_eq(&snapshot, &cache.snapshot().unwrap()));
    assert_eq!(snapshot.tag().len(), 40);
    assert!(
        snapshot
            .tag()
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'A'..=b'F').contains(&b))
    );
}

#[test]
fn specification_substitution_preserves_all_other_asset_bytes_and_json_values() {
    let bytes = template();
    let original: Value = serde_json::from_slice(bytes).unwrap();
    assert_eq!(original["info"]["version"], "__AETERNITY_BUILD_VERSION__");
    let position = bytes
        .windows(VERSION_TOKEN.len())
        .position(|v| v == VERSION_TOKEN)
        .unwrap();
    assert_eq!(
        bytes
            .windows(VERSION_TOKEN.len())
            .filter(|v| *v == VERSION_TOKEN)
            .count(),
        1
    );
    for version in [
        "",
        "0.1.0",
        "a\"\\/\t\r\n\u{0}\u{1f}",
        "é\u{2028}\u{2029}🦀",
    ] {
        let output = render(bytes, version.as_bytes()).unwrap();
        assert!(output.starts_with(&bytes[..position]));
        assert!(output.ends_with(&bytes[position + VERSION_TOKEN.len()..]));
        let actual: Value = serde_json::from_slice(&output).unwrap();
        let mut expected = original.clone();
        expected["info"]["version"] = version.into();
        assert_eq!(actual, expected);
    }
    // These are structural/property controls. Native byte/tag expectations are
    // supplied separately by the independent capture before acceptance.
}

#[test]
fn specification_aggregate_output_bound_precedes_render_allocation() {
    assert_eq!(render(b"{}", b"0.1.0"), Err(Error::Asset));
    let mut duplicate = template().to_vec();
    duplicate.extend_from_slice(VERSION_TOKEN);
    assert_eq!(render(&duplicate, b"0.1.0"), Err(Error::Asset));
    let mut bounded = template().to_vec();
    bounded.resize(DOCUMENT_BYTES, b' ');
    let expanding = vec![0; VERSION_BYTES];
    assert_eq!(render(&bounded, &expanding), Err(Error::Limit));
    bounded.push(b' ');
    assert_eq!(render(&bounded, b"0.1.0"), Err(Error::Limit));
    assert!(render(template(), &expanding).is_ok());
}

#[test]
fn specification_respond_needs_only_the_prepared_snapshot_and_request_headers() {
    let snapshot = Cache::default().prepare(b"0.1.0").unwrap();
    let headers = BTreeMap::new();
    let response = snapshot.respond("GET", &headers);
    assert_eq!(response.body, snapshot.body());
    let mut repeated = headers;
    repeated.insert("if-none-match".into(), response.headers["etag"].clone());
    let conditional = snapshot.respond("GET", &repeated);
    assert!(conditional.body.is_empty());
    // This dependency/round-trip control is not a native wire fixture.
    assert_eq!(conditional.headers["etag"], response.headers["etag"]);
}

fn native_fixture() -> Value {
    let source = include_bytes!("../../../tests/fixtures/erlang_http_specification.json");
    assert!(source.len() <= 32 << 20);
    let fixture: Value = serde_json::from_slice(source).unwrap();
    assert_eq!(fixture["schema"], 1);
    fixture
}
fn native_bytes(encoded: &Value, limit: usize) -> Vec<u8> {
    let encoded = encoded.as_str().unwrap();
    assert!(encoded.len() <= limit * 2);
    hex::decode(encoded).unwrap()
}
fn native_body(fixture: &Value, reference: &Value) -> Vec<u8> {
    let hash = reference["body_sha256"].as_str().unwrap();
    let stored = &fixture["bodies"][hash];
    let body = native_bytes(&stored["hex"], DOCUMENT_BYTES);
    assert_eq!(body.len() as u64, stored["length"].as_u64().unwrap());
    assert_eq!(
        body.len() as u64,
        reference["body_length"].as_u64().unwrap()
    );
    assert_eq!(hex::encode(ae_crypto::sha256(&body).0), hash);
    body
}

#[test]
fn specification_native_full_documents_versions_and_callback_contract() {
    let fixture = native_fixture();
    let versions = fixture["direct"].as_array().unwrap();
    assert!(!versions.is_empty() && versions.len() <= 16);
    let mut seen = std::collections::BTreeSet::new();
    for version in versions {
        let id = version["id"].as_str().unwrap();
        assert!(seen.insert(id));
        let effective = native_bytes(&version["effective_version_hex"], VERSION_BYTES);
        let expected = native_body(&fixture, &version["document"]);
        let cache = Cache::default();
        let snapshot = cache.prepare(&effective).unwrap();
        assert_eq!(
            snapshot.body(),
            expected,
            "{id}: complete rendered document"
        );
        assert_eq!(
            snapshot.tag(),
            version["etag_unquoted"].as_str().unwrap(),
            "{id}: native SHA-1 tag"
        );
        assert!(Arc::ptr_eq(&snapshot, &cache.snapshot().unwrap()));
        let callbacks = &version["callbacks"];
        assert_eq!(callbacks["init"]["protocol"], "cowboy_rest");
        assert_eq!(
            native_body(&fixture, &callbacks["init"]["spec"]),
            snapshot.body()
        );
        assert_eq!(callbacks["allowed_methods"], serde_json::json!(["GET"]));
        assert_eq!(
            callbacks["content_types_accepted"],
            serde_json::json!([["application/json", "handle_request_json"]])
        );
        assert_eq!(
            callbacks["content_types_provided"],
            serde_json::json!([["application/json", "handle_request_json"]])
        );
        assert_eq!(callbacks["generate_etag"]["strength"], "strong");
        assert_eq!(callbacks["generate_etag"]["value"], snapshot.tag());
        let response = snapshot.respond("GET", &BTreeMap::new());
        assert_eq!(
            response.status as u64,
            callbacks["handle_request_json"]["status"].as_u64().unwrap()
        );
        assert_eq!(
            response.body,
            native_body(&fixture, &callbacks["handle_request_json"]["body"])
        );
        assert_eq!(callbacks["handle_request_json"]["result"], "stop");
        assert_eq!(response.headers["content-type"], "application/json");
        assert_eq!(response.headers["etag"], format!("\"{}\"", snapshot.tag()));
        let body: Value = serde_json::from_slice(snapshot.body()).unwrap();
        assert_eq!(
            body["info"]["version"].as_str().unwrap().as_bytes(),
            effective
        );
        if id == "sentinel" {
            assert_eq!(template(), expected);
        }
        assert!(version["cold_cache_before"]["spec"].is_null());
        assert_eq!(
            native_body(&fixture, &version["cache_after"]["spec"]),
            snapshot.body()
        );
    }
    assert!(seen.contains("sentinel"));
    // The record/protocol shapes above identify the original six callbacks;
    // Rust exposes a snapshot API instead of implementing Cowboy callbacks.
    // The direct response cast is not itself a wire or listener observation.
}

#[test]
fn specification_native_successful_cache_observations_preserve_snapshot_identity() {
    let fixture = native_fixture();
    let rows = fixture["cache"].as_array().unwrap();
    assert_eq!(rows.len(), 6);
    let expected_ids = [
        "cold_spec",
        "warm_both_after_file_change",
        "clear_version_only",
        "clear_spec",
        "failed_document_not_cached",
        "successful_retry",
    ];
    for (row, id) in rows.iter().zip(expected_ids) {
        assert_eq!(row["id"], id);
    }
    let version_a = native_bytes(&rows[0]["cache"]["version_hex"], VERSION_BYTES);
    let version_b = native_bytes(&rows[2]["cache"]["version_hex"], VERSION_BYTES);
    assert_ne!(version_a, version_b);
    let cache = Cache::default();
    let first = cache.prepare(&version_a).unwrap();
    assert_eq!(first.body(), native_body(&fixture, &rows[0]["returned"]));
    for row in &rows[1..3] {
        let warm = cache.prepare(&version_b).unwrap();
        assert!(Arc::ptr_eq(&first, &warm));
        assert_eq!(warm.body(), native_body(&fixture, &row["returned"]));
    }
    let replacement = Cache::default();
    let second = replacement.prepare(&version_b).unwrap();
    assert!(!Arc::ptr_eq(&first, &second));
    assert_eq!(second.body(), native_body(&fixture, &rows[3]["returned"]));
    assert_ne!(first.body(), second.body());
    assert!(rows[4]["cache"]["spec"].is_null());
    let retry = Cache::default();
    let calls = Cell::new(0);
    assert!(matches!(
        retry.prepare_with(|| {
            calls.set(calls.get() + 1);
            Err(Error::Asset)
        }),
        Err(Error::Asset)
    ));
    assert!(matches!(retry.snapshot(), Err(Error::Unprepared)));
    let restored = retry
        .prepare_with(|| {
            calls.set(calls.get() + 1);
            Snapshot::new(template(), &version_b)
        })
        .unwrap();
    assert_eq!(calls.get(), 2);
    assert_eq!(restored.body(), native_body(&fixture, &rows[5]["returned"]));
    assert!(Arc::ptr_eq(&restored, &retry.snapshot().unwrap()));
    // Rust snapshots have owner lifetime, not independently mutable VERSION
    // and spec ETS tables. Replacing an owner represents explicit spec-cache
    // replacement here. The typed injected failure tests successful-only
    // retention, not native filesystem exception-class or YAML-loader parity.
}
