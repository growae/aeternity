use super::*;
use ae_sync::keys;
use ae_types::AccountPublicKey;
use serde_json::json;

fn corpus() -> Value {
    fn unpack(v: &Value, pool: &Value) -> Value {
        match v {
            Value::Object(m) if m.len() == 1 && m.contains_key("$ref") => {
                unpack(&pool[m["$ref"].as_u64().unwrap() as usize], pool)
            }
            Value::Object(m) => m
                .iter()
                .map(|(k, v)| (k.clone(), unpack(v, pool)))
                .collect(),
            Value::Array(a) => a.iter().map(|v| unpack(v, pool)).collect(),
            _ => v.clone(),
        }
    }
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_http_internal_identity.json"
    ))
    .unwrap();
    unpack(&fixture["root"], &fixture["values"])
}

#[test]
fn native_internal_identity_wrappers_preserve_queries_schemas_and_error_headers() {
    let fixture = corpus();
    assert_eq!(fixture["rows"].as_array().unwrap().len(), 10920);
    for row in fixture["rows"].as_array().unwrap() {
        let input = &fixture["inputs"][row["id"].as_u64().unwrap() as usize];
        let operation = Operation::ALL
            .into_iter()
            .find(|op| op.id() == input["operation"])
            .unwrap();
        let v3 = row["module"] == "oas_endpoints";
        let strings = if v3 {
            super::super::transport::strings(row["query"]["query"].as_str().unwrap())
        } else {
            Ok(false)
        };
        assert_eq!(row["logic_reads"], u64::from(strings.is_ok()), "{row}");
        let mut response = strings
            .map(|strings| {
                let mut response = Response::json(
                    input["code"].as_u64().unwrap() as u16,
                    input["body"].clone(),
                );
                response.headers.extend(
                    input["headers"]
                        .as_object()
                        .unwrap()
                        .iter()
                        .map(|(k, v)| (k.clone(), v.as_str().unwrap().into())),
                );
                finish(operation, v3, strings, response)
            })
            .unwrap_or_else(|response| response);
        let config = Config::default();
        response.stamp(
            &config,
            &[("origin".into(), "https://client.example".into())].into(),
            Some(99),
        );
        let expected = &row["result"]["response"];
        assert_eq!(
            u64::from(response.status),
            expected["code"].as_u64().unwrap(),
            "{input} {row}"
        );
        if row["result"]["kind"] == "stream_error" {
            assert!(response.body.is_empty(), "{row}");
            assert!(!response.headers.contains_key("x-ae-height"));
            assert!(!response.headers.contains_key("access-control-allow-origin"));
        } else {
            assert_eq!(
                serde_json::from_slice::<Value>(&response.body).unwrap(),
                expected["body"],
                "{input} {row}"
            );
            for (k, v) in expected["headers"].as_object().unwrap() {
                // Date/server/length are added by the socket writer, after
                // this response stage. Check the length against its payload.
                if k == "content-length" {
                    assert_eq!(response.body.len().to_string(), v.as_str().unwrap());
                    continue;
                }
                if matches!(k.as_str(), "date" | "server") {
                    continue;
                }
                assert_eq!(
                    response.headers.get(k).map(String::as_str),
                    v.as_str(),
                    "{row}"
                );
            }
        }
    }
    for (version, v3) in [("v2", false), ("v3", true)] {
        for op in [Operation::NodePublicKey, Operation::Crash] {
            let spec = &fixture["catalog"][version][op.id()];
            assert_eq!(spec["path"], op.path());
            assert_eq!(spec["tags"], json!(op.tags()));
            assert!(
                super::super::response::route(
                    &format!("/{version}{}", op.path()),
                    &Config {
                        target: super::super::Target::Internal,
                        groups: ["internal".into()].into(),
                        ..Default::default()
                    }
                )
                .is_some_and(|(version, _)| version == v3)
            );
        }
    }
}

#[test]
fn signing_dispatch_matches_native_missing_key_and_crash_without_reading_peer_identity() {
    let fixture = corpus();
    let mut matched = 0;
    for row in fixture["dispatch"].as_array().unwrap() {
        let input = &row["input"];
        if input["failure"] != "none" {
            continue;
        }
        let response = if input["operation"] == "GetCrashRequest" {
            assert_eq!(row["reads"], 0);
            Response::internal()
        } else {
            assert_eq!(row["reads"], 1);
            match input["mode"].as_str().unwrap() {
                "ok" => {
                    let mut bytes = [0; 32];
                    bytes[31] = 1;
                    Response::json(
                        200,
                        super::super::key::signing_body(AccountPublicKey(bytes)),
                    )
                }
                "missing" => super::super::key::signing_failure(keys::Error::KeyNotFound),
                "other_error" | "exception" | "unexpected" | "wrong_type" => {
                    super::super::key::signing_failure(keys::Error::Stopped)
                }
                "rejected" => super::super::key::signing_failure(keys::Error::Busy),
                // Captured invalid dependency types/widths cannot be represented
                // by the typed key worker; the wrapper test still checks them.
                _ => continue,
            }
        };
        assert_eq!(row["queue"], "http_update");
        assert_eq!(u64::from(response.status), row["code"].as_u64().unwrap());
        assert_eq!(
            serde_json::from_slice::<Value>(&response.body).unwrap(),
            row["body"]
        );
        matched += 1;
    }
    assert_eq!(matched, 18);
}

#[test]
fn internal_get_admission_checks_stability_before_shared_update_capacity() {
    let updates = Arc::new(Semaphore::new(1));
    let accepted = admit(true, updates.clone()).unwrap();
    for (ready, reason, retry) in [
        (false, "Not yet started", "30"),
        (true, "Temporary overload", "3"),
    ] {
        let response = admit(ready, updates.clone()).unwrap_err();
        assert_eq!(response.status, 503);
        assert_eq!(response.headers["retry-after"], retry);
        assert_eq!(
            serde_json::from_slice::<Value>(&response.body).unwrap(),
            json!({"reason":reason})
        );
    }
    drop(accepted);
    assert!(admit(true, updates.clone()).is_ok());
    updates.close();
    let closed = admit(true, updates).unwrap_err();
    assert_eq!(closed.status, 503);
    assert_eq!(closed.headers["retry-after"], "30");
}
