use super::*;
use std::sync::LazyLock;

static FIXTURE: LazyLock<Value> = LazyLock::new(|| {
    fn unpack(v: &Value, pool: &[Value]) -> Value {
        match v {
            Value::Object(m) if m.len() == 1 && m.contains_key("$ref") => {
                unpack(&pool[m["$ref"].as_u64().unwrap() as usize], pool)
            }
            Value::Object(m) => Value::Object(
                m.iter()
                    .map(|(k, v)| (k.clone(), unpack(v, pool)))
                    .collect(),
            ),
            Value::Array(a) => Value::Array(a.iter().map(|v| unpack(v, pool)).collect()),
            v => v.clone(),
        }
    }
    let v: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/erlang_http_construction_schema.json"
    ))
    .unwrap();
    unpack(&v["root"], v["values"].as_array().unwrap())
});

#[test]
fn original_construction_wrappers_preserve_all_request_response_and_query_outcomes() {
    let rows = FIXTURE["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 19776);
    let mut counts = std::collections::BTreeMap::new();
    for (index, row) in rows.iter().enumerate() {
        let input = &FIXTURE["inputs"][row["id"].as_u64().unwrap() as usize];
        let endpoint = Endpoint::from_id(input["operation"].as_str().unwrap()).unwrap();
        *counts.entry(endpoint.id()).or_insert(0) += 1;
        let raw = hex::decode(input["raw"].as_str().unwrap()).unwrap();
        let body = match input["mode"].as_str().unwrap() {
            "no_body" => Body::Complete(&[]),
            "more" => Body::More(&raw),
            "fin" => Body::Complete(&raw),
            _ => unreachable!(),
        };
        let v3 = row["module"] == "oas_endpoints";
        let parsed = request(
            endpoint,
            body,
            v3,
            row["query"]["query"].as_str().unwrap(),
            Limits::default(),
        );
        let outcome = match parsed {
            Ok(parsed) => {
                assert_eq!(row["logic_reads"], 1, "row {index} input {}", row["id"]);
                let mut params = json!({});
                params[endpoint.request_name(v3)] = parsed.input;
                if v3 {
                    params["int-as-string"] = json!(parsed.strings);
                }
                assert_eq!(params, row["logic_params"], "row {index}");
                render(
                    endpoint,
                    input["code"].as_u64().unwrap() as u16,
                    input["body"].clone(),
                    v3,
                    parsed.strings,
                    Limits::default(),
                )
            }
            Err(error) => {
                assert_eq!(
                    row["logic_reads"], 0,
                    "row {index}, input {}: {error:?}",
                    row["id"]
                );
                Err(error)
            }
        };
        let (kind, code, body) = match outcome {
            Ok(value) => ("reply", input["code"].as_u64().unwrap() as u16, value),
            Err(error) => {
                let kind = if matches!(error, Error::Stream(_)) {
                    "stream_error"
                } else {
                    "reply"
                };
                let response = error.response();
                let value = if response.body.is_empty() {
                    json!("")
                } else {
                    serde_json::from_slice(&response.body).unwrap()
                };
                (kind, response.status, value)
            }
        };
        let expected = &row["result"];
        assert_eq!(kind, expected["kind"], "row {index}, input {}", row["id"]);
        assert_eq!(
            u64::from(code),
            expected["response"]["code"].as_u64().unwrap(),
            "row {index}, input {}",
            row["id"]
        );
        assert_eq!(
            body, expected["response"]["body"],
            "row {index}, input {}",
            row["id"]
        );
    }
    assert_eq!(counts.len(), 22);
}
#[test]
fn construction_schema_limits_remain_retryable_and_bound_failed_alternatives() {
    let endpoint = Endpoint::Transaction(Operation::Spend);
    let input = &FIXTURE["inputs"][0];
    let raw = hex::decode(input["raw"].as_str().unwrap()).unwrap();
    for limits in [
        Limits {
            body_bytes: 3,
            ..Default::default()
        },
        Limits {
            work_bytes: 1,
            ..Default::default()
        },
        Limits {
            checks: 1,
            ..Default::default()
        },
        Limits {
            depth: 1,
            ..Default::default()
        },
    ] {
        assert!(matches!(
            request(endpoint, Body::Complete(&raw), true, "", limits),
            Err(Error::Capacity)
        ));
    }
    assert!(request(endpoint, Body::Complete(&raw), true, "", Limits::default()).is_ok());
    assert!(matches!(
        request(
            endpoint,
            Body::More(&raw),
            true,
            "",
            Limits {
                body_bytes: 3,
                ..Default::default()
            }
        ),
        Err(Error::Capacity)
    ));
    let mut value: Value = serde_json::from_slice(&raw).unwrap();
    value["amount"] = json!(["x".repeat(65536)]);
    let bytes = serde_json::to_vec(&value).unwrap();
    assert!(matches!(
        request(
            endpoint,
            Body::Complete(&bytes),
            true,
            "",
            Limits {
                work_bytes: 800_000,
                ..Default::default()
            }
        ),
        Err(Error::Capacity)
    ));
    let output = json!({"tx":"tx_AAAA","extra":"x".repeat(65536)});
    assert!(matches!(
        render(
            endpoint,
            200,
            output,
            true,
            false,
            Limits {
                work_bytes: 1000,
                ..Default::default()
            }
        ),
        Err(Error::Capacity)
    ));
}
#[test]
fn construction_endpoint_metadata_keeps_internal_debug_groups_and_native_paths() {
    for endpoint in Operation::ALL
        .into_iter()
        .map(Endpoint::Transaction)
        .chain([Endpoint::PayingFor])
    {
        for v3 in [false, true] {
            assert!(endpoint.path(v3).starts_with("/debug/"));
            assert!(endpoint.tags(v3).iter().any(|t| t == "internal"));
            assert!(endpoint.tags(v3).iter().any(|t| t == "debug"));
            assert_eq!(Endpoint::from_id(endpoint.id()), Some(endpoint));
        }
        assert_eq!(endpoint.path(false), endpoint.path(true));
    }
    assert!(Endpoint::from_id("PostUnknown").is_none());
}
