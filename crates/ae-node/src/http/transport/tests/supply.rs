use super::*;
use ae_chain::supply;
use serde_json::Value;

fn corpus() -> Value {
    fn unpack(v: &Value, pool: &Value) -> Value {
        match v {
            Value::Object(m) if m.len() == 1 && m.get("$ref").and_then(Value::as_u64).is_some() => {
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
    let v: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/erlang_http_token_supply.json"
    ))
    .unwrap();
    unpack(&v["root"], &v["values"])
}

#[test]
fn token_supply_request_dispatch_and_response_match_4940_original_rows() {
    let f = corpus();
    let rows = f["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 4940);
    let config = Config {
        target: crate::http::Target::Internal,
        groups: ["internal".into()].into(),
        ..Default::default()
    };
    for (index, row) in rows.iter().enumerate() {
        let input = &f["inputs"][row["id"].as_u64().unwrap() as usize];
        let v3 = row["module"] == "oas_endpoints";
        let raw = input["bindings"]["height"].as_str().unwrap().as_bytes();
        let request = Request {
            method: "GET".into(),
            path: "unused-controlled-binding".into(),
            query: row["query"]["query"].as_str().unwrap().into(),
            headers: Default::default(),
        };
        let plan = plan_routed(
            &request,
            v3,
            Operation::TokenSupply {
                height: raw.to_vec(),
                v3,
            },
        );
        assert_eq!(row["logic_reads"], u64::from(plan.is_ok()), "row {index}");
        let result = if plan.is_ok() {
            let ready = input["failure"] != "unstable";
            let updates = Arc::new(tokio::sync::Semaphore::new(usize::from(
                input["failure"] != "overload",
            )));
            let admitted = crate::http::internal::admit(ready, updates);
            match admitted {
                Err(response) => Err(response),
                Ok(_permit) => {
                    let parsed = crate::http::blocks::height(raw, v3).unwrap();
                    assert_eq!(
                        row["logic_params"]["chain_height"],
                        json!(parsed),
                        "row {index}"
                    );
                    assert_eq!(row["logic_params"]["dispatcher"]["queue"], "http_update");
                    match input["reply"].as_str().unwrap() {
                        "ok" => Ok(input["body"].clone()),
                        "chain_too_short" => Err(crate::http::supply::error(
                            supply::Error::HeightNotAvailable,
                        )),
                        "garbage_collected" => {
                            Err(crate::http::supply::error(supply::Error::GarbageCollected))
                        }
                        _ => Err(Response::internal()),
                    }
                }
            }
        } else {
            Err(Response::internal())
        };
        let mut actual = crate::http::transport::dispatch(plan, result);
        actual.stamp(
            &config,
            &[("origin".into(), "https://client.example".into())].into(),
            Some(99),
        );
        let expected = &row["result"]["response"];
        assert_eq!(
            u64::from(actual.status),
            expected["code"],
            "row {index}: {input} {}",
            row["query"]
        );
        if row["result"]["kind"] == "stream_error" {
            assert!(actual.body.is_empty(), "row {index}");
        } else {
            assert_eq!(
                serde_json::from_slice::<Value>(&actual.body).unwrap(),
                expected["body"],
                "row {index}"
            );
        }
        for name in ["x-ae-height", "retry-after", "access-control-allow-origin"] {
            assert_eq!(
                actual.headers.get(name).map(String::as_str),
                expected["headers"][name].as_str(),
                "row {index}: {name}"
            );
        }
    }
}

#[test]
fn token_supply_routes_require_internal_debug_tags_and_authorize_before_parsing() {
    use crate::http::Target;
    for version in ["v2", "v3"] {
        for target in [
            Target::External,
            Target::Internal,
            Target::Rosetta,
            Target::RosettaOffline,
        ] {
            for tag in ["internal", "debug", "chain", "external", "node_info"] {
                let config = Config {
                    target,
                    groups: [tag.into()].into(),
                    ..Default::default()
                };
                let mut request = Request {
                    method: "GET".into(),
                    path: format!("/{version}/debug/token-supply/height/1"),
                    query: "".into(),
                    headers: Default::default(),
                };
                let result = plan_checked(&request, &config, || Ok(()));
                if target == Target::Internal && ["internal", "debug"].contains(&tag) {
                    assert!(matches!(result, Ok((Operation::TokenSupply { .. }, false))));
                    request.path = request.path.replace("/height/1", "/height/invalid");
                    request.query = "ignored=%zz".into();
                    assert_eq!(
                        plan_checked(&request, &config, || Err(Response::empty(403)))
                            .unwrap_err()
                            .status,
                        403
                    );
                    request.method = "POST".into();
                    let response =
                        plan_checked(&request, &config, || panic!("method precedes debug gate"))
                            .unwrap_err();
                    assert_eq!(response.status, 405);
                    assert_eq!(response.headers["allow"], "GET");
                    request.method = "OPTIONS".into();
                    assert_eq!(
                        plan_checked(&request, &config, || panic!(
                            "preflight bypasses debug gate"
                        ))
                        .unwrap_err()
                        .status,
                        200
                    );
                } else {
                    assert_eq!(result.unwrap_err().status, 404);
                }
            }
        }
    }
}

#[test]
fn token_supply_bounds_decimal_coercion_and_error_echo_after_authorization() {
    for v3 in [false, true] {
        let request = Request {
            method: "GET".into(),
            path: "unused-controlled-binding".into(),
            query: String::new(),
            headers: Default::default(),
        };
        let operation = Operation::TokenSupply {
            height: vec![b'9'; 8192],
            v3,
        };
        assert_eq!(
            plan_routed_checked(&request, v3, operation.clone(), || Err(Response::empty(
                403
            )))
            .unwrap_err()
            .status,
            403
        );
        let response = plan_routed(&request, v3, operation).unwrap_err();
        assert_eq!(response.status, 503);
        assert_eq!(
            serde_json::from_slice::<Value>(&response.body).unwrap(),
            json!({"reason":"Temporary overload"})
        );
        assert_eq!(response.headers["retry-after"], "3");
    }
}
