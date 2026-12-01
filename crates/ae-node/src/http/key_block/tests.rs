use super::*;
use crate::http::response::Response;
use serde_json::json;
fn fixture() -> Value {
    unpack_fixture(include_str!(
        "../../../tests/fixtures/erlang_http_key_block.json"
    ))
}
fn unpack_fixture(raw: &str) -> Value {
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
            _ => v.clone(),
        }
    }
    let data: Value = serde_json::from_str(raw).unwrap();
    unpack(&data["root"], data["values"].as_array().unwrap())
}
fn record(h: &Decoded) -> Value {
    json!({"height":h.height,"nonce":h.nonce,"time":h.time,"version":h.version,"target":h.target,
        "seal":h.seal.map(|s|json!(s.to_vec())).unwrap_or(json!("no_value")),
        "wire":h.serialize_native().map(hex::encode_upper).unwrap_or("serialization_error".into())})
}
#[test]
fn native_key_block_schema_decoder_and_controlled_dispatcher_outcomes_match() {
    check_dispatch(fixture(), false);
}
#[test]
fn native_key_block_conductor_prevalidation_all_families_matches() {
    check_dispatch(
        unpack_fixture(include_str!(
            "../../../tests/fixtures/erlang_http_key_block_prevalidation.json"
        )),
        true,
    );
}
fn check_dispatch(data: Value, prevalidation: bool) {
    let mut comparisons = 0;
    for row in data["rows"].as_array().unwrap() {
        let input = &data["inputs"][row["id"].as_u64().unwrap() as usize];
        let raw = hex::decode(input["raw"].as_str().unwrap()).unwrap();
        let body = match input["mode"].as_str().unwrap() {
            "no_body" => Body::Complete(&[]),
            "fin" => Body::Complete(&raw),
            "more" => Body::More(&raw),
            _ => panic!(),
        };
        let v3 = row["module"] == "oas_endpoints";
        let parsed = Request::parse(
            body,
            v3,
            row["query"]["query"].as_str().unwrap(),
            Limits::default(),
        );
        let actual = match parsed {
            Err(e) => {
                assert_eq!(row["logic_reads"], 0, "{row}");
                e.response()
            }
            Ok(request) => {
                assert_eq!(row["logic_reads"], 1, "{row}");
                let params = json!({"KeyBlock":request.input()});
                assert_eq!(params, row["logic_params"]["params"], "{row}");
                let (mode, algorithm) = match input["family"].as_str().unwrap() {
                    "cuckoo" => (HeaderMode::ProofOfWork, ConsensusAlgorithm::Cuckoo),
                    "on_demand" => (HeaderMode::ProofOfWork, ConsensusAlgorithm::OnDemand),
                    "hyperchain" => (HeaderMode::Hyperchain, ConsensusAlgorithm::Hyperchain),
                    _ => panic!(),
                };
                let decoded = request.decode(mode, algorithm);
                let native = decoded.as_ref().map(record).unwrap_or(Value::Null);
                assert_eq!(
                    native, row["logic_params"]["decoded"],
                    "row {} / {:?}",
                    row["id"], input
                );
                let reply = match input["failure"].as_str().unwrap() {
                    "overload" => Response::unavailable(true),
                    "unstable" => Response::unavailable(false),
                    // The stability/queue adapters act only on overload and
                    // unstable; the other label falls through unchanged.
                    "none" | "crash" => match decoded {
                        Err(DecodeError::Invalid) => {
                            Response::json(400, json!({"reason":"Invalid block"}))
                        }
                        Ok(decoded) => {
                            let checked = if prevalidation {
                                let mut checkpoints = std::collections::BTreeMap::new();
                                if let Some(checkpoint) = input.get("checkpoint") {
                                    checkpoints.insert(
                                        checkpoint["height"].as_u64().unwrap(),
                                        ae_types::Hash256(
                                            hex::decode(checkpoint["hash"].as_str().unwrap())
                                                .unwrap()
                                                .try_into()
                                                .unwrap(),
                                        ),
                                    );
                                }
                                decoded.validate_before_conductor(&Prevalidation {
                                    protocol: 6,
                                    algorithm,
                                    now_ms: 1_796_150_000_000,
                                    edge_bits: Default::default(),
                                    checkpoints: &checkpoints,
                                })
                            } else {
                                Ok(())
                            };
                            if prevalidation {
                                assert_eq!(
                                    row["logic_params"]["posted"],
                                    checked.as_ref().map(|_| native).unwrap_or(Value::Null),
                                    "pre-conductor row {} / {:?}",
                                    row["id"],
                                    input
                                );
                            }
                            match checked {
                                Err(PrevalidationError::Internal) => Response::internal(),
                                Err(PrevalidationError::Rejected) => {
                                    Response::json(400, json!({"reason":"Block rejected"}))
                                }
                                Ok(()) => match input["reply"].as_str().unwrap() {
                                    "ok" => Response::json(200, json!({})),
                                    "reject" => {
                                        Response::json(400, json!({"reason":"Block rejected"}))
                                    }
                                    "crash" => Response::internal(),
                                    _ => panic!(),
                                },
                            }
                        }
                    },
                    _ => panic!(),
                };
                let rendered = response(
                    reply.status,
                    serde_json::from_slice(&reply.body).unwrap(),
                    v3,
                    Limits::default(),
                );
                match rendered {
                    Ok(body) => Response::json(reply.status, body),
                    Err(e) => e.response(),
                }
            }
        };
        let expected = &row["result"]["response"];
        assert_eq!(json!(actual.status), expected["code"], "{row}");
        let actual_body = serde_json::from_slice::<Value>(&actual.body)
            .unwrap_or(json!(String::from_utf8_lossy(&actual.body)));
        assert_eq!(actual_body, expected["body"], "{row}");
        comparisons += 1;
    }
    assert_eq!(comparisons, if prevalidation { 5596 } else { 5532 });
}

#[test]
fn key_block_preparation_retains_raw_numeric_values_and_requires_explicit_admission() {
    let data = fixture();
    let input = &data["inputs"][0];
    let mut value: Value =
        serde_json::from_slice(&hex::decode(input["raw"].as_str().unwrap()).unwrap()).unwrap();
    value["height"] = serde_json::from_str("18446744073709551616").unwrap();
    value["nonce"] = json!("1338");
    let raw = serde_json::to_vec(&value).unwrap();
    let request = Request::parse(Body::Complete(&raw), true, "", Limits::default()).unwrap();
    let decoded = request
        .decode(HeaderMode::ProofOfWork, ConsensusAlgorithm::OnDemand)
        .unwrap();
    assert_eq!(decoded.height, value["height"]);
    assert_eq!(decoded.nonce, json!("1338"));
    assert_eq!(decoded.serialize_native(), Err(SerializationError));
    value["nonce"] = json!(1338);
    let raw = serde_json::to_vec(&value).unwrap();
    let request = Request::parse(Body::Complete(&raw), true, "", Limits::default()).unwrap();
    let decoded = request
        .decode(HeaderMode::ProofOfWork, ConsensusAlgorithm::OnDemand)
        .unwrap();
    assert_eq!(decoded.height, value["height"]);
    assert_eq!(&decoded.serialize_native().unwrap()[8..16], &[0; 8]);
    let limits = Limits {
        work_bytes: 64,
        ..Default::default()
    };
    assert!(matches!(
        Request::parse(Body::Complete(&raw), true, "", limits),
        Err(SchemaError::Capacity)
    ));
    let limits = Limits {
        checks: 0,
        ..Default::default()
    };
    assert!(matches!(
        Request::parse(Body::Complete(&raw), true, "", limits),
        Err(SchemaError::Capacity)
    ));
}
