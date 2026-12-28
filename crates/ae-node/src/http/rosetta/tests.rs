use super::super::{Config, Target, response};
use super::*;

fn op(id: &Value) -> Operation {
    Operation::ALL
        .into_iter()
        .find(|op| op.id() == id.as_str().unwrap())
        .unwrap()
}
#[test]
fn construction_parse_preserves_spend_recipients_signers_and_exact_amounts() {
    use ae_codec::api::{self, ApiType};
    use ae_tx::CanonicalTransaction;

    let fixture = crate::http::json_fixture("erlang_transaction_client.json");
    let network = json!({"blockchain":"aeternity","network":"ae_mainnet"});
    let mut compared = 0;
    for row in fixture["rows"].as_array().unwrap() {
        let spend = &row["inner"]["tx"];
        if spend["type"] != "SpendTx" {
            continue;
        }
        // Original spend vectors include account, name, oracle and contract IDs.
        let encoded = &row["metadata"]["encoded_tx"];
        let envelope = construction::signed(encoded, 5_000_000).unwrap();
        let unsigned = api::encode(ApiType::Transaction, &envelope.transaction().encode());
        let amount = spend["amount"]
            .as_number()
            .unwrap()
            .as_str()
            .parse::<num_bigint::BigInt>()
            .unwrap();
        let mut input = json!({"network_identifier":network,"transaction":unsigned,"signed":false});
        for signed in [false, true] {
            if signed {
                input["transaction"] = encoded.clone();
                input["signed"] = json!(true);
            }
            let (code, body) =
                execute(Operation::Parse, &input, b"ae_mainnet", b"", b"", 5_000_000).unwrap();
            assert_eq!(code, 200);
            assert_eq!(
                body["account_identifier_signers"],
                if signed {
                    json!([{"address":spend["sender_id"]}])
                } else {
                    json!([])
                }
            );
            let ops = &body["operations"];
            assert_eq!(ops.as_array().unwrap().len(), 2);
            for (i, id, delta) in [
                (0, "sender_id", -&amount),
                (1, "recipient_id", amount.clone()),
            ] {
                assert_eq!(
                    ops[i],
                    json!({
                        "operation_identifier":{"index":i},"type":"Spend.amount",
                        "account":{"address":spend[id]},
                        "amount":{"value":delta.to_string(),"currency":{"symbol":"AE","decimals":18}}
                    }),
                    "{}",
                    row["id"]
                );
            }
            compared += 1;
        }
    }
    assert_eq!(compared, 278);
}

#[test]
fn original_dispatcher_construction_and_network_contracts() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_rosetta_core.json"
    ))
    .unwrap();
    assert_eq!(fixture["rows"].as_array().unwrap().len(), 317);
    for row in fixture["rows"].as_array().unwrap() {
        let operation = op(&row["operation"]);
        if row["failure"] != "none" {
            continue;
        }
        let (code, body) = execute(
            operation,
            &row["input"],
            row["network"].as_str().unwrap().as_bytes(),
            b"reference-version",
            b"reference-revision",
            5_000_000,
        )
        .unwrap();
        assert_eq!(
            json!({"code":code,"body":body,"headers":{}}),
            row["response"],
            "{row}"
        );
        assert_eq!(operation.update(), row["queue"] == "http_update");
    }
}
#[test]
fn original_http_schema_validation_and_response_failures() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_rosetta_http.json"
    ))
    .unwrap();
    assert_eq!(fixture["rows"].as_array().unwrap().len(), 1815);
    check_http_fixture(&fixture);
}
#[test]
fn original_pool_http_schema_validation_and_responses() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_rosetta_pool_http.json"
    ))
    .unwrap();
    assert_eq!(fixture["rows"].as_array().unwrap().len(), 210);
    check_http_fixture(&fixture);
}
#[test]
fn original_chain_http_schema_validation_and_responses() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_rosetta_chain_http.json"
    ))
    .unwrap();
    assert_eq!(fixture["rows"].as_array().unwrap().len(), 1626);
    check_http_fixture(&fixture);
}
#[test]
fn original_transaction_http_schema_validation_and_responses() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_rosetta_transactions_http.json"
    ))
    .unwrap();
    assert_eq!(fixture["rows"].as_array().unwrap().len(), 381);
    check_http_fixture(&fixture);
}
#[test]
fn original_block_http_schema_validation_and_responses() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_rosetta_block_http.json"
    ))
    .unwrap();
    assert_eq!(fixture["rows"].as_array().unwrap().len(), 183);
    check_http_fixture(&fixture);
}
fn check_http_fixture(fixture: &Value) {
    for row in fixture["rows"].as_array().unwrap() {
        let input = &fixture["inputs"][row["id"].as_u64().unwrap() as usize];
        let operation = op(&input["operation"]);
        let raw = hex::decode(input["raw"].as_str().unwrap()).unwrap();
        let body = if input["mode"] == "more" {
            schema::Body::More(&raw)
        } else {
            schema::Body::Complete(&raw)
        };
        let (mut response, read) = match request(operation, body, Default::default()) {
            Ok(value) => {
                assert_eq!(
                    row["logic_params"][catalog().request_name(operation.id())],
                    value,
                    "{row}"
                );
                (
                    finish(
                        operation,
                        input["code"].as_u64().unwrap() as u16,
                        input["body"].clone(),
                        Default::default(),
                    ),
                    1,
                )
            }
            Err(error) => (error.response(), 0),
        };
        assert_eq!(row["logic_reads"], read, "{row}");
        response.stamp(
            &Config::default(),
            &[("origin".into(), "https://client.example".into())].into(),
            Some(99),
        );
        let expected = &row["result"]["response"];
        assert_eq!(
            u64::from(response.status),
            expected["code"].as_u64().unwrap(),
            "{row}"
        );
        if row["result"]["kind"] == "stream_error" {
            assert!(response.body.is_empty());
            assert!(!response.headers.contains_key("x-ae-height"));
        } else {
            assert_eq!(
                serde_json::from_slice::<Value>(&response.body).unwrap(),
                expected["body"],
                "{row}"
            );
            for (key, value) in expected["headers"].as_object().unwrap() {
                if !matches!(key.as_str(), "date" | "server" | "content-length") {
                    assert_eq!(
                        response.headers.get(key).map(String::as_str),
                        value.as_str(),
                        "{row}"
                    );
                }
            }
        }
    }
}
#[test]
fn both_rosetta_listeners_share_case_sensitive_group_routing() {
    for operation in Operation::ALL {
        for target in [Target::Rosetta, Target::RosettaOffline] {
            for tag in operation.tags() {
                let config = Config {
                    target,
                    groups: [tag.clone()].into(),
                    ..Default::default()
                };
                assert_eq!(
                    response::route(operation.path(), &config),
                    Some((false, response::Operation::Rosetta(operation)))
                );
                assert_eq!(
                    response::route(&format!("/v3{}", operation.path()), &config),
                    None
                );
            }
            for group in ["rosetta", "external", "internal", "debug", "construction"] {
                let config = Config {
                    target,
                    groups: [group.into()].into(),
                    ..Default::default()
                };
                assert_eq!(response::route(operation.path(), &config), None);
            }
        }
        for target in [Target::External, Target::Internal, Target::Channel] {
            let config = Config {
                target,
                groups: operation.tags().iter().cloned().collect(),
                ..Default::default()
            };
            assert_eq!(response::route(operation.path(), &config), None);
        }
    }
}

#[test]
fn hex_input_matches_all_native_byte_pairs_and_work_is_bounded() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_rosetta_core.json"
    ))
    .unwrap();
    let pairs: std::collections::BTreeMap<u64, u8> = fixture["hex_pairs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| (v[0].as_u64().unwrap(), v[1].as_u64().unwrap() as u8))
        .collect();
    for n in 0..=65535u64 {
        let s = String::from_iter([char::from((n >> 8) as u8), char::from(n as u8)]);
        assert_eq!(
            construction::hex(&s, 32).ok(),
            pairs.get(&n).map(|n| vec![*n]),
            "{n}"
        );
    }
    assert!(matches!(
        construction::hex(&"00".repeat(33), 32),
        Err(construction::Error::Capacity)
    ));
    let mut input = fixture["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["operation"] == "constructionPayloads" && r["label"] == "valid")
        .unwrap()["input"]
        .clone();
    input["metadata"]["fee"] = json!("1".repeat(4097));
    assert_eq!(
        execute(Operation::Payloads, &input, b"test", b"", b"", 5_000_000)
            .unwrap_err()
            .status,
        503
    );
    assert!(matches!(
        request(
            Operation::Payloads,
            schema::Body::Complete(&serde_json::to_vec(&input).unwrap()),
            schema::Limits {
                checks: 1,
                ..Default::default()
            }
        ),
        Err(schema::Error::Capacity)
    ));
}
