use super::*;
use crate::http::response;
use ae_types::{AccountPublicKey, Hash256};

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
        Value::Array(v) => Value::Array(v.iter().map(|v| unpack(v, pool)).collect()),
        v => v.clone(),
    }
}
fn fixture() -> Value {
    let v: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_http_hyperchain.json"
    ))
    .unwrap();
    unpack(&v["root"], v["values"].as_array().unwrap())
}
fn key(n: u8) -> [u8; 32] {
    let mut k = [0; 32];
    k[31] = n;
    k
}
fn data(row: &Value) -> parent::Data {
    let pin = ae_hyperchain::pin::Parent {
        epoch: row["epoch"].as_str().unwrap().parse().unwrap(),
        height: row["height"].as_str().unwrap().parse().unwrap(),
        block_hash: key(9).to_vec(),
    };
    let payload = ae_hyperchain::pin::encode_parent(&pin, 65536).unwrap();
    parent::Data {
        pin,
        payload,
        last_leader: AccountPublicKey(key(5)),
        parent: parent::Metadata {
            chain: match row["parent_type"].as_str().unwrap() {
                "aeternity" => parent_pins::Chain::Aeternity,
                "btc" => parent_pins::Chain::Bitcoin,
                "doge" => parent_pins::Chain::Dogecoin,
                _ => panic!(),
            },
            network: row["network"].as_str().unwrap().as_bytes().into(),
            signer: parent::Signer::None,
        },
        selected_tip: Hash256([0; 32]),
        selected_revision: 0,
    }
}
#[test]
fn original_hyperchain_dispatch_preserves_types_encodings_and_failure_boundaries() {
    let f = fixture();
    let rows = f["dispatcher"].as_array().unwrap();
    assert_eq!(rows.len(), 93);
    for row in rows {
        let r = match row["failure"].as_str().unwrap() {
            "overload" => Response::unavailable(true),
            "unstable" => Response::unavailable(false),
            _ => match row["mode"].as_str().unwrap() {
                "missing" | "error" => failure(parent::Error::LeaderUnavailable),
                "crash" | "staking" | "election" | "rewards" => {
                    failure(parent::Error::State("unavailable"))
                }
                "ok" => Response::json(
                    200,
                    if row["operation"] == "GetPinningTx" {
                        pin(&data(row)).unwrap()
                    } else {
                        contracts(Contracts {
                            owner: AccountPublicKey(key(1)),
                            staking: key(2),
                            election: key(3),
                            rewards: key(4),
                        })
                    },
                ),
                _ => panic!(),
            },
        };
        assert_eq!(r.status, row["code"].as_u64().unwrap() as u16);
        assert_eq!(
            serde_json::from_slice::<Value>(&r.body).unwrap(),
            row["body"]
        );
        assert_eq!(
            r.headers.get("retry-after").map(String::as_str),
            row["headers"]["retry-after"].as_str()
        );
    }
    let mut data = data(&rows[0]);
    data.pin.epoch = num_bigint::BigInt::from(1) << 32768;
    assert_eq!(pin(&data).unwrap_err().status, 503);
    assert_eq!(
        failure(parent::Error::State("selected state changed")).status,
        503
    );
    assert_eq!(failure(parent::Error::Closed).status, 503);
    assert_eq!(
        failure(parent::Error::State("missing previous epoch key")).status,
        500
    );
}
#[test]
fn native_hyperchain_wrappers_ignore_queries_and_preserve_optional_fields() {
    let f = fixture();
    let rows = f["wrappers"].as_array().unwrap();
    assert_eq!(rows.len(), 1224);
    for row in rows {
        let input = &f["inputs"][row["id"].as_u64().unwrap() as usize];
        let op = if input["operation"] == "GetPinningTx" {
            Operation::Pin
        } else {
            Operation::Contracts
        };
        let r = if input["code"] == 200 {
            finish(op, input["body"].clone())
        } else {
            Response::json(
                input["code"].as_u64().unwrap() as u16,
                input["body"].clone(),
            )
        };
        let expected = &row["result"]["response"];
        assert_eq!(
            r.status,
            expected["code"].as_u64().unwrap() as u16,
            "row {} query {}",
            row["id"],
            row["query"]
        );
        if row["result"]["kind"] == "stream_error" {
            assert!(r.body.is_empty());
        } else {
            assert_eq!(
                serde_json::from_slice::<Value>(&r.body).unwrap(),
                expected["body"],
                "row {} query {}",
                row["id"],
                row["query"]
            );
        }
    }
}
#[test]
fn hyperchain_routes_require_v3_external_and_an_enabled_group() {
    for target in [
        super::super::Target::External,
        super::super::Target::Internal,
        super::super::Target::Rosetta,
        super::super::Target::RosettaOffline,
    ] {
        for group in ["hyperchain", "external", "node_info"] {
            for v in ["v2", "v3"] {
                let config = Config {
                    target,
                    groups: [group.into()].into(),
                    ..Default::default()
                };
                for suffix in ["pin-tx", "contracts"] {
                    let found =
                        response::route(&format!("/{v}/hyperchain/{suffix}"), &config).is_some();
                    assert_eq!(
                        found,
                        target == super::super::Target::External
                            && v == "v3"
                            && group != "node_info"
                    );
                }
            }
        }
    }
}
