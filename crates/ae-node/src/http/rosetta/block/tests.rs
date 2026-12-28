use super::*;
use ae_mempool::pool::Signed;
use ae_tx::CanonicalTransaction;
use std::sync::Arc;
struct Fixture<'a> {
    row: &'a Value,
    keys: Vec<Header>,
    micros: Vec<(Header, Vec<Arc<Signed>>)>,
    calls: Vec<Value>,
}
impl Fixture<'_> {
    fn settings(&self) -> &Value {
        &self.row["settings"]
    }
    fn key(&self, n: usize) -> Option<Block> {
        (!self.settings()["missing"]
            .as_array()
            .unwrap()
            .contains(&json!(n)))
        .then(|| self.keys.get(n))
        .flatten()
        .map(|h| Block {
            header: h.clone(),
            transactions: None,
        })
    }
    fn micro(&self, n: usize) -> Block {
        let (h, txs) = &self.micros[n];
        Block {
            header: h.clone(),
            transactions: Some(txs.clone()),
        }
    }
}
impl Source for Fixture<'_> {
    fn top(&mut self) -> Result<Option<Block>> {
        self.calls.push(json!("top"));
        Ok(self.settings()["top"].as_u64().map(|n| Block {
            header: self.keys[n as usize].clone(),
            transactions: None,
        }))
    }
    fn height(&mut self, height: &BigInt) -> Result<Option<Block>> {
        self.calls
            .push(json!({"height":height.to_string().parse::<serde_json::Number>().unwrap()}));
        Ok(self
            .keys
            .iter()
            .position(|h| BigInt::from(h.common().height) == *height)
            .and_then(|n| self.key(n)))
    }
    fn block(&mut self, h: Hash256) -> Result<Option<Block>> {
        self.calls.push(json!({"block":hex::encode_upper(h.0)}));
        Ok(self
            .keys
            .iter()
            .position(|k| hash(k).unwrap() == h)
            .and_then(|n| self.key(n))
            .or_else(|| {
                self.micros
                    .iter()
                    .position(|(m, _)| hash(m).unwrap() == h)
                    .map(|n| self.micro(n))
            }))
    }
    fn generation(&mut self, h: Hash256) -> Result<Vec<Block>> {
        self.calls
            .push(json!({"generation":hex::encode_upper(h.0)}));
        if self.settings()["generation"] == false {
            return Err(Error::Native);
        }
        Ok(self.settings()["micros"]
            .as_array()
            .unwrap()
            .iter()
            .map(|i| self.micro(i.as_u64().unwrap() as usize))
            .collect())
    }
}
fn header(v: &Value) -> Header {
    Header::decode(
        &hex::decode(v.as_str().unwrap()).unwrap(),
        ae_codec::headers::HeaderMode::ProofOfWork,
    )
    .unwrap()
}
#[test]
fn block_assembly_reuses_rendered_transaction_storage() {
    let fixture = crate::http::json_fixture("erlang_rosetta_block.json");
    let context = Context {
        header: header(&fixture["headers"][1]["bytes"]),
        parent: header(&fixture["headers"][0]["bytes"]),
    };
    let rows = fixture["rows"].as_array().unwrap();
    let transactions = rows
        .iter()
        .find_map(|row| {
            row["response"]["body"]["block"]["transactions"]
                .as_array()
                .filter(|txs| !txs.is_empty())
        })
        .unwrap()
        .clone();
    let storage = transactions.as_ptr();
    let body = assemble(&context, transactions).unwrap();
    assert_eq!(
        body["block"]["transactions"].as_array().unwrap().as_ptr(),
        storage
    );
}

#[test]
fn original_block_selection_order_aliases_and_synthetic_prefix() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/erlang_rosetta_block.json"
    ))
    .unwrap();
    assert_eq!(fixture["rows"].as_array().unwrap().len(), 59);
    let mut compared = 0;
    for row in fixture["rows"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|r| r["failure"] == "none")
    {
        let mut source = Fixture {
            row,
            keys: fixture["headers"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| header(&v["bytes"]))
                .collect(),
            micros: fixture["micros"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| {
                    (
                        header(&v["bytes"]),
                        v["txs"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .map(|s| {
                                Arc::new(
                                    Signed::decode(&hex::decode(s.as_str().unwrap()).unwrap())
                                        .unwrap(),
                                )
                            })
                            .collect(),
                    )
                })
                .collect(),
            calls: vec![],
        };
        let result = select(&row["input"], b"ae_mainnet", &mut source);
        assert_eq!(
            source.calls,
            row["calls"].as_array().unwrap()[..source.calls.len()],
            "selector calls {row}"
        );
        let response = match result {
            Err(e) => e.response(),
            Ok((plans, context)) => {
                let mut replays:Vec<_>=plans.iter().map(|p| {
                    let pipeline::replay::Point::InMicro(h)=p.point else {panic!()};
                    json!({"top":hex::encode_upper(h.0),"transactions":p.transactions.iter().map(|tx|hex::encode_upper(tx.transaction().encode())).collect::<Vec<_>>(),"profile":"replay","events":true})
                }).collect();
                replays.sort_by(|a, b| a["top"].as_str().cmp(&b["top"].as_str()));
                replays.dedup();
                assert_eq!(json!(replays), row["replays"], "{row}");
                let reason = match row["settings"]["replay"].as_str().unwrap() {
                    "error" | "list_error" => Some("fixture failure"),
                    "timeout" => Some("timeout"),
                    _ => None,
                };
                if let Some(reason) = reason {
                    let response =
                        Response::json(403, json!({"reason":format!("Bad request: {reason}")}));
                    normalize(response, context.direct())
                } else if row["settings"]["replay"] != "ok"
                    || (!context.direct()
                        && context.header.common().height < 2
                        && row["settings"]["state"] == false)
                {
                    Response::internal()
                } else {
                    // Controlled original callback emits one fee event per tx;
                    // process integration tests execute actual transactions.
                    let mut transactions = Vec::new();
                    if !context.direct() {
                        use crate::dry_run_worker::replay::{BlockEvent, synthetic};
                        let mut events = vec![];
                        let account = |n| {
                            let mut a = [0; 32];
                            a[31] = n;
                            ae_types::AccountPublicKey(a)
                        };
                        if row["settings"]["expiry"] == true {
                            events.push(BlockEvent::Balance(ae_execution::Event::OracleRefund {
                                account: account(7),
                                amount: 17.into(),
                            }));
                        }
                        if row["settings"]["fork"] == true && context.header.common().height == 1 {
                            events.extend([
                                BlockEvent::Fork {
                                    account: account(8),
                                    amount: 23.into(),
                                },
                                BlockEvent::Fork {
                                    account: account(9),
                                    amount: 31.into(),
                                },
                            ]);
                        }
                        if !events.is_empty() {
                            transactions.push(synthetic(&events, Default::default()).unwrap());
                        }
                    }
                    transactions.extend(plans.iter().flat_map(|p|p.transactions.iter()).map(|tx| {
                        let view=tx.transaction().view();let amount=-BigInt::from_bytes_be(num_bigint::Sign::Plus,view.fee().as_bytes());
                        json!({"transaction_identifier":{"hash":api::encode(ApiType::TxHash,tx.hash().as_ref())},"operations":[{"operation_identifier":{"index":0},"type":"Chain.fee","status":"SUCCESS","account":{"address":api::encode(ApiType::AccountPubkey,view.origin().unwrap().as_ref())},"amount":{"value":amount.to_string(),"currency":{"symbol":"AE","decimals":18}}}]})
                    }));
                    Response::json(200, assemble(&context, transactions).unwrap())
                }
            }
        };
        assert_eq!(
            response.status,
            row["response"]["code"].as_u64().unwrap() as u16,
            "{row}"
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&response.body).unwrap(),
            row["response"]["body"],
            "{row}"
        );
        compared += 1;
    }
    assert_eq!(compared, 57);
}
#[test]
fn native_generation_failure_mapping_preserves_operational_timeouts() {
    use ae_sync::dry_run::Error;
    let generation = admission_error(Error::NativeTimeout, false);
    assert_eq!(generation.status, 500);
    assert!(!generation.body.is_empty());
    let direct = admission_error(Error::NativeTimeout, true);
    assert_eq!(direct.status, 500);
    assert!(direct.body.is_empty());
    for error in [
        Error::Busy,
        Error::Timeout,
        Error::Stopped,
        Error::Cancelled,
    ] {
        for direct in [false, true] {
            assert_eq!(admission_error(error, direct).status, 503);
        }
    }
}
