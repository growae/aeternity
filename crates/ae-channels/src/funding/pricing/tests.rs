use super::*;
use crate::{adjustment, mutual, unilateral};
use ae_execution::channels::state::{Signed, State};
use ae_tx::CanonicalTransaction;
use serde_json::{Value, json};
mod context;

fn key(n: u8) -> AccountPublicKey {
    let mut key = [0; 32];
    key[31] = n;
    AccountPublicKey(key)
}
fn solo(operation: &str) -> unilateral::Kind {
    match operation {
        "close_solo" => unilateral::Kind::CloseSolo,
        "snapshot_solo" => unilateral::Kind::SnapshotSolo,
        "slash" => unilateral::Kind::Slash,
        "settle" => unilateral::Kind::Settle,
        _ => unreachable!(),
    }
}
#[test]
fn original_onchain_constructor_dependency_and_price_traces_match() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_channel_onchain_inputs.json"
    ))
    .unwrap();
    let state = State::deserialize(
        &hex::decode(fixture["state"].as_str().unwrap()).unwrap(),
        Default::default(),
        Default::default(),
    )
    .unwrap();
    let cases = fixture["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 3024);
    let context = Context {
        current_height: 50.into(),
        current_protocol: Protocol::Salus,
        pinned_height: 50.into(),
        pinned_protocol: Protocol::Salus,
        block_hash: key(4).0,
        minimum_miner_gas_price: 2_000_000.into(),
    };
    let mut compared = 0;
    for row in cases.iter().filter(|r| r["block"] == "valid") {
        compared += 1;
        let operation = row["operation"].as_str().unwrap();
        let get = |field| {
            row["options"]
                .get(field)
                .map(|n| n.as_i64().unwrap().into())
        };
        let options = unilateral::RawOptions {
            pricing: RawOptions {
                nonce: get("nonce"),
                fee: get("fee"),
                gas_price: get("gas_price"),
            },
            ttl: None,
            default_ttl: Default::default(),
        };
        let mut events = vec![];
        let mut reads = 0;
        let mut nonce = |_| {
            reads += 1;
            events.push("account");
            match row["account"].as_str().unwrap() {
                "missing" => Err(Error::AccountUnavailable),
                "second_missing" if reads == 2 => Err(Error::AccountUnavailable),
                "ga" => Ok(NextNonce::Generalized),
                kind => {
                    events.push("nonce");
                    if kind == "nonce_error" || (kind == "second_nonce_error" && reads == 2) {
                        Err(Error::NonceUnavailable)
                    } else {
                        Ok(NextNonce::Basic(8.into()))
                    }
                }
            }
        };
        let started = match operation {
            "deposit" | "withdraw" => {
                let candidate = Signed::decode(
                    &hex::decode(fixture["candidates"][operation].as_str().unwrap()).unwrap(),
                )
                .unwrap();
                adjustment::start_raw(
                    adjustment::Input {
                        kind: if operation == "deposit" {
                            adjustment::Kind::Deposit
                        } else {
                            adjustment::Kind::Withdraw
                        },
                        channel: key(9).0,
                        account: key(1),
                        amount: &7.into(),
                        candidate: &candidate,
                    },
                    &options,
                    &context,
                    nonce,
                    Default::default(),
                )
                .map_err(|e| match e {
                    adjustment::Error::Funding(e) => e,
                    e => panic!("{e:?}"),
                })
            }
            "mutual" => mutual::start_raw(
                mutual::Input {
                    channel: key(9).0,
                    account: key(1),
                    participants: [key(1), key(2)],
                    state: &state,
                },
                &options,
                &context,
                nonce,
                Default::default(),
            )
            .map_err(|e| match e {
                mutual::Error::Funding(e) => e,
                e => panic!("{e:?}"),
            }),
            _ => unilateral::start_raw(
                solo(operation),
                unilateral::Input {
                    channel: key(9).0,
                    account: key(1),
                    participants: [key(1), key(2)],
                    state: &state,
                    onchain_round: Some(&1.into()),
                },
                &options,
                &context,
                &mut nonce,
                Default::default(),
            )
            .map_err(|e| match e {
                unilateral::Error::Funding(e) => e,
                e => panic!("{e:?}"),
            }),
        };
        let mut pool_failed = false;
        let result = (|| {
            let mut progress = started?;
            let transaction = loop {
                progress = match progress {
                    Progress::Complete(tx) => break *tx,
                    Progress::Price(pricing) => {
                        events.push("price");
                        if row["pool"] == "price_error" {
                            pool_failed = true;
                            return Err(Error::NonceUnavailable);
                        }
                        pricing.resume(&context.minimum_miner_gas_price)?
                    }
                };
            };
            match operation {
                "deposit" | "withdraw" => {
                    adjustment::finish(transaction, &context, Default::default()).map_err(|e| {
                        match e {
                            adjustment::Error::Funding(e) => e,
                            e => panic!("{e:?}"),
                        }
                    })
                }
                "mutual" => {
                    mutual::finish(transaction, &context, Default::default()).map_err(|e| match e {
                        mutual::Error::Funding(e) => e,
                        e => panic!("{e:?}"),
                    })
                }
                _ => unilateral::finish(transaction, &context, Default::default()).map_err(|e| {
                    match e {
                        unilateral::Error::Funding(e) => e,
                        e => panic!("{e:?}"),
                    }
                }),
            }
        })();
        let expected: Vec<_> = row["events"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| e.as_str().unwrap())
            .filter(|e| !matches!(*e, "pin" | "load" | "channel"))
            .collect();
        assert_eq!(events, expected, "{row}");
        let reason = match result {
            Ok(prepared) => {
                assert_eq!(row["result"]["ok"], true, "{row}");
                assert_eq!(
                    hex::encode(prepared.signed.transaction().encode()),
                    row["result"]["transaction"],
                    "{row}"
                );
                assert_eq!(hex::encode(prepared.block_hash), row["result"]["hash"]);
                continue;
            }
            Err(_) if pool_failed => json!("pool_price_unavailable"),
            Err(Error::AccountUnavailable) => json!(["badmatch", "none"]),
            Err(Error::NonceUnavailable) => json!(["badmatch", ["error", "not_found"]]),
            Err(Error::TooLowFee) => json!("too_low_fee"),
            Err(Error::IllegalInteger { field, value }) => {
                let value: Value = serde_json::from_str(&value.to_string()).unwrap();
                let field = json!(["illegal_field", field, "int", value, "int", value]);
                if operation == "deposit" {
                    json!(["badmatch", ["error", field]])
                } else {
                    field
                }
            }
            Err(e) => panic!("{row}: {e:?}"),
        };
        assert_eq!(row["result"]["ok"], false);
        assert_eq!(reason, row["result"]["reason"], "{row}");
    }
    assert_eq!(compared, 1008);
}
