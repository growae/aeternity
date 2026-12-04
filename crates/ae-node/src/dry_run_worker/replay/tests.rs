use super::*;
use ae_execution::{Context, transactions::batch};
use ae_state::{
    Trees,
    calls::{Call, ReturnType},
};
use ae_trie::{MemoryStore, Overlay};
use ae_tx::TransactionKind;
use ae_types::{Id, IdTag};

fn key(n: u64) -> AccountPublicKey {
    let mut key = [0; 32];
    key[24..].copy_from_slice(&n.to_be_bytes());
    AccountPublicKey(key)
}
fn info(s: &str) -> &'static str {
    [
        "Chain.fee",
        "Chain.lock",
        "Spend.amount",
        "Oracle.queryfee",
        "Oracle.refund",
        "Name.lock",
        "Name.refund",
        "Contract.amount",
        "Contract.gas",
        "GA.amount",
        "PayingForTx.fee",
        "arbitrary.info",
    ]
    .into_iter()
    .find(|i| *i == s)
    .unwrap()
}
fn amount(v: &Value) -> (Unsigned, bool) {
    let n: BigInt = v.as_str().unwrap().parse().unwrap();
    let (sign, bytes) = n.to_bytes_be();
    (
        Unsigned::from_field_bytes(&bytes).unwrap(),
        sign == Sign::Minus,
    )
}
fn primitive(v: &Value) -> Event {
    let (amount, debit) = amount(&v["amount"]);
    if v["kind"] == "spend" {
        Event::Spend {
            from: key(v["from"].as_u64().unwrap()),
            to: key(v["to"].as_u64().unwrap()),
            amount,
        }
    } else {
        Event::ContractDelta {
            account: key(v["account"].as_u64().unwrap()),
            amount,
            debit,
            info: info(v["info"].as_str().unwrap()),
        }
    }
}
fn event(v: &Value) -> batch::Event {
    batch::Event {
        transaction_hash: Hash256::ZERO,
        transaction_type: TransactionKind::Spend,
        value: match v["kind"].as_str().unwrap() {
            "channel" => transactions::Event::Channel {
                channel: [4; 32],
                transaction_hash: Hash256::ZERO,
                transaction_type: TransactionKind::Spend,
            },
            "internal" => transactions::Event::Contract(contracts::Event::Internal(
                TransferEvent::DeploymentCall { info: "ignored" },
            )),
            _ => transactions::Event::Primitive(primitive(v)),
        },
    }
}
fn output(events: Vec<batch::Event>, result: &str) -> dry_run::Output<MemoryStore, MemoryStore> {
    let call = match result {
        "ok" | "error" | "revert" => {
            let mut call = Call::new(
                Id::new(IdTag::Account, key(1).0),
                1.into(),
                key(2).0,
                None,
                7.into(),
                1.into(),
            );
            call.return_type = match result {
                "error" => ReturnType::Error,
                "revert" => ReturnType::Revert,
                _ => ReturnType::Ok,
            };
            Some(call)
        }
        _ => None,
    };
    dry_run::Output {
        results: vec![dry_run::ResultItem {
            transaction_type: TransactionKind::Spend,
            result: if result == "rejected" {
                Err(batch::Failure::GasLimitExceeded)
            } else {
                Ok(dry_run::Success { call, events })
            },
        }],
        events: vec![],
        trees: Trees::from_roots_lazy(
            &Default::default(),
            None,
            None,
            Overlay::new(MemoryStore::default(), Default::default()),
        ),
        context: Context::transaction(0, ae_protocol::Protocol::Roma),
    }
}
#[test]
fn original_event_formatter_preserves_signed_amounts_order_failures_and_synthetic_hashes() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_rosetta_replay.json"
    ))
    .unwrap();
    assert_eq!(fixture["rows"].as_array().unwrap().len(), 160);
    let mut compared = 0;
    for row in fixture["rows"].as_array().unwrap() {
        let events = row["events"].as_array().unwrap();
        // Rust's typed events/results cannot represent these malformed Erlang
        // terms. Keep them in the native fixture, without claiming a comparison.
        if row["result"] == "bad-result" || events.iter().any(|e| e["kind"] == "unexpected") {
            assert_eq!(row["output"]["kind"], "exception");
            continue;
        }
        let result = if row["result"] == "block" {
            let events: Vec<_> = events
                .iter()
                .map(|v| {
                    let account = key(v["account"].as_u64().unwrap());
                    let (amount, _) = amount(&v["amount"]);
                    if v["kind"] == "reward" {
                        BlockEvent::Reward { account, amount }
                    } else {
                        BlockEvent::Fork { account, amount }
                    }
                })
                .collect();
            synthetic(&events, Default::default()).map(|v| json!([v]))
        } else {
            let output = output(
                events.iter().map(event).collect(),
                row["result"].as_str().unwrap(),
            );
            transactions(
                &output,
                &[Hash256(key(row["hash"].as_u64().unwrap()).0)],
                Default::default(),
            )
        };
        if row["output"]["kind"] == "ok" {
            assert_eq!(result.unwrap(), row["output"]["value"], "{row}");
        } else {
            assert!(matches!(result, Err(Error::NativeShape)), "{row}");
        }
        compared += 1;
    }
    assert_eq!(compared, 151);
}
#[test]
fn every_event_adapter_is_bounded_and_real_signed_hashes_replace_dummy_hashes() {
    let account = key(1);
    let amount = 7.into();
    let mut values = vec![
        (
            transactions::Event::Primitive(Event::FeeDebit { account, amount }),
            "Chain.fee",
            "-7",
        ),
        (
            transactions::Event::Primitive(Event::NameDebit {
                account,
                amount: 7.into(),
            }),
            "Name.lock",
            "-7",
        ),
        (
            transactions::Event::Primitive(Event::NameRefund {
                account,
                amount: 7.into(),
            }),
            "Name.refund",
            "7",
        ),
        (
            transactions::Event::Primitive(Event::NameFeeLocked { amount: 7.into() }),
            "Chain.lock",
            "7",
        ),
        (
            transactions::Event::Primitive(Event::OracleQueryFee {
                account,
                amount: 7.into(),
            }),
            "Oracle.queryfee",
            "7",
        ),
        (
            transactions::Event::Primitive(Event::OracleRefund {
                account,
                amount: 7.into(),
            }),
            "Oracle.refund",
            "7",
        ),
        (
            transactions::Event::Contract(contracts::Event::Delta {
                account,
                amount: 7.into(),
                debit: false,
                info: "Contract.amount",
            }),
            "Contract.amount",
            "7",
        ),
        (
            transactions::Event::Contract(contracts::Event::Aevm(
                ae_execution::aevm_chain::EnvironmentEvent {
                    event: Event::FeeDebit {
                        account,
                        amount: 7.into(),
                    },
                    context: Default::default(),
                },
            )),
            "Chain.fee",
            "-7",
        ),
    ];
    for event in [
        TransferEvent::Delta {
            account,
            debit: false,
            amount: 7.into(),
        },
        TransferEvent::NameDelta {
            account,
            debit: false,
            amount: 7.into(),
            info: "Spend.amount",
        },
        TransferEvent::OracleDelta {
            account,
            debit: false,
            amount: 7.into(),
            info: "Spend.amount",
        },
    ] {
        values.push((
            transactions::Event::Contract(contracts::Event::Internal(event)),
            "Spend.amount",
            "7",
        ));
    }
    for (value, kind, amount) in values {
        let result = output(
            vec![batch::Event {
                transaction_hash: Hash256::ZERO,
                transaction_type: TransactionKind::Spend,
                value,
            }],
            "plain",
        );
        let body = transactions(&result, &[Hash256([8; 32])], Default::default()).unwrap();
        assert_eq!(
            body[0]["transaction_identifier"]["hash"],
            api::encode(ApiType::TxHash, &[8; 32])
        );
        assert_eq!(body[0]["operations"][0]["type"], kind);
        assert_eq!(body[0]["operations"][0]["amount"]["value"], amount);
        for limits in [
            Limits {
                events: 0,
                ..Default::default()
            },
            Limits {
                results: 0,
                ..Default::default()
            },
            Limits {
                json_bytes: 1,
                ..Default::default()
            },
        ] {
            assert!(matches!(
                transactions(&result, &[Hash256([8; 32])], limits),
                Err(Error::Capacity)
            ));
        }
        assert!(matches!(
            transactions(&result, &[], Default::default()),
            Err(Error::NativeShape)
        ));
    }
}
