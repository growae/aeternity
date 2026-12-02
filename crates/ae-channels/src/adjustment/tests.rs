use super::*;
use ae_execution::{
    Context,
    channels::{
        self,
        state::{self, State},
    },
    transactions,
};
use serde_json::Value;
fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../tests/fixtures/erlang_channel_adjustment_prepare.json"
    ))
    .unwrap()
}
fn key(n: u8) -> AccountPublicKey {
    let mut k = [0; 32];
    k[31] = n;
    AccountPublicKey(k)
}
fn bytes(v: &Value) -> Vec<u8> {
    hex::decode(v.as_str().unwrap()).unwrap()
}
fn kind(v: &Value) -> Kind {
    match v.as_str().unwrap() {
        "deposit" => Kind::Deposit,
        "withdraw" => Kind::Withdraw,
        _ => panic!(),
    }
}
fn wide(n: usize) -> Unsigned {
    Unsigned::from_field_bytes(&(num_bigint::BigUint::from(1u8) << n).to_bytes_be()).unwrap()
}
fn ledger_error(e: state::Error, account: AccountPublicKey) -> &'static str {
    match e {
        state::Error::Execution(e) => match *e {
            transactions::Error::Channel(e) => match *e {
                channels::Error::Native(channels::NativeFailure::OffchainUpdate(reason)) => reason,
                e => panic!("{e:?}"),
            },
            transactions::Error::Contract(e) => match *e {
                ae_execution::contracts::Error::NativeException(e) => {
                    assert_eq!(
                        e.reason,
                        ae_vm_fate::native::Term::tagged(
                            "not_present",
                            vec![ae_vm_fate::native::Term::Binary(account.0.to_vec())]
                        )
                    );
                    "not_present"
                }
                e => panic!("{e:?}"),
            },
            e => panic!("{e:?}"),
        },
        e => panic!("{e:?}"),
    }
}
#[test]
fn native_adjustment_preparation_matches_ledger_roots_fees_reserves_and_all_protocols() {
    let data = fixture();
    let rows = data["cases"].as_array().unwrap();
    assert_eq!(rows.len(), 592);
    let network = ae_protocol::NetworkProfile::mainnet();
    let config = transactions::Config::primitives(&network);
    let onchain = ae_state::Trees {
        accounts: Default::default(),
        calls: Default::default(),
        channels: Default::default(),
        contracts: Default::default(),
        names: Default::default(),
        oracles: Default::default(),
    };
    for row in rows {
        let protocol = (row["protocol"].as_u64().unwrap() as u32)
            .try_into()
            .unwrap();
        let pinned = (row["pinned_protocol"].as_u64().unwrap() as u32)
            .try_into()
            .unwrap();
        let state = data["states"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["protocol"] == row["protocol"])
            .unwrap();
        let state = State::deserialize(
            &bytes(&state["bytes"]),
            Default::default(),
            Default::default(),
        )
        .unwrap();
        let before = state.serialize(Default::default()).unwrap();
        let kind = kind(&row["kind"]);
        let account = key(row["account"].as_u64().unwrap() as u8);
        let amount = Unsigned::from_decimal(row["amount"].as_str().unwrap()).unwrap();
        let changes: Vec<_> = row["updates"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| Update::decode(&bytes(v)).unwrap())
            .collect();
        assert_eq!(changes[0], kind.update(account, amount.clone()));
        let mut context = Context::transaction(47, pinned);
        context.origin = ae_execution::Origin::Contract;
        let exec = state::Execution {
            onchain: &onchain,
            context: &context,
            reserve: &7.into(),
            config: &config,
        };
        let candidate = state.make_update(&changes, key(9).0, pinned, &exec);
        assert_eq!(state.serialize(Default::default()).unwrap(), before);
        if row["result"].get("candidate").is_none() {
            assert_eq!(
                ledger_error(candidate.unwrap_err(), account),
                row["result"]["error"],
                "{row}"
            );
            continue;
        }
        let (candidate, calls) = candidate.unwrap();
        assert_eq!(calls.len(), changes.len());
        assert!(calls.iter().all(Option::is_none));
        let candidate = Signed::new(
            Transaction::new(TransactionLeaf::Channel(Box::new(candidate))),
            vec![],
        );
        assert_eq!(
            candidate.encode(),
            bytes(&row["result"]["candidate"]),
            "{row}"
        );
        let option = row["option"].as_str().unwrap();
        let mut options = Options::default();
        match option {
            "preset" => {
                options.pricing.fee = Some(1_000_000_000_001u64.into());
                options.pricing.nonce = Some(17.into());
            }
            "low" => options.pricing.fee = Some(0.into()),
            "price_one" => options.pricing.gas_price = Some(1.into()),
            "price_one_preset" => {
                options.pricing.gas_price = Some(1.into());
                options.pricing.fee = Some(1_000_000_000_001u64.into());
            }
            "price_high" => {
                options.pricing.gas_price = Some(3_000_000.into());
                options.pricing.fee = Some(1.into());
            }
            "ttl" => {
                options.pricing.nonce = Some(17.into());
                options.ttl = Ttl::Absolute(999.into());
            }
            "inherit_ttl" => options.ttl = Ttl::Absolute(777.into()),
            "inherit_undefined" => options.ttl = Ttl::Undefined,
            "wide" => {
                options.pricing.nonce = Some(wide(100));
                options.pricing.fee = Some(wide(150));
            }
            _ => (),
        }
        let result = prepare(
            Input {
                kind,
                channel: key(9).0,
                account,
                amount: &amount,
                candidate: &candidate,
            },
            &options,
            &funding::Context {
                current_height: 50.into(),
                current_protocol: protocol,
                pinned_height: 47.into(),
                pinned_protocol: pinned,
                block_hash: key(4).0,
                minimum_miner_gas_price: 2_000_000.into(),
            },
            |owner| {
                assert_eq!(owner, account);
                assert!(options.pricing.nonce.is_none());
                Ok(if option == "ga" {
                    funding::NextNonce::Generalized
                } else {
                    funding::NextNonce::Basic(41.into())
                })
            },
            Default::default(),
        );
        if let Some(signed) = row["result"].get("signed") {
            let prepared = result.unwrap();
            assert_eq!(prepared.signed.encode(), bytes(signed), "{row}");
            assert_eq!(prepared.block_hash, key(4).0);
        } else {
            assert_eq!(row["result"]["error"], "too_low_fee");
            assert!(
                matches!(result, Err(Error::Funding(funding::Error::TooLowFee))),
                "{}",
                row
            );
        }
    }
}
#[test]
fn native_adjustment_response_comparison_preserves_field_order_and_wrapper_boundaries() {
    let data = fixture();
    let rows = data["expected"].as_array().unwrap();
    assert_eq!(rows.len(), 480);
    for row in rows {
        let raw = bytes(&row["new"]);
        let signed = match Signed::decode(&raw) {
            Ok(signed) => signed,
            Err(ae_tx::Error::NotAllowedToPayFor(TransactionKind::ChannelOffchain)) => {
                // These constructed native records fail canonical wire decoding. Rebuild
                // only for the isolated helper comparison, preserving that decoder rule.
                let base = rows
                    .iter()
                    .find(|b| {
                        b["old_kind"] == row["old_kind"]
                            && b["kind"] == row["kind"]
                            && b["bits"] == row["bits"]
                            && b["wrappers"].as_array().unwrap().is_empty()
                    })
                    .unwrap();
                let mut s = Signed::decode(&bytes(&base["new"])).unwrap();
                for n in row["wrappers"].as_array().unwrap() {
                    let n = n.as_u64().unwrap() as u8;
                    let wrapper = if n == 0 {
                        ae_tx::Wrapper::PayingFor(ae_tx::PayingFor {
                            payer: key(3),
                            nonce: 1.into(),
                            fee: 1_000_000_000_000u64.into(),
                        })
                    } else {
                        ae_tx::Wrapper::GaMeta(ae_tx::GaMeta {
                            account: key(n),
                            auth_data: vec![],
                            abi_version: 3.into(),
                            gas: 100_000.into(),
                            gas_price: 1.into(),
                            fee: 1_000_000_000_000u64.into(),
                            ttl: None,
                        })
                    };
                    let tx = s
                        .transaction()
                        .clone()
                        .wrap(wrapper, s.signatures().to_vec());
                    let signatures = if n == 0 {
                        (1..=2)
                            .map(|n| {
                                let mut b = [0; 64];
                                b[63] = n;
                                ae_types::Signature(b)
                            })
                            .collect()
                    } else {
                        vec![]
                    };
                    s = Signed::new(tx, signatures);
                }
                s
            }
            e => panic!("{e:?}"),
        };
        assert_eq!(signed.encode(), raw);
        let old = Signed::decode(&bytes(&row["old"])).unwrap();
        assert_eq!(
            expected(kind(&row["old_kind"]), &signed, &old)
                .err()
                .map_or("ok", updates::Error::native),
            row["result"],
            "{row}"
        );
    }
}
