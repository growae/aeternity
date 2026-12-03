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
#[test]
fn native_incoming_and_settlement_response_ordering_matches() {
    use crate::updates::flow::{LocalUpdate, State as Flow};
    let data: Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/erlang_channel_adjustment_checks.json"
    ))
    .unwrap();
    let state = State::deserialize(
        &bytes(&data["state"]),
        Default::default(),
        Default::default(),
    )
    .unwrap();
    let network = ae_protocol::NetworkProfile::mainnet();
    let config = transactions::Config::primitives(&network);
    let trees = ae_state::Trees {
        accounts: Default::default(),
        calls: Default::default(),
        channels: Default::default(),
        contracts: Default::default(),
        names: Default::default(),
        oracles: Default::default(),
    };
    let protocol = 8u32.try_into().unwrap();
    let context = Context::transaction(50, protocol);
    let execution = state::Execution {
        onchain: &trees,
        context: &context,
        reserve: &7.into(),
        config: &config,
    };
    let rows = data["incoming"].as_array().unwrap();
    assert_eq!(rows.len(), 240);
    let mut incoming_decode_rejections = 0;
    for row in rows {
        let kind = kind(&row["expected"]);
        let signed = match Signed::decode(&bytes(&row["new"])) {
            Err(ae_tx::Error::NotAllowedToPayFor(TransactionKind::ChannelOffchain)) => {
                assert_eq!(row["kind"], "offchain");
                assert_eq!(row["result"], kind.wrong_kind().native());
                incoming_decode_rejections += 1;
                continue;
            }
            other => other.unwrap(),
        };
        let changes: Vec<_> = row["updates"]
            .as_array()
            .unwrap()
            .iter()
            .map(|u| Update::decode(&bytes(u)).unwrap())
            .collect();
        let actual = match incoming(kind, &signed, &state, key(9).0) {
            Err(error) => error.native(),
            Ok(false) => "ok",
            Ok(true) => match state.check_update(&signed, &changes, key(9).0, protocol, &execution)
            {
                Ok(()) => "ok",
                Err(state::Error::Rejected(reason)) => reason,
                Err(other) => panic!("{other:?}"),
            },
        };
        assert_eq!(actual, row["result"], "{row}");
    }
    assert_eq!(incoming_decode_rejections, 24);
    let rows = data["expected"].as_array().unwrap();
    assert_eq!(rows.len(), 240);
    let mut expected_decode_rejections = 0;
    for row in rows {
        let old = Signed::decode(&bytes(&row["old"])).unwrap();
        let new = match Signed::decode(&bytes(&row["new"])) {
            Err(ae_tx::Error::NotAllowedToPayFor(TransactionKind::ChannelOffchain)) => {
                assert_eq!(row["kind"], "offchain");
                assert_eq!(row["result"], "undef");
                expected_decode_rejections += 1;
                continue;
            }
            other => other.unwrap(),
        };
        let result =
            expected(kind(&row["expected"]), &new, &old).map_or_else(|e| e.native(), |_| "ok");
        assert_eq!(result, row["result"], "{row}");
    }
    assert_eq!(expected_decode_rejections, 24);
    let rows = data["transitions"].as_array().unwrap();
    assert_eq!(rows.len(), 6);
    for row in rows {
        let flow = if row["kind"] == "transfer" {
            Flow::SigningTransfer
        } else {
            Flow::AwaitingAck
        };
        assert_eq!(flow.local_update(), LocalUpdate::Postpone);
        assert_eq!(row["result"]["action"], "keep");
        assert_eq!(row["result"]["next"], flow.name());
        assert_eq!(row["result"]["postpone"], true);
    }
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
fn native_adjustment_timeouts_conflicts_and_signing_rejections_match() {
    use crate::{
        noise::Role,
        updates::flow::{LocalUpdate, PeerUpdate, State as Flow, Timeout, signing_error_respond},
    };
    let data: Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/erlang_channel_adjustment_flow.json"
    ))
    .unwrap();
    let rows = data["flow"].as_array().unwrap();
    assert_eq!(rows.len(), 176);
    let mut compared = 0;
    for row in rows {
        let kind = kind(&row["kind"]);
        let flow = match row["stage"].as_str().unwrap() {
            "local_sign" => Flow::SigningAdjustment(kind, false),
            "peer_sign" => Flow::SigningAdjustment(kind, true),
            "half" => Flow::AdjustmentHalf(kind),
            "locked_wait" => Flow::AdjustmentDepth(kind),
            "peer_lock" => Flow::AdjustmentLocked(kind),
            _ => panic!(),
        };
        assert!(flow.ongoing());
        let result = &row["result"];
        let peer = result["peer"].as_array().unwrap();
        let event = row["event"].as_str().unwrap();
        let conflict = || {
            assert_eq!(result["action"], "next", "{row}");
            assert_eq!(result["next"], "open", "{row}");
            assert_eq!(result["messages"][0]["report"]["tag"], "conflict", "{row}");
            assert_eq!(result["messages"][0]["report"]["info"]["round"], 1, "{row}");
        };
        let conflict_code = || {
            result["messages"][0]["report"]["info"]["error_code"]
                .as_u64()
                .unwrap()
        };
        match event {
            "timeout" => {
                let role = if row["role"] == "initiator" {
                    Role::Initiator
                } else {
                    Role::Responder
                };
                assert_eq!(
                    flow.timeout(role, row["keep_running"].as_bool().unwrap()),
                    Timeout::Recover { respond: false }
                );
                conflict();
                assert_eq!(conflict_code(), 3);
                assert!(peer.is_empty());
            }
            "peer_update" | "peer_deposit" | "peer_withdraw" => match flow.peer_update() {
                PeerUpdate::Conflict => {
                    conflict();
                    assert_eq!(conflict_code(), 2);
                    let tag = match event {
                        "peer_update" => "update_error",
                        "peer_deposit" => "dep_error",
                        _ => "wdraw_error",
                    };
                    assert_eq!(peer[0]["tag"], tag);
                    assert_eq!(peer[0]["message"]["error_code"], 2);
                }
                PeerUpdate::ProtocolError => {
                    assert_eq!(result["action"], "stop");
                    assert_eq!(result["next"], "protocol_error");
                    assert!(peer.is_empty());
                }
                other => panic!("{other:?}: {row}"),
            },
            "local_update" | "local_adjustment" => match flow.local_update() {
                LocalUpdate::Conflict => {
                    conflict();
                    assert_eq!(conflict_code(), 2);
                    assert_eq!(
                        peer[0]["tag"],
                        if kind == Kind::Deposit {
                            "dep_error"
                        } else {
                            "wdraw_error"
                        }
                    );
                }
                LocalUpdate::Postpone | LocalUpdate::UnknownRequest => {
                    assert_eq!(result["action"], "keep");
                    assert_eq!(result["next"], flow.name());
                    assert_eq!(
                        result["postpone"],
                        flow.local_update() == LocalUpdate::Postpone
                    );
                    assert!(peer.is_empty());
                }
                other => panic!("{other:?}: {row}"),
            },
            "signed_error" => {
                conflict();
                let code = row["code"].as_u64().unwrap() as u16;
                assert_eq!(conflict_code(), u64::from(code));
                assert_eq!(
                    signing_error_respond(flow.signing_tag().unwrap(), code),
                    !peer.is_empty()
                );
            }
            _ => continue,
        }
        compared += 1;
    }
    assert_eq!(compared, 106);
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
        let mut raw = RawOptions::from(&options);
        if matches!(option, "inherit_ttl" | "inherit_undefined") {
            raw.default_ttl = raw.ttl.take().unwrap();
        }
        let result = prepare_raw(
            Input {
                kind,
                channel: key(9).0,
                account,
                amount: &amount,
                candidate: &candidate,
            },
            &raw,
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
