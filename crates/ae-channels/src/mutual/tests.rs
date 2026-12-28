use super::*;
use serde_json::Value;

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../tests/fixtures/erlang_channel_mutual_prepare.json"
    ))
    .unwrap()
}
fn key(n: u8) -> AccountPublicKey {
    let mut key = [0; 32];
    key[31] = n;
    AccountPublicKey(key)
}
fn number(value: &Value) -> Unsigned {
    Unsigned::from_decimal(value.as_str().unwrap()).unwrap()
}
fn wide(n: usize) -> Unsigned {
    Unsigned::from_field_bytes(&(BigUint::from(1u8) << n).to_bytes_be()).unwrap()
}
fn native(error: Error) -> &'static str {
    match error {
        Error::Arithmetic => "badarith",
        Error::InsufficientBalance => "insufficient_balance",
        Error::Funding(funding::Error::TooLowFee) => "too_low_fee",
        other => panic!("unexpected error: {other:?}"),
    }
}

#[test]
fn native_mutual_fee_splits_preserve_float_rounding_overflow_and_error_order() {
    let data = fixture();
    let rows = data["fees"].as_array().unwrap();
    assert_eq!(rows.len(), 511);
    for row in rows {
        let result = split_fee(
            &number(&row["fee"]),
            &number(&row["initiator"]),
            &number(&row["responder"]),
            Default::default(),
        );
        match result {
            Ok([i, r]) => {
                assert_eq!(i, number(&row["result"]["initiator"]), "{row}");
                assert_eq!(r, number(&row["result"]["responder"]), "{row}");
            }
            Err(error) => assert_eq!(native(error), row["result"]["error"], "{row}"),
        }
    }
    assert!(matches!(
        split_fee(
            &wide(1024),
            &0.into(),
            &0.into(),
            funding::Limits {
                integer_bytes: 128,
                ..Default::default()
            }
        ),
        Err(Error::Funding(funding::Error::Capacity))
    ));
}

#[test]
fn mutual_close_fee_rounds_each_word_before_testing_the_balances() {
    // aesc_fsm:pay_close_mutual_fee/3, OTP 26. The initiator holds
    // floor(Fee / 2) in integer units. The responder holds the full fee.
    let amount = |n: u128| Unsigned::from_decimal(&n.to_string()).unwrap();
    let base = (1_u128 << 64) + (1_u128 << 53);
    for (fee, initiator, responder) in [
        (base + 2049, 1024, 9_227_875_636_482_148_353),
        (base + 6143, 0, 9_227_875_636_482_149_375),
    ] {
        let balances = split_fee(
            &amount(fee),
            &amount(fee / 2),
            &amount(fee),
            Default::default(),
        )
        .unwrap();
        assert_eq!(balances, [amount(initiator), amount(responder)]);
    }
}

#[test]
fn native_mutual_builders_match_all_protocols_balances_fees_nonces_and_ttls() {
    let data = fixture();
    let rows = data["cases"].as_array().unwrap();
    assert_eq!(rows.len(), 848);
    for row in rows {
        let p = row["protocol"].as_u64().unwrap() as u32;
        let state = data["states"]
            .as_array()
            .unwrap()
            .iter()
            .find(|state| state["protocol"] == p && state["kind"] == row["state"])
            .unwrap();
        let state = State::deserialize(
            &hex::decode(state["bytes"].as_str().unwrap()).unwrap(),
            Default::default(),
            Default::default(),
        )
        .unwrap();
        let option = row["option"].as_str().unwrap();
        let mut options = Options::default();
        options.pricing.fee = row["fee"]
            .as_str()
            .map(|s| Unsigned::from_decimal(s).unwrap());
        match option {
            "preset" | "edge" => options.pricing.nonce = Some(17.into()),
            "price_one" | "price_one_preset" => options.pricing.gas_price = Some(1.into()),
            "price_high" => options.pricing.gas_price = Some(3_000_000.into()),
            "ttl" => {
                options.ttl = Ttl::Absolute(999.into());
                options.pricing.nonce = Some(17.into());
            }
            "inherit_ttl" => options.ttl = Ttl::Absolute(777.into()),
            "inherit_undefined" => options.ttl = Ttl::Undefined,
            "wide" => options.pricing.nonce = Some(wide(100)),
            _ => (),
        }
        let account = key(row["account"].as_u64().unwrap() as u8);
        let mut raw = RawOptions::from(&options);
        if matches!(option, "inherit_ttl" | "inherit_undefined") {
            raw.default_ttl = raw.ttl.take().unwrap();
        }
        let result = prepare_raw(
            Input {
                channel: key(9).0,
                account,
                participants: [key(1), key(2)],
                state: &state,
            },
            &raw,
            &funding::Context {
                current_height: 50.into(),
                current_protocol: p.try_into().unwrap(),
                pinned_height: 47.into(),
                pinned_protocol: (row["pinned_protocol"].as_u64().unwrap() as u32)
                    .try_into()
                    .unwrap(),
                block_hash: key(4).0,
                minimum_miner_gas_price: 2_000_000.into(),
            },
            |queried| {
                assert!(options.pricing.nonce.is_none());
                assert_eq!(queried, account);
                Ok(if option == "ga" {
                    funding::NextNonce::Generalized
                } else {
                    funding::NextNonce::Basic(41.into())
                })
            },
            Default::default(),
        );
        match result {
            Ok(prepared) => {
                assert_eq!(
                    hex::encode(prepared.signed.encode()),
                    row["result"]["signed"],
                    "{row}"
                );
                assert_eq!(prepared.block_hash, key(4).0);
            }
            Err(error) => assert_eq!(native(error), row["result"]["error"], "{row}"),
        }
    }
}

#[test]
fn native_mutual_signed_response_checks_keep_wrapper_boundaries_and_field_order() {
    let data = fixture();
    let rows = data["expected"].as_array().unwrap();
    assert_eq!(rows.len(), 84);
    for row in rows {
        let raw = hex::decode(row["signed"].as_str().unwrap()).unwrap();
        let signed = match Signed::decode(&raw) {
            Ok(signed) => signed,
            Err(ae_tx::Error::NotAllowedToPayFor(TransactionKind::ChannelOffchain)) => {
                // Native construction allows these records, but wire decoding
                // rejects them. Reconstruct solely to compare the field helper.
                let base = rows
                    .iter()
                    .find(|base| {
                        base["kind"] == row["kind"]
                            && base["channel"] == row["channel"]
                            && base["wrappers"].as_array().unwrap().is_empty()
                    })
                    .unwrap();
                let mut signed =
                    Signed::decode(&hex::decode(base["signed"].as_str().unwrap()).unwrap())
                        .unwrap();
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
                    let tx = signed
                        .transaction()
                        .clone()
                        .wrap(wrapper, signed.signatures().to_vec());
                    let signatures = if n == 0 {
                        (1..=2)
                            .map(|i| {
                                let mut bytes = [0; 64];
                                bytes[63] = i;
                                ae_types::Signature(bytes)
                            })
                            .collect()
                    } else {
                        vec![]
                    };
                    signed = Signed::new(tx, signatures);
                }
                signed
            }
            Err(other) => panic!("{other:?}: {row}"),
        };
        assert_eq!(signed.encode(), raw);
        assert_eq!(
            expected(&signed, key(9).0)
                .err()
                .map_or("ok", updates::Error::native),
            row["result"],
            "{row}"
        );
    }
    let rows = data["comparison"].as_array().unwrap();
    assert_eq!(rows.len(), 8);
    for row in rows {
        let decode = |name: &str| {
            Signed::decode(&hex::decode(row[name].as_str().unwrap()).unwrap()).unwrap()
        };
        assert_eq!(
            same_proposal(&decode("old"), &decode("new")),
            row["equal"].as_bool().unwrap(),
            "{row}"
        );
    }
}

#[test]
fn native_mutual_timeouts_conflicts_postponement_and_signing_rejections_match() {
    use crate::{
        noise::Role,
        signing::Tag,
        updates::flow::{LocalUpdate, PeerUpdate, State, Timeout, signing_error_respond},
    };
    let fixture: Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/erlang_channel_mutual_flow.json"
    ))
    .unwrap();
    let mut checked = 0;
    for row in fixture["flow"].as_array().unwrap() {
        let state = match row["kind"].as_str().unwrap() {
            "sign_shutdown" => State::SigningShutdown,
            "sign_ack" => State::SigningShutdownAck,
            "mutual_closing" => State::MutualClosing,
            "mutual_closed" => State::MutualClosed,
            _ => panic!(),
        };
        let r = &row["result"];
        let peer = r["peer"].as_array().unwrap();
        match row["event"].as_str().unwrap() {
            "timeout" => match state.timeout_with_closing(
                if row["role"] == "initiator" {
                    Role::Initiator
                } else {
                    Role::Responder
                },
                row["keep_running"].as_bool().unwrap(),
                row["closing"].as_bool().unwrap(),
            ) {
                Timeout::Recover { respond } => {
                    assert_eq!(r["next"], "open");
                    assert_eq!(respond, !peer.is_empty());
                    assert_eq!(r["messages"][0]["report"]["info"]["error_code"], 3);
                }
                Timeout::ReturnClosing { .. } => {
                    assert_eq!(r["next"], "channel_closing");
                    assert!(r["messages"].as_array().unwrap().is_empty());
                }
                Timeout::Close => {
                    assert_eq!(r["action"], "stop");
                    assert_eq!(r["messages"][0]["report"]["info"], "timeout");
                }
                Timeout::CloseSilent => {
                    assert_eq!(r["action"], "stop");
                    assert!(r["messages"].as_array().unwrap().is_empty());
                }
                Timeout::Keep => assert_eq!(r["action"], "keep"),
            },
            "peer_update" | "peer_deposit" | "peer_withdraw" => match state.peer_update() {
                PeerUpdate::Postpone => assert_eq!(r["postpone"], true),
                PeerUpdate::Conflict => {
                    assert_eq!(r["next"], "open");
                    assert_eq!(peer[0]["message"]["error_code"], 2);
                }
                PeerUpdate::ProtocolError => {
                    assert_eq!(r["action"], "stop");
                    assert_eq!(r["next"], "protocol_error");
                }
                _ => panic!("unexpected policy"),
            },
            "local_update" => match state.local_update() {
                LocalUpdate::Postpone => assert_eq!(r["postpone"], true),
                LocalUpdate::Conflict => {
                    assert_eq!(r["next"], "open");
                    assert_eq!(peer[0]["tag"], "shutdown_error");
                }
                LocalUpdate::UnknownRequest => {
                    assert_eq!(r["action"], "keep");
                    assert_eq!(r["postpone"], false);
                }
                _ => panic!(),
            },
            "signed_error" => {
                let tag = if state == State::SigningShutdown {
                    Tag::Shutdown
                } else {
                    Tag::ShutdownAck
                };
                assert_eq!(
                    signing_error_respond(tag, row["code"].as_u64().unwrap() as u16),
                    !peer.is_empty(),
                    "{row}"
                );
                assert_eq!(r["next"], "open");
            }
            // These full-callback traces are checked through the owned node
            // exchange; this test covers only the shared event policy.
            "signed" | "peer_shutdown" => continue,
            _ => panic!(),
        }
        checked += 1;
    }
    assert_eq!(checked, 80);
}
