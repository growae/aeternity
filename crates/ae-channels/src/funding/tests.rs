use super::*;
use crate::{codec, opening::*};
use ae_tx::CanonicalTransaction;
use serde_json::Value;

fn key(n: u8) -> [u8; 32] {
    let mut key = [0; 32];
    key[31] = n;
    key
}
fn setup() -> Setup {
    Setup {
        chain_hash: key(7),
        minimum_depth: Preference::default(),
        terms: Terms {
            initiator: key(1),
            responder: key(2),
            initiator_amount: 100.into(),
            responder_amount: 50.into(),
            push_amount: 7.into(),
            channel_reserve: 7.into(),
            lock_period: 10.into(),
        },
    }
}
fn context() -> Context {
    Context {
        current_height: 41.into(),
        current_protocol: Protocol::Ceres,
        pinned_height: 34.into(),
        pinned_protocol: Protocol::Ceres,
        block_hash: key(34),
        minimum_miner_gas_price: 1_000_000.into(),
    }
}
fn unsigned(v: &Value) -> Unsigned {
    Unsigned::from_decimal(v.as_str().unwrap()).unwrap()
}
fn selected(_: AccountPublicKey) -> Result<NextNonce, super::Error> {
    Ok(NextNonce::Basic(8.into()))
}

#[test]
fn original_fsm_creation_and_unsigned_signing_bytes_match_all_protocols() {
    let vectors: Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/erlang_channel_create.json"
    ))
    .unwrap();
    let cases = vectors["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 713);
    let mut successes = 0;
    for (i, row) in cases.iter().enumerate() {
        let mut setup = setup();
        for (name, target) in [
            ("initiator_amount", &mut setup.terms.initiator_amount),
            ("push_amount", &mut setup.terms.push_amount),
            ("channel_reserve", &mut setup.terms.channel_reserve),
            ("lock_period", &mut setup.terms.lock_period),
        ] {
            if let Some(value) = row["amounts"].get(name) {
                *target = unsigned(value);
            }
        }
        if let Some(value) = row["amounts"].get("responder_amount") {
            setup.terms.responder_amount = value.as_str().unwrap().parse().unwrap();
        }
        let negotiation = Negotiation::new(setup, Role::Initiator).unwrap();
        let before = negotiation.ledger().hash();
        let options = Options {
            nonce: row["options"].get("nonce").map(unsigned),
            fee: row["options"].get("fee").map(unsigned),
            gas_price: row["options"].get("gas_price").map(unsigned),
        };
        let context = Context {
            current_protocol: Protocol::try_from(row["current"].as_u64().unwrap() as u32).unwrap(),
            pinned_protocol: Protocol::try_from(row["pinned"].as_u64().unwrap() as u32).unwrap(),
            minimum_miner_gas_price: unsigned(&row["pool_price"]),
            ..context()
        };
        let mut reads = 0;
        let mut picks = 0;
        let actual = create(
            &negotiation,
            &options,
            &context,
            |account| {
                assert_eq!(account, AccountPublicKey(key(1)));
                reads += 1;
                match row["account"].as_str().unwrap() {
                    "missing" => Err(super::Error::AccountUnavailable),
                    "ga" => Ok(NextNonce::Generalized),
                    kind => {
                        picks += 1;
                        if kind == "nonce_error" {
                            Err(super::Error::NonceUnavailable)
                        } else {
                            Ok(NextNonce::Basic(unsigned(&row["next_nonce"])))
                        }
                    }
                }
            },
            Limits::default(),
        );
        assert_eq!(row["account_reads"], reads, "case {i}");
        assert_eq!(row["nonce_reads"], picks, "case {i}");
        assert_eq!(before, negotiation.ledger().hash());
        assert!(negotiation.ledger().latest_signed().is_err());
        let expected = &row["result"];
        let status = match actual {
            Ok(request) => {
                successes += 1;
                assert_eq!(
                    hex::encode(request.transaction().encode()),
                    expected["signed"],
                    "case {i}"
                );
                let transaction = request.transaction().transaction();
                assert_eq!(
                    hex::encode(transaction.encode()),
                    expected["tx"],
                    "case {i}"
                );
                assert!(request.transaction().signatures().is_empty());
                assert_eq!(hex::encode(request.block_hash()), expected["block_hash"]);
                let TransactionLeaf::Channel(channel) = transaction.leaf() else {
                    panic!("channel create")
                };
                assert_eq!(channel.fee(), &unsigned(&expected["fee"]));
                assert_eq!(channel.nonce(), &unsigned(&expected["nonce"]));
                assert_eq!(channel.ttl(), &unsigned(&expected["ttl"]));
                let current = transaction
                    .view()
                    .pricing(&context.current_height, context.current_protocol);
                let pinned = transaction
                    .view()
                    .pricing(&context.pinned_height, context.pinned_protocol);
                assert_eq!(current.fee_gas.to_string(), expected["fee_gas"]);
                assert_eq!(pinned.minimum_fee.to_string(), expected["minimum_fee"]);
                "ok"
            }
            Err(super::Error::TooLowFee) => "too_low_fee",
            Err(super::Error::AccountUnavailable) => "account_unavailable",
            Err(super::Error::NonceUnavailable) => "nonce_unavailable",
            Err(error) => panic!("case {i}: {error:?}"),
        };
        assert_eq!(status, expected["status"], "case {i}");
    }
    assert!(successes > 400);
}

#[test]
fn resource_limits_are_retryable_and_include_the_signing_envelope() {
    let negotiation = Negotiation::new(setup(), Role::Initiator).unwrap();
    let options = Options::default();
    let context = context();
    let request = create(
        &negotiation,
        &options,
        &context,
        selected,
        Limits::default(),
    )
    .unwrap();
    let size = request.transaction().encode().len();
    let exact = Limits {
        transaction_bytes: size,
        ..Limits::default()
    };
    assert_eq!(
        create(&negotiation, &options, &context, selected, exact)
            .unwrap()
            .transaction()
            .encode(),
        request.transaction().encode()
    );
    for limits in [
        Limits {
            transaction_bytes: size - 1,
            ..exact
        },
        Limits {
            integer_bytes: 0,
            ..exact
        },
    ] {
        assert!(matches!(
            create(&negotiation, &options, &context, selected, limits),
            Err(super::Error::Capacity)
        ));
    }
    assert!(negotiation.ledger().latest_signed().is_err());
}

#[test]
fn preset_fee_does_not_consult_unused_pool_price_or_nonce_sources() {
    let negotiation = Negotiation::new(setup(), Role::Initiator).unwrap();
    let options = Options {
        nonce: Some(0.into()),
        fee: Some(1_000_000_000_000_000.into()),
        gas_price: None,
    };
    let context = Context {
        minimum_miner_gas_price: Unsigned::from_field_bytes(&[1; 100]).unwrap(),
        ..context()
    };
    let request = create(
        &negotiation,
        &options,
        &context,
        |_| panic!("explicit nonce"),
        Limits {
            integer_bytes: 8,
            ..Limits::default()
        },
    )
    .unwrap();
    assert_eq!(
        request.transaction().transaction().view().fee(),
        options.fee.as_ref().unwrap()
    );
}

#[test]
fn explicit_gas_price_overrides_pool_policy_but_pinned_minimum_still_applies() {
    let negotiation = Negotiation::new(setup(), Role::Initiator).unwrap();
    let options = Options {
        gas_price: Some(1.into()),
        ..Options::default()
    };
    let mut context = Context {
        current_protocol: Protocol::Roma,
        pinned_protocol: Protocol::Roma,
        ..context()
    };
    let first = create(
        &negotiation,
        &options,
        &context,
        selected,
        Limits::default(),
    )
    .unwrap();
    assert!(first.transaction().transaction().view().fee() < &1_000_000.into());
    context.pinned_protocol = Protocol::Minerva;
    assert!(matches!(
        create(
            &negotiation,
            &options,
            &context,
            selected,
            Limits::default()
        ),
        Err(super::Error::TooLowFee)
    ));
}

#[test]
fn creation_uses_retained_ledger_hash_after_wire_terms_change() {
    let mut negotiation = Negotiation::new(setup(), Role::Responder).unwrap();
    let before = negotiation.ledger().hash();
    negotiation
        .receive_open(&codec::Open {
            chain_hash: &key(7),
            temporary_channel_id: &key(9),
            initiator: &key(1),
            responder: &key(2),
            initiator_amount: 900.into(),
            responder_amount: 400.into(),
            push_amount: 100.into(),
            channel_reserve: 0.into(),
            lock_period: 20.into(),
        })
        .unwrap();
    let request = create(
        &negotiation,
        &Options::default(),
        &context(),
        selected,
        Limits::default(),
    )
    .unwrap();
    let TransactionLeaf::Channel(tx) = request.transaction().transaction().leaf() else {
        panic!("channel")
    };
    let Operation::Create {
        state_hash,
        initiator_amount,
        responder_amount,
        ..
    } = tx.operation()
    else {
        panic!("create")
    };
    assert_eq!(*state_hash, before.0);
    assert_eq!(initiator_amount, &900.into());
    assert_eq!(responder_amount, &400.into());
    assert_eq!(
        negotiation
            .ledger()
            .balance(AccountPublicKey(key(1)))
            .unwrap(),
        Some(93.into())
    );
}

#[test]
fn original_create_dependency_boundaries_and_iterated_pool_reads_match() {
    use super::Error;
    let rows: Vec<Value> = serde_json::from_str(include_str!(
        "../../tests/fixtures/erlang_channel_create_inputs.json"
    ))
    .unwrap();
    assert_eq!(rows.len(), 288);
    let mut compared = 0;
    for row in rows.iter().filter(|r| r["block"] == "valid") {
        compared += 1;
        let negotiation = Negotiation::new(setup(), Role::Initiator).unwrap();
        let options = RawOptions {
            nonce: row["options"]
                .get("nonce")
                .map(|v| v.as_i64().unwrap().into()),
            fee: row["options"]
                .get("fee")
                .map(|v| v.as_i64().unwrap().into()),
            gas_price: row["options"]
                .get("gas_price")
                .map(|v| v.as_i64().unwrap().into()),
        };
        let context = Context {
            current_protocol: Protocol::Salus,
            pinned_protocol: Protocol::Salus,
            current_height: 50.into(),
            pinned_height: 50.into(),
            block_hash: key(4),
            minimum_miner_gas_price: 2_000_000.into(),
        };
        let mut events = vec![];
        let started = prepare_raw(
            &negotiation,
            &options,
            &context,
            |_| {
                events.push("account");
                match row["account"].as_str().unwrap() {
                    "missing" => Err(Error::AccountUnavailable),
                    "ga" => Ok(NextNonce::Generalized),
                    other => {
                        events.push("nonce");
                        if other == "nonce_error" {
                            Err(Error::NonceUnavailable)
                        } else {
                            Ok(NextNonce::Basic(8.into()))
                        }
                    }
                }
            },
            Default::default(),
        );
        let mut price_failed = false;
        let result = (|| {
            let mut progress = started?;
            loop {
                progress = match progress {
                    CreateProgress::Complete(request) => return Ok(request),
                    CreateProgress::Price(pricing) => {
                        events.push("price");
                        if row["pool"] == "price_error" {
                            price_failed = true;
                            return Err(Error::NonceUnavailable);
                        }
                        pricing.resume(&2_000_000.into())?
                    }
                };
            }
        })();
        let expected_events: Vec<_> = row["events"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| e.as_str().unwrap())
            .filter(|e| !matches!(*e, "pin" | "load"))
            .collect();
        assert_eq!(events, expected_events, "{row}");
        let error = match result {
            Ok(request) => {
                assert_eq!(row["result"]["ok"], true);
                assert_eq!(
                    hex::encode(request.transaction().transaction().encode()),
                    row["result"]["transaction"]
                );
                assert_eq!(hex::encode(request.block_hash()), row["result"]["hash"]);
                continue;
            }
            Err(_) if price_failed => serde_json::json!("pool_price_unavailable"),
            Err(Error::AccountUnavailable) => serde_json::json!(["badmatch", "none"]),
            Err(Error::NonceUnavailable) => serde_json::json!(["badmatch", ["error", "not_found"]]),
            Err(Error::TooLowFee) => serde_json::json!("too_low_fee"),
            Err(Error::IllegalInteger { field, value }) => {
                let v: Value = serde_json::from_str(&value.to_string()).unwrap();
                serde_json::json!(["illegal_field", field, "int", v, "int", v])
            }
            Err(error) => panic!("{row}: {error:?}"),
        };
        assert_eq!(row["result"]["ok"], false);
        assert_eq!(error, row["result"]["reason"], "{row}");
    }
    assert_eq!(compared, 96);
}
