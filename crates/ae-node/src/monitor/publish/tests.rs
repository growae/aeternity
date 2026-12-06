use super::*;
use crate::configuration::{
    Configuration,
    monitor::Policy,
    resolution::{Context, Directories},
};
use serde_json::{Value, json};

fn integer(value: &Value) -> Unsigned {
    Unsigned::from_decimal(value.as_number().unwrap().as_str()).unwrap()
}
fn policy(values: &Value) -> Policy {
    let configuration = Configuration::from_value(json!({"monitoring":{"publisher":{
        "amount":values["publisher_spend_amount"],"fee":values["publisher_fee"],
        "ttl":values["publisher_spend_ttl"],"interval":values["publisher_interval"]
    }}}))
    .unwrap();
    let context = Context::new(Directories {
        home: "release".into(),
        data: "data".into(),
        log: "log".into(),
    })
    .unwrap();
    Policy::resolve(&configuration.resolve(&context).unwrap())
}
fn transaction(tx: &Spend, recorded: &Value, height: u64, protocol: ae_protocol::Protocol) {
    assert_eq!(hex::encode(tx.encode()), recorded["unsigned"]);
    assert_eq!(tx.wire_size() as u64, recorded["size"].as_u64().unwrap());
    assert_eq!(tx.amount(), &integer(&recorded["amount"]));
    assert_eq!(tx.fee(), &integer(&recorded["fee"]));
    assert_eq!(tx.ttl(), &integer(&recorded["ttl"]));
    assert_eq!(tx.nonce(), &integer(&recorded["nonce"]));
    assert_eq!(
        tx.payload(),
        recorded["payload"].as_str().unwrap().as_bytes()
    );
    let candidate = Transaction::new(TransactionLeaf::Spend(tx.clone()));
    let pricing = candidate.view().pricing(&height.into(), protocol);
    assert_eq!(pricing.gas_limit, number(&integer(&recorded["gas"])));
    assert_eq!(
        pricing.minimum_fee,
        number(&integer(&recorded["minimum_fee"]))
    );
}

#[test]
fn native_numeric_publisher_trace_matches_shared_rebuilds_signatures_and_receipt_values() {
    // Original publisher/config, repeated independent offline runtimes. Pool
    // replies and environment changes in this trace are explicit adapters;
    // actual pool admission is exercised by application tests separately.
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_monitor_publisher_settings.json"
    ))
    .unwrap();
    let mut seed = [0; 32];
    seed[24..].copy_from_slice(&fixture["seed_integer"].as_u64().unwrap().to_be_bytes());
    let key = ae_crypto::Ed25519SecretKey::from_seed(&seed);
    assert_eq!(hex::encode(key.public_key().0), fixture["public_key"]);
    let network = fixture["network"].as_str().unwrap().as_bytes();
    let cases = fixture["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 7);
    let mut total_adjustments = 0;
    let mut total_pushes = 0;
    for case in cases {
        let input = &case["input"];
        let height = input["height"].as_u64().unwrap();
        let protocol =
            ae_protocol::Protocol::try_from(input["protocol"].as_u64().unwrap() as u32).unwrap();
        let nonce = integer(&input["nonce"]);
        let events = case["output"]["events"].as_array().unwrap();
        let first = events
            .iter()
            .find(|e| e["kind"] == "adjustment_input")
            .unwrap();
        let payload = first["payload"].as_str().unwrap().as_bytes();
        assert!(payload.ends_with(fixture["clock_second"].to_string().as_bytes()));
        let mut values = input["initial"].clone();
        let mut current = raw_transaction(
            key.public_key(),
            height,
            &nonce,
            payload,
            1.into(),
            &policy(&values),
        )
        .unwrap();
        let mut gas = None;
        let mut pending = false;
        let mut adjustments = 0usize;
        let mut pushes = 0usize;
        let mut ttl_publications = 0;
        let mut amount_reads = 0;
        let mut fee_reads = 0;
        let mut interval_reads = 0;
        let mut last_reply = Value::Null;
        let mut last_signed = None;
        let mut receipt_seen = false;
        let mut timer_seen = false;
        for event in events {
            match event["kind"].as_str().unwrap() {
                "policy_change" => {
                    let kind = event["at"][0].as_str().unwrap();
                    let changes = input[if kind == "gas" {
                        "gas_changes"
                    } else {
                        "push_changes"
                    }]
                    .as_array()
                    .unwrap();
                    let change = changes.iter().find(|v| v[0] == event["at"][1]).unwrap();
                    assert_eq!(change[1], event["policy"]);
                    for (name, value) in event["policy"].as_object().unwrap() {
                        values[name] = value.clone();
                    }
                }
                "setting" => {
                    let field = event["key"].as_str().unwrap();
                    if let Some(expected) = values.get(field) {
                        assert_eq!(&event["value"], expected);
                        match field {
                            "publisher_spend_amount" => amount_reads += 1,
                            "publisher_fee" => fee_reads += 1,
                            "publisher_interval" => {
                                assert!(receipt_seen || pushes == 5);
                                interval_reads += 1;
                            }
                            _ => (),
                        }
                    }
                }
                "adjustment_input" => {
                    assert!(!pending);
                    assert_eq!(event["height"], input["height"]);
                    assert_eq!(event["nonce"], input["nonce"]);
                    assert_eq!(event["payload"].as_str().unwrap().as_bytes(), payload);
                    transaction(&current, &event["transaction"], height, protocol);
                    pending = true;
                    gas = None;
                }
                "miner_gas_price" => {
                    assert!(pending && gas.is_none());
                    assert_eq!(event["value"], input["gas_prices"][adjustments]);
                    gas = Some(integer(&event["value"]));
                }
                "adjustment_output" => {
                    assert!(pending);
                    current = adjust_transaction(
                        &current,
                        height,
                        protocol,
                        gas.as_ref().unwrap(),
                        &policy(&values),
                    )
                    .unwrap();
                    transaction(&current, &event["transaction"], height, protocol);
                    adjustments += 1;
                    pending = false;
                }
                "pool_push" => {
                    assert!(!pending);
                    pushes += 1;
                    assert!(pushes <= 5);
                    assert_eq!(event["index"].as_u64().unwrap(), pushes as u64);
                    transaction(&current, &event["transaction"], height, protocol);
                    let mut message = network.to_vec();
                    message.extend(current.encode());
                    let signed = SignedTransaction::new(
                        Transaction::new(TransactionLeaf::Spend(current.clone())),
                        vec![key.sign(&message)],
                    );
                    assert_eq!(hex::encode(signed.encode()), event["transaction"]["signed"]);
                    assert_eq!(hex::encode(signed.hash().0), event["transaction"]["hash"]);
                    assert_eq!(event["transaction"]["signature_valid"], true);
                    last_signed = Some(signed.encode());
                }
                "pool_reply" => {
                    assert_eq!(event["result"], input["pool_replies"][pushes - 1]);
                    last_reply = event["result"].clone();
                }
                "ttl_publication" => {
                    assert_eq!(last_reply, "ok");
                    transaction(&current, &event["transaction"], height, protocol);
                    assert_eq!(
                        hex::decode(event["transaction"]["signed"].as_str().unwrap()).unwrap(),
                        *last_signed.as_ref().unwrap()
                    );
                    ttl_publications += 1;
                    receipt_seen = true;
                }
                "timer_schedule" => {
                    assert!(receipt_seen || pushes == 5);
                    assert_eq!(interval_reads, 1);
                    assert_eq!(
                        event["interval"].as_u64().unwrap() as u128,
                        policy(&values).interval().unwrap().as_millis()
                    );
                    timer_seen = true;
                }
                _ => (),
            }
        }
        assert!(!pending);
        // These counts and order checks describe the captured native stream;
        // this helper test does not observe the Rust Engine loop or scheduler.
        assert_eq!(amount_reads, adjustments + 1);
        assert_eq!(fee_reads, adjustments);
        if case["name"] == "exhausted_adjustments" {
            assert_eq!((pushes, adjustments, ttl_publications), (5, 6, 0));
        } else {
            assert_eq!(pushes, adjustments);
            assert_eq!(ttl_publications, 1);
        }
        assert_eq!(timer_seen, input["action"] == "post_tx");
        assert_eq!(interval_reads, usize::from(timer_seen));
        total_adjustments += adjustments;
        total_pushes += pushes;
    }
    assert_eq!((total_adjustments, total_pushes), (14, 13));
}
