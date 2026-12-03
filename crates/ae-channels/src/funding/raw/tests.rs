use super::*;
use crate::opening::{Negotiation, Preference, Setup, Terms};
use ae_tx::CanonicalTransaction;
use serde_json::{Value, json};

fn key(n: u8) -> [u8; 32] {
    let mut key = [0; 32];
    key[31] = n;
    key
}
fn unsigned(value: &Value) -> Unsigned {
    Unsigned::from_decimal(value.as_str().unwrap()).unwrap()
}
fn integer(value: &Value) -> BigInt {
    value.as_str().unwrap().parse().unwrap()
}
fn failure(error: Error) -> Value {
    let reason = match error {
        Error::IllegalInteger { field, value } => json!([
            "tuple",
            [
                ["atom", "illegal_field"],
                ["atom", field],
                ["atom", "int"],
                ["integer", value.to_string()],
                ["atom", "int"],
                ["integer", value.to_string()]
            ]
        ]),
        Error::AccountUnavailable => json!(["tuple", [["atom", "badmatch"], ["atom", "none"]]]),
        Error::TooLowFee => json!(["atom", "too_low_fee"]),
        error => panic!("unexpected reference error: {error:?}"),
    };
    json!({"kind":"error","reason":reason})
}
#[test]
fn original_signed_startup_ledger_wire_and_late_funding_errors_match() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_channel_signed_startup.json"
    ))
    .unwrap();
    let rows = fixture["cases"].as_array().unwrap();
    assert_eq!(rows.len(), 888);
    for row in rows {
        let mut negotiation = Negotiation::new(
            Setup {
                chain_hash: key(7),
                minimum_depth: Preference::default(),
                terms: Terms {
                    initiator: key(1),
                    responder: key(2),
                    initiator_amount: unsigned(&row["initiator_amount"]),
                    responder_amount: integer(&row["responder_amount"]),
                    push_amount: unsigned(&row["push_amount"]),
                    channel_reserve: 0.into(),
                    lock_period: 10.into(),
                },
            },
            Role::Initiator,
        )
        .unwrap();
        assert_eq!(
            hex::encode(negotiation.ledger().hash().0),
            row["state_hash"]
        );
        assert_eq!(
            hex::encode(
                negotiation
                    .open(key(9))
                    .unwrap()
                    .encode(Default::default())
                    .unwrap()
            ),
            row["wire"]
        );
        assert_eq!(
            negotiation.terms().unwrap().responder_amount,
            integer(&row["responder_amount"])
        );
        let options = RawOptions {
            nonce: row["options"].get("nonce").map(integer),
            fee: row["options"].get("fee").map(integer),
            gas_price: row["options"].get("gas_price").map(integer),
        };
        let protocol = Protocol::try_from(row["protocol"].as_u64().unwrap() as u32).unwrap();
        let context = Context {
            current_height: 41.into(),
            current_protocol: protocol,
            pinned_height: 34.into(),
            pinned_protocol: protocol,
            block_hash: key(34),
            minimum_miner_gas_price: 1_000_000.into(),
        };
        let mut reads = 0;
        let mut picks = 0;
        let output = create_raw(
            &negotiation,
            &options,
            &context,
            |account| {
                assert_eq!(account, AccountPublicKey(key(1)));
                reads += 1;
                match row["account"].as_str().unwrap() {
                    "missing" => Err(Error::AccountUnavailable),
                    "ga" => Ok(NextNonce::Generalized),
                    "basic" => {
                        picks += 1;
                        Ok(NextNonce::Basic(8.into()))
                    }
                    _ => unreachable!(),
                }
            },
            Limits::default(),
        );
        let actual = match output {
            Ok(created) => {
                let tx = created.transaction().transaction();
                let TransactionLeaf::Channel(channel) = tx.leaf() else {
                    panic!("channel create")
                };
                json!({"kind":"ok","tx":hex::encode(tx.encode()),"block_hash":hex::encode(created.block_hash()),"fee":number(channel.fee()).to_string(),"nonce":number(channel.nonce()).to_string(),"ttl":number(channel.ttl()).to_string()})
            }
            Err(error) => failure(error),
        };
        assert_eq!(actual, row["result"], "{row}");
        assert_eq!(reads, row["account_reads"].as_u64().unwrap());
        assert_eq!(picks, row["nonce_reads"].as_u64().unwrap());
        assert_eq!(
            hex::encode(negotiation.ledger().hash().0),
            row["state_hash"]
        );
    }
}
