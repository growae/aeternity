use super::*;
use ae_execution::{Context, channels::state, transactions};
use ae_tx::{Transaction, TransactionLeaf};
use serde_json::Value;
mod solo;

fn key(n: u8) -> AccountPublicKey {
    let mut key = [0; 32];
    key[31] = n;
    AccountPublicKey(key)
}
fn error(error: funding::Error) -> String {
    match error {
        funding::Error::TtlFunctionClause => "ttl:-1".into(),
        funding::Error::TooLowFee => "too_low_fee".into(),
        funding::Error::IllegalInteger { field, value } => format!("{field}:{value}"),
        e => panic!("unexpected error {e:?}"),
    }
}
fn expected(error: &Value) -> String {
    match error.as_str() {
        Some("function_clause") => "ttl:-1".into(),
        Some(s) => s.into(),
        None => {
            if error[0] == "badmatch" {
                return expected(&error[1][1]);
            }
            assert_eq!(error[0], "illegal_field");
            format!(
                "{}:{}",
                error[1].as_str().unwrap(),
                error[3].as_str().unwrap()
            )
        }
    }
}
#[test]
fn raw_onchain_defaults_pricing_and_signed_bytes_match_all_native_protocols() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_channel_onchain_raw.json"
    ))
    .unwrap();
    let cases = fixture["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 1536);
    let network = ae_protocol::NetworkProfile::mainnet();
    let config = transactions::Config::primitives(&network);
    for row in cases {
        let protocol =
            ae_protocol::Protocol::try_from(row["protocol"].as_u64().unwrap() as u32).unwrap();
        let initial = fixture["states"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["protocol"] == row["protocol"])
            .unwrap();
        let state = State::deserialize(
            &hex::decode(initial["bytes"].as_str().unwrap()).unwrap(),
            Default::default(),
            Default::default(),
        )
        .unwrap();
        let before = state.serialize(Default::default()).unwrap();
        let get = |field| {
            row["pricing"]
                .get(field)
                .map(|s| s.as_str().unwrap().parse().unwrap())
        };
        let options = RawOptions {
            pricing: funding::RawOptions {
                nonce: get("nonce"),
                fee: get("fee"),
                gas_price: get("gas_price"),
            },
            ttl: None,
            default_ttl: match row["ttl"].as_str().unwrap() {
                "undefined" => RawTtl::Undefined,
                "0" => RawTtl::Zero,
                s => RawTtl::Integer(s.parse().unwrap()),
            },
        };
        let context = funding::Context {
            current_height: 50.into(),
            current_protocol: protocol,
            pinned_height: 47.into(),
            pinned_protocol: protocol,
            block_hash: key(4).0,
            minimum_miner_gas_price: 2_000_000.into(),
        };
        let nonce = |account| {
            assert_eq!(account, key(1));
            assert!(options.pricing.nonce.is_none());
            assert_ne!(
                row["ttl"], "-1",
                "invalid TTL must precede account/nonce reads"
            );
            Ok(funding::NextNonce::Basic(41.into()))
        };
        let result = if row["kind"] == "mutual" {
            crate::mutual::prepare_raw(
                crate::mutual::Input {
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
                crate::mutual::Error::Funding(e) => error(e),
                crate::mutual::Error::InsufficientBalance => "insufficient_balance".into(),
                e => panic!("{e:?}"),
            })
        } else {
            let kind = if row["kind"] == "deposit" {
                crate::adjustment::Kind::Deposit
            } else {
                crate::adjustment::Kind::Withdraw
            };
            let changes = [
                kind.update(key(1), 7.into()),
                ae_tx::channels::Update::Meta {
                    data: b"onchain metadata".to_vec(),
                },
            ];
            let tx_context = Context::transaction(47, protocol);
            let execution = state::Execution {
                onchain: state.trees(),
                context: &tx_context,
                reserve: &7.into(),
                config: &config,
            };
            let (candidate, _) = state
                .make_update(&changes, key(9).0, protocol, &execution)
                .unwrap();
            let candidate = Signed::new(
                Transaction::new(TransactionLeaf::Channel(Box::new(candidate))),
                vec![],
            );
            crate::adjustment::prepare_raw(
                crate::adjustment::Input {
                    kind,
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
                crate::adjustment::Error::Funding(e) => error(e),
                e => panic!("{e:?}"),
            })
        };
        match result {
            Ok(prepared) => {
                assert_eq!(
                    hex::encode(prepared.signed.encode()),
                    row["result"]["signed"],
                    "{row}"
                );
                assert_eq!(prepared.block_hash, key(4).0);
            }
            Err(error) => assert_eq!(error, expected(&row["result"]["error"]), "{row}"),
        }
        assert_eq!(state.serialize(Default::default()).unwrap(), before);
    }
}
