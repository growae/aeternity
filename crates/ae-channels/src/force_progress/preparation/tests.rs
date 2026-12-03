use super::*;
use ae_execution::{Context, contracts, transactions};
use ae_tx::CanonicalTransaction;
use serde_json::{Value, json};
mod vm;

fn key(n: u8) -> AccountPublicKey {
    let mut bytes = [0; 32];
    bytes[31] = n;
    AccountPublicKey(bytes)
}
fn failure(reason: Value) -> Value {
    json!({"ok":false,"class":"error","reason":reason})
}
fn error(error: Error) -> Value {
    match error {
        Error::Funding(funding::Error::IllegalInteger { field, value }) => {
            let n: i64 = value.try_into().unwrap();
            failure(json!(["illegal_field", field, "int", n, "int", n]))
        }
        Error::Funding(funding::Error::TooLowFee) => failure(json!("too_low_fee")),
        e => panic!("unexpected constructor failure {e:?}"),
    }
}

#[test]
fn original_force_preparation_reexecutes_each_candidate_before_channel_and_price_reads() {
    let data: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_channel_force_inputs.json"
    ))
    .unwrap();
    assert_eq!(data["cases"].as_array().unwrap().len(), 448);
    let mut compared = 0;
    for row in data["cases"].as_array().unwrap() {
        // The async nonce helper and pin adapters have separate tests. Here
        // start after successful nonce/pin capture and exercise every Build.
        if !matches!(row["account"].as_str().unwrap(), "basic" | "ga")
            || matches!(row["fault"].as_str().unwrap(), "pin_error" | "load_error")
        {
            continue;
        }
        compared += 1;
        let option = row["option"].as_str().unwrap();
        let fault = row["fault"].as_str().unwrap();
        let price = if option == "low_price" { 1 } else { 2_000_000 };
        let input = data["inputs"]
            .as_array()
            .unwrap()
            .iter()
            .find(|i| i["protocol"] == row["protocol"] && i["price"] == price)
            .unwrap();
        let decode = |field| hex::decode(input[field].as_str().unwrap()).unwrap();
        let state =
            State::deserialize(&decode("state"), Default::default(), Default::default()).unwrap();
        let before = state.serialize(Default::default()).unwrap();
        let mut update = Update::decode(&decode("update")).unwrap();
        if option == "missing_contract" {
            let Update::CallContract { contract, .. } = &mut update else {
                panic!("call fixture")
            };
            *contract = key(123).0;
        }
        let protocol = Protocol::try_from(row["protocol"].as_u64().unwrap() as u32).unwrap();
        let context = funding::Context {
            current_height: 50.into(),
            pinned_height: 50.into(),
            current_protocol: protocol,
            pinned_protocol: protocol,
            block_hash: key(4).0,
            minimum_miner_gas_price: 2_000_000.into(),
        };
        let mut options = RawOptions::default();
        match option {
            "preset" => options.fee = Some(100_000_000_000_000u64.into()),
            "negative_fee" => options.fee = Some((-1).into()),
            "negative_nonce" => options.nonce = Some((-1).into()),
            "negative_both" => {
                options.fee = Some((-1).into());
                options.nonce = Some((-1).into());
            }
            "explicit_nonce" => options.nonce = Some(8.into()),
            _ => (),
        }
        let mut progress = start(
            &options,
            &context,
            key(1),
            |_| {
                assert!(options.nonce.is_none());
                Ok(if row["account"] == "ga" {
                    funding::NextNonce::Generalized
                } else {
                    funding::NextNonce::Basic(9.into())
                })
            },
            Default::default(),
        )
        .unwrap();
        let mut events = vec![];
        let mut loads = 1;
        let mut channels = 0;
        let result = loop {
            progress = match progress {
                Progress::Build(build) => {
                    loads += 1;
                    events.push(json!(["load", loads]));
                    if fault == "second_build_error" && loads == 3 {
                        break failure(json!("state_garbage_collected"));
                    }
                    let candidate = match vm::execute(&state, &update, protocol) {
                        Ok(candidate) => candidate,
                        Err(state::Error::Execution(error)) => {
                            let transactions::Error::Contract(error) = *error else {
                                panic!("{error:?}")
                            };
                            let contracts::Error::NativeException(exception) = *error else {
                                panic!("{error:?}")
                            };
                            use ae_vm_fate::native::{Class, Term};
                            assert_eq!(exception.class, Class::Error);
                            assert_eq!(
                                exception.reason,
                                Term::tagged(
                                    "not_present",
                                    vec![Term::Binary(key(123).0.to_vec())]
                                )
                            );
                            break failure(json!(["not_present", {"hex":hex::encode(key(123).0)}]));
                        }
                        Err(e) => panic!("{e:?}"),
                    };
                    assert_eq!(candidate.encode(), decode("candidate"));
                    channels += 1;
                    events.push(json!(["channel", channels]));
                    if fault == "channel_error"
                        || (fault == "second_channel_error" && channels == 2)
                    {
                        break failure(json!(["badmatch", ["error", "not_found"]]));
                    }
                    match build.complete(Input {
                        channel: key(9).0,
                        account: key(1),
                        state: &state,
                        update: &update,
                        candidate: &candidate,
                        onchain_round: &2.into(),
                    }) {
                        Ok(next) => next,
                        Err(e) => break error(e),
                    }
                }
                Progress::Price(price) => {
                    events.push(json!("price"));
                    if fault == "price_error" {
                        break failure(json!("pool_price_unavailable"));
                    }
                    match price.resume(&50.into(), protocol, protocol) {
                        Ok(next) => next,
                        Err(e) => break error(e),
                    }
                }
                Progress::Complete(signed) => {
                    break json!({"ok":true,"transaction":hex::encode(signed.transaction().encode()),"update":hex::encode(update.encode()),"hash":hex::encode(context.block_hash)});
                }
            };
        };
        let expected_events: Vec<_> = row["events"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|e| **e == "price" || (e.is_array() && **e != json!(["load", 1])))
            .cloned()
            .collect();
        assert_eq!(result, row["result"], "{row}");
        assert_eq!(events, expected_events, "{row}");
        assert_eq!(state.serialize(Default::default()).unwrap(), before);
    }
    assert_eq!(compared, 160);
}
