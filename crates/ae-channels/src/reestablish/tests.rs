use super::*;
use crate::opening::Strategy;
use ae_types::Unsigned;
use serde_json::Value;
struct Reference {
    present: bool,
    location: Location,
    trace: Vec<&'static str>,
}
impl Context for Reference {
    type Error = ();
    type Channel = [u8; 32];
    fn genesis(&mut self) -> Result<[u8; 32], ()> {
        self.trace.push("genesis");
        Ok([0; 32])
    }
    fn channel(&mut self, id: [u8; 32]) -> Result<Option<Self::Channel>, ()> {
        self.trace.push("channel");
        Ok(self.present.then_some(id))
    }
    fn authenticate(&mut self, _: [u8; 32], _: &Self::Channel, _: &Signed) -> Result<bool, ()> {
        self.trace.extend(["authentication", "channel"]);
        Ok(false)
    }
    fn location(&mut self, _: Hash256) -> Result<Location, ()> {
        self.trace.push("location");
        Ok(self.location)
    }
}
fn key(n: u64) -> [u8; 32] {
    let mut out = [0; 32];
    out[24..].copy_from_slice(&n.to_be_bytes());
    out
}
fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../tests/fixtures/erlang_channel_reestablish.json"
    ))
    .unwrap()
}
#[test]
fn original_reestablish_validation_order_errors_and_depth_defaults_match() {
    let data = fixture();
    let state = State::deserialize(
        &hex::decode(data["state"].as_str().unwrap()).unwrap(),
        Default::default(),
        Default::default(),
    )
    .unwrap();
    for group in ["incoming", "ack", "depth"] {
        let rows = data[group].as_array().unwrap();
        assert_eq!(
            rows.len(),
            match group {
                "incoming" => 48,
                "ack" => 192,
                _ => 4,
            }
        );
        for row in rows {
            let mut context = Reference {
                present: row["present"].as_bool().unwrap(),
                location: match row["location"].as_str().unwrap() {
                    "block" => Location::Confirmed,
                    "mempool" => Location::Pool,
                    _ => Location::Missing,
                },
                trace: vec![],
            };
            let chain = key(row["chain"].as_u64().unwrap());
            let channel = key(row["channel"].as_u64().unwrap());
            let raw = hex::decode(row["tx"].as_str().unwrap()).unwrap();
            let message = Message {
                chain: &chain,
                channel: &channel,
                transaction: &raw,
            };
            let result = if group == "incoming" {
                incoming(&mut context, message, &state, Default::default())
            } else {
                let preference = match row["depth"].as_str().unwrap() {
                    "none" => Preference::default(),
                    "depth" => Preference {
                        value: Some(17.into()),
                        strategy: None,
                    },
                    "strategy" => Preference {
                        strategy: Some(Strategy::Plain),
                        value: None,
                    },
                    _ => Preference {
                        strategy: Some(Strategy::Plain),
                        value: Some(7.into()),
                    },
                };
                acknowledgement(
                    &mut context,
                    message,
                    key(9),
                    &state,
                    &preference,
                    Default::default(),
                )
            };
            let expected = &row["result"];
            match result {
                Ok(checked) => {
                    assert_eq!(expected["ok"], true, "{row}");
                    if group == "incoming" {
                        // The retained callback accepts the same latest signed
                        // state with two different existing lookup IDs.
                        assert_eq!(expected["channel"], hex::encode(checked.channel), "{row}");
                    } else {
                        let depth = checked.minimum_depth.unwrap();
                        assert_eq!(depth.value, expected["depth"].as_u64().unwrap().into());
                        assert_eq!(
                            if depth.strategy == Strategy::Plain {
                                "plain"
                            } else {
                                "txfee"
                            },
                            expected["strategy"].as_str().unwrap()
                        );
                    }
                }
                Err(Error::Native(reason)) => assert_eq!(expected["error"], reason, "{row}"),
                Err(Error::Decode(_)) => {
                    assert_eq!(expected["exception"], "error");
                    assert_eq!(expected["reason"], "trailing");
                }
                Err(Error::NativeException | Error::StateException(_)) => {
                    panic!("unexpected exception: {row}")
                }
                Err(Error::MissingChannel) => {
                    assert!(!context.present);
                    assert_eq!(expected["exception"], "error");
                    assert_eq!(expected["reason"], "badmatch");
                }
                Err(Error::Backend(())) => panic!("unexpected backend error"),
            }
            assert_eq!(
                serde_json::to_value(&context.trace).unwrap(),
                row["trace"],
                "{row}"
            );
        }
    }
}
#[test]
fn original_restart_history_staleness_differs_from_live_force_progress() {
    let data = fixture();
    let rows = data["malicious"].as_array().unwrap();
    assert_eq!(rows.len(), 15);
    for row in rows {
        let round = Unsigned::from_field_bytes(
            &num_bigint::BigUint::parse_bytes(row["round"].as_str().unwrap().as_bytes(), 10)
                .unwrap()
                .to_bytes_be(),
        )
        .unwrap();
        let kind = match row["kind"].as_str().unwrap() {
            "close" => TransactionKind::ChannelCloseSolo,
            "force" => TransactionKind::ChannelForceProgress,
            _ => TransactionKind::ChannelDeposit,
        };
        assert_eq!(
            malicious(kind, &round, &1.into()),
            row["malicious"].as_bool().unwrap()
        );
    }
}

#[test]
fn closing_ga_reestablishment_checks_current_state_and_force_progress_location() {
    let data: Value = serde_json::from_str(include_str!(
        "../../../ae-execution/tests/fixtures/erlang_channel_ga_closing_force.json"
    ))
    .unwrap();
    let cases = data["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 8);
    for row in cases {
        let mut context = Reference {
            present: true,
            location: Location::Confirmed,
            trace: vec![],
        };
        let mut previous: Option<Vec<u8>> = None;
        // Round two is a doubly authorized off-chain contract update. The
        // next two rounds are single-owner force-progress transactions.
        for (index, step) in [&row["create"], &row["steps"][1], &row["steps"][2]]
            .into_iter()
            .enumerate()
        {
            let state = State::deserialize(
                &hex::decode(step["state"]["bytes"].as_str().unwrap()).unwrap(),
                Default::default(),
                Default::default(),
            )
            .unwrap();
            let (round, signed) = state.latest_signed().unwrap();
            assert_eq!(round, Unsigned::from(index as u64 + 2));
            assert_eq!(offchain(signed), index == 0);
            assert_eq!(
                signed.transaction().layers().len(),
                if index == 0 { 2 } else { 1 }
            );
            let channel = ae_execution::channels::channel_key(signed).unwrap();
            let raw = signed.encode();
            let captured = if index == 0 {
                &step["signed"]
            } else {
                &step["signed"][1]
            };
            assert_eq!(hex::encode(&raw), captured.as_str().unwrap());
            let message = || Message {
                chain: &[0; 32],
                channel: &channel,
                transaction: &raw,
            };
            context.trace.clear();
            let accepted = incoming(&mut context, message(), &state, Default::default()).unwrap();
            assert_eq!(accepted.channel, channel);
            assert_eq!(context.trace, ["genesis", "channel"]);
            if let Some(older) = &previous {
                context.trace.clear();
                assert!(matches!(
                    incoming(
                        &mut context,
                        Message {
                            transaction: older,
                            ..message()
                        },
                        &state,
                        Default::default()
                    ),
                    Err(Error::Native("not_latest_state"))
                ));
                assert_eq!(context.trace, ["genesis", "channel"]);
                for (location, rejection) in [
                    (Location::Pool, Some("on_chain_transaction_in_mempool")),
                    (Location::Missing, Some("on_chain_transaction_rejected")),
                    (Location::Confirmed, None),
                ] {
                    context.trace.clear();
                    context.location = location;
                    let result = acknowledgement(
                        &mut context,
                        message(),
                        channel,
                        &state,
                        &Preference::default(),
                        Default::default(),
                    );
                    if let Some(reason) = rejection {
                        assert!(matches!(result, Err(Error::Native(e)) if e == reason));
                    } else {
                        assert_eq!(result.unwrap().channel, channel);
                    }
                    assert_eq!(context.trace, ["genesis", "channel", "location"]);
                }
            }
            previous = Some(raw);
        }
    }
}

#[test]
fn acknowledgement_with_no_local_signed_transaction_raises_after_location() {
    use ae_execution::channels::state::Initial;
    use ae_types::AccountPublicKey;
    let data = fixture();
    let row = data["ack"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| {
            row["trace"] == serde_json::json!(["genesis", "channel", "location"])
                && row["location"] == "block"
        })
        .unwrap();
    let tx = hex::decode(row["tx"].as_str().unwrap()).unwrap();
    let mut context = Reference {
        present: true,
        location: Location::Confirmed,
        trace: vec![],
    };
    let initial = State::new(&Initial {
        initiator: AccountPublicKey(key(1)),
        responder: AccountPublicKey(key(2)),
        initiator_amount: 10.into(),
        responder_amount: 10.into(),
        push_amount: 0.into(),
    })
    .unwrap();
    let check = acknowledgement(
        &mut context,
        Message {
            chain: &key(0),
            channel: &key(9),
            transaction: &tx,
        },
        key(9),
        &initial,
        &Preference::default(),
        Default::default(),
    );
    assert!(matches!(check, Err(Error::StateException("no_tx"))));
    assert_eq!(context.trace, ["genesis", "channel", "location"]);
}
