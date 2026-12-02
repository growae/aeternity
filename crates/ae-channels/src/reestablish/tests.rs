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
    type Channel = ();
    fn genesis(&mut self) -> Result<[u8; 32], ()> {
        self.trace.push("genesis");
        Ok([0; 32])
    }
    fn channel(&mut self, _: [u8; 32]) -> Result<Option<()>, ()> {
        self.trace.push("channel");
        Ok(self.present.then_some(()))
    }
    fn authenticate(&mut self, _: [u8; 32], _: &(), _: &Signed) -> Result<bool, ()> {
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
                    if group != "incoming" {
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
                Err(Error::NativeException) => {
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
