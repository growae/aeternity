use super::*;
use crate::{force_progress, opening};
use ae_tx::channels::Update;

enum Engine {
    Plain(Progress),
    Create(CreateProgress),
    Force(force_progress::preparation::Progress),
}
struct Script<'a> {
    mode: &'a str,
    reads: u64,
    events: Vec<Value>,
}
impl Script<'_> {
    fn header(&mut self) -> Result<(u64, Protocol), Value> {
        self.reads += 1;
        let n = self.reads;
        let protocol = match self.mode {
            "roma" => 1,
            "salus" => 8,
            "upgrade" if n <= 2 => 1,
            "upgrade" => 8,
            "downgrade" if n <= 2 => 8,
            "downgrade" => 1,
            "alternating" if n % 2 == 1 => 1,
            "alternating" => 8,
            _ => 8,
        };
        self.events
            .push(json!(["pricing_header", n, 50 + n, protocol]));
        if (self.mode == "before_error" && n == 1) || (self.mode == "after_error" && n == 2) {
            return Err(json!({"ok":false,"class":"error","reason":"top_header_unavailable"}));
        }
        Ok((50 + n, Protocol::try_from(protocol).unwrap()))
    }
    fn price(&mut self) -> Result<(Unsigned, Protocol, Protocol), Value> {
        let (height, before) = self.header()?;
        self.events.push(json!("price"));
        let (_, after) = self.header()?;
        Ok((height.into(), before, after))
    }
}
fn failure(error: Error, operation: &str) -> Value {
    let reason = match error {
        Error::TooLowFee => json!("too_low_fee"),
        Error::CouldNotComputeFee => json!("could_not_compute_fee"),
        Error::IllegalInteger { field, value } => {
            let value: Value = serde_json::from_str(&value.to_string()).unwrap();
            let reason = json!(["illegal_field", field, "int", value, "int", value]);
            if operation == "deposit" {
                json!(["badmatch", ["error", reason]])
            } else {
                reason
            }
        }
        e => panic!("{e:?}"),
    };
    json!({"ok":false,"class":"error","reason":reason})
}
fn force_error(error: force_progress::Error) -> Error {
    match error {
        force_progress::Error::Funding(e) => e,
        e => panic!("{e:?}"),
    }
}
fn adjustment_error(error: adjustment::Error) -> Error {
    match error {
        adjustment::Error::Funding(e) => e,
        e => panic!("{e:?}"),
    }
}
fn mutual_error(error: mutual::Error) -> Error {
    match error {
        mutual::Error::Funding(e) => e,
        e => panic!("{e:?}"),
    }
}
fn solo_error(error: unilateral::Error) -> Error {
    match error {
        unilateral::Error::Funding(e) => e,
        e => panic!("{e:?}"),
    }
}

#[test]
fn original_current_header_changes_preserve_pricing_order_and_initial_delegate_encoding() {
    let data: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/erlang_channel_pricing_context.json"
    ))
    .unwrap();
    let decode = |v: &Value| hex::decode(v.as_str().unwrap()).unwrap();
    let state = State::deserialize(
        &decode(&data["state"]),
        Default::default(),
        Default::default(),
    )
    .unwrap();
    let force_state = State::deserialize(
        &decode(&data["force_state"]),
        Default::default(),
        Default::default(),
    )
    .unwrap();
    let cases = data["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 630);
    for row in cases {
        let operation = row["operation"].as_str().unwrap();
        let option = row["option"].as_str().unwrap();
        let pinned = Protocol::try_from(row["pinned_protocol"].as_u64().unwrap() as u32).unwrap();
        let context = Context {
            current_height: 50.into(),
            current_protocol: Protocol::Salus,
            pinned_height: 47.into(),
            pinned_protocol: pinned,
            block_hash: key(4).0,
            minimum_miner_gas_price: 0.into(),
        };
        let mut raw = RawOptions {
            nonce: Some(8.into()),
            ..Default::default()
        };
        match option {
            "preset" => {
                raw.fee = Some(100_000_000_000_000u64.into());
                raw.gas_price = Some(2_000_000.into());
            }
            "explicit_price" => raw.gas_price = Some(2_000_000.into()),
            "negative_fee" => raw.fee = Some((-1).into()),
            "low_price" => raw.gas_price = Some(1.into()),
            _ => (),
        }
        let options = unilateral::RawOptions {
            pricing: raw.clone(),
            ttl: None,
            default_ttl: Default::default(),
        };
        let price = if option == "low_price" { 1 } else { 2_000_000 };
        let force = data["force"]
            .as_array()
            .unwrap()
            .iter()
            .find(|i| i["price"] == price)
            .unwrap();
        let update = Update::decode(&decode(&force["update"])).unwrap();
        let candidate = Signed::decode(&decode(&force["candidate"])).unwrap();
        let mut script = Script {
            mode: row["mode"].as_str().unwrap(),
            reads: 0,
            events: vec![],
        };
        let actual = (|| -> Result<Transaction, Value> {
            let start = match operation {
                "create" => {
                    let negotiation = opening::Negotiation::new(
                        opening::Setup {
                            chain_hash: key(7).0,
                            minimum_depth: Default::default(),
                            terms: opening::Terms {
                                initiator: key(1).0,
                                responder: key(2).0,
                                initiator_amount: 100.into(),
                                responder_amount: 50.into(),
                                push_amount: 7.into(),
                                channel_reserve: 7.into(),
                                lock_period: 10.into(),
                            },
                        },
                        Role::Initiator,
                    )
                    .unwrap();
                    prepare_raw_with_delegate_protocol(
                        &negotiation,
                        &raw,
                        &context,
                        pinned,
                        |_| panic!("explicit nonce"),
                        Default::default(),
                    )
                    .map(Engine::Create)
                }
                "force" => force_progress::preparation::start(
                    &force_progress::RawOptions {
                        nonce: raw.nonce.clone(),
                        fee: raw.fee.clone(),
                        ttl: None,
                        default_ttl: Default::default(),
                    },
                    &context,
                    key(1),
                    |_| panic!("explicit nonce"),
                    Default::default(),
                )
                .map(Engine::Force)
                .map_err(force_error),
                "deposit" | "withdraw" => {
                    let signed = Signed::decode(&decode(&data["candidates"][operation])).unwrap();
                    adjustment::start_raw(
                        adjustment::Input {
                            kind: if operation == "deposit" {
                                adjustment::Kind::Deposit
                            } else {
                                adjustment::Kind::Withdraw
                            },
                            channel: key(9).0,
                            account: key(1),
                            amount: &7.into(),
                            candidate: &signed,
                        },
                        &options,
                        &context,
                        |_| panic!("explicit nonce"),
                        Default::default(),
                    )
                    .map(Engine::Plain)
                    .map_err(adjustment_error)
                }
                "mutual" => mutual::start_raw(
                    mutual::Input {
                        channel: key(9).0,
                        account: key(1),
                        participants: [key(1), key(2)],
                        state: &state,
                    },
                    &options,
                    &context,
                    |_| panic!("explicit nonce"),
                    Default::default(),
                )
                .map(Engine::Plain)
                .map_err(mutual_error),
                _ => unilateral::start_raw(
                    solo(operation),
                    unilateral::Input {
                        channel: key(9).0,
                        account: key(1),
                        participants: [key(1), key(2)],
                        state: &state,
                        onchain_round: Some(&1.into()),
                    },
                    &options,
                    &context,
                    |_| Ok(NextNonce::Basic(9.into())),
                    Default::default(),
                )
                .map(Engine::Plain)
                .map_err(solo_error),
            };
            let mut engine = start.map_err(|e| failure(e, operation))?;
            loop {
                let next = match engine {
                    Engine::Plain(Progress::Price(pricing)) => {
                        let (height, protocol, _) = script.price()?;
                        pricing
                            .resume_at(&0.into(), &height, protocol)
                            .map(Engine::Plain)
                    }
                    Engine::Create(CreateProgress::Price(pricing)) => {
                        let (height, protocol, _) = script.price()?;
                        pricing
                            .resume_at(&0.into(), &height, protocol)
                            .map(Engine::Create)
                    }
                    Engine::Force(force_progress::preparation::Progress::Price(pricing)) => {
                        let (height, protocol, after) = script.price()?;
                        pricing
                            .resume(&height, protocol, after)
                            .map(Engine::Force)
                            .map_err(force_error)
                    }
                    Engine::Force(force_progress::preparation::Progress::Build(build)) => {
                        // Pricing headers change independently of the fixed VM
                        // top in this capture. Repeated VM execution has its own
                        // differential fixture; reuse that candidate here.
                        build
                            .complete(force_progress::Input {
                                channel: key(9).0,
                                account: key(1),
                                state: &force_state,
                                update: &update,
                                candidate: &candidate,
                                onchain_round: &1.into(),
                            })
                            .map(Engine::Force)
                            .map_err(force_error)
                    }
                    Engine::Force(force_progress::preparation::Progress::Complete(signed)) => {
                        return Ok(signed.transaction().clone());
                    }
                    Engine::Create(CreateProgress::Complete(request)) => {
                        return Ok(request.transaction().transaction().clone());
                    }
                    Engine::Plain(Progress::Complete(tx)) => {
                        let prepared = match operation {
                            "deposit" | "withdraw" => {
                                adjustment::finish(*tx, &context, Default::default())
                                    .map_err(adjustment_error)
                            }
                            "mutual" => mutual::finish(*tx, &context, Default::default())
                                .map_err(mutual_error),
                            _ => unilateral::finish(*tx, &context, Default::default())
                                .map_err(solo_error),
                        }
                        .map_err(|e| failure(e, operation))?;
                        return Ok(prepared.signed.transaction().clone());
                    }
                };
                engine = next.map_err(|e| failure(e, operation))?;
            }
        })();
        let actual = actual
            .map(|tx| json!({"ok":true,"transaction":hex::encode(tx.encode())}))
            .unwrap_or_else(|e| e);
        let expected_events: Vec<_> = row["events"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|e| **e == "price" || (e.is_array() && e[0] == "pricing_header"))
            .cloned()
            .collect();
        assert_eq!(actual, row["result"], "{row}");
        assert_eq!(script.events, expected_events, "{row}");
    }
}
