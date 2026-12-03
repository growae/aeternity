use super::*;
use crate::{adjustment, force_progress, mutual, unilateral};
use ae_execution::channels::state::{Signed, State};
use ae_protocol::Protocol;
use ae_tx::{CanonicalTransaction, Transaction, channels::Update};
use ae_types::AccountPublicKey;
use serde_json::{Value, json};

struct Script<'a> {
    fault: &'a str,
    prices: &'a str,
    headers: u64,
    events: Vec<Value>,
}
impl Script<'_> {
    fn header(&mut self) -> Result<Unsigned, Value> {
        self.headers += 1;
        self.events
            .push(json!(["header", self.headers, 50 + self.headers]));
        if (self.fault == "first_header_error" && self.headers == 1)
            || (self.fault == "third_header_error" && self.headers == 3)
        {
            return Err(failure(json!("top_header_unavailable")));
        }
        Ok((50 + self.headers).into())
    }
    fn ttl(&mut self, next: Progress, operation: &str) -> Result<RawTtl, Value> {
        match next {
            Progress::Ready(value) => Ok(value),
            Progress::Height(next) => next
                .resume(&self.header()?)
                .map_err(|e| error(e, operation)),
        }
    }
    fn nonce(&mut self) -> Result<funding::NextNonce, Value> {
        self.events.push(json!("account"));
        if self.prices == "missing_account" {
            return Err(failure(json!(["badmatch", "none"])));
        }
        self.events.extend([json!("account"), json!("pool_nonce")]);
        Ok(funding::NextNonce::Basic(9.into()))
    }
}
fn key(n: u8) -> AccountPublicKey {
    let mut key = [0; 32];
    key[31] = n;
    AccountPublicKey(key)
}
fn raw(value: &Value) -> RawTtl {
    match value.as_str() {
        Some("undefined") => RawTtl::Undefined,
        None => RawTtl::Integer(value.as_i64().unwrap().into()),
        _ => panic!("invalid fixture TTL {value}"),
    }
}
fn failure(reason: Value) -> Value {
    json!({"ok":false,"class":"error","reason":reason})
}
fn error(e: funding::Error, op: &str) -> Value {
    let reason = match e {
        funding::Error::TtlFunctionClause => return failure(json!("function_clause")),
        funding::Error::IllegalInteger { field, value } => {
            let n: Value = serde_json::from_str(&value.to_string()).unwrap();
            json!(["illegal_field", field, "int", n, "int", n])
        }
        funding::Error::IllegalAtom { field, value } => {
            json!(["illegal_field", field, "int", value, "int", value])
        }
        e => panic!("unexpected failure {e:?}"),
    };
    failure(if op == "deposit" {
        json!(["badmatch", ["error", reason]])
    } else {
        reason
    })
}
fn solo(e: unilateral::Error) -> funding::Error {
    match e {
        unilateral::Error::Funding(e) => e,
        e => panic!("{e:?}"),
    }
}
fn force(e: force_progress::Error) -> funding::Error {
    match e {
        force_progress::Error::Funding(e) => e,
        e => panic!("{e:?}"),
    }
}

#[test]
fn native_ttl_origins_header_failures_and_constructor_order_match_2880_cases() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_channel_ttl_inputs.json"
    ))
    .unwrap();
    let bytes = |v: &Value| hex::decode(v.as_str().unwrap()).unwrap();
    let state = State::deserialize(
        &bytes(&fixture["state"]),
        Default::default(),
        Default::default(),
    )
    .unwrap();
    let force_state = State::deserialize(
        &bytes(&fixture["force_state"]),
        Default::default(),
        Default::default(),
    )
    .unwrap();
    let update = Update::decode(&bytes(&fixture["force_update"])).unwrap();
    let candidate = Signed::decode(&bytes(&fixture["force_candidate"])).unwrap();
    let cases = fixture["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 2880);
    for row in cases {
        let op = row["operation"].as_str().unwrap();
        let prices = row["prices"].as_str().unwrap();
        let label = format!(
            "{op}, inherited={}, explicit={}, fault={}, prices={prices}",
            row["inherited"], row["explicit"], row["fault"]
        );
        let mut script = Script {
            fault: row["fault"].as_str().unwrap(),
            prices,
            headers: 0,
            events: vec![],
        };
        let mut options = unilateral::RawOptions {
            pricing: funding::RawOptions {
                nonce: match prices {
                    "automatic_nonce" | "missing_account" => None,
                    "negative_nonce" | "negative_both" => Some((-1).into()),
                    _ => Some(8.into()),
                },
                fee: Some(if matches!(prices, "negative_fee" | "negative_both") {
                    (-1).into()
                } else {
                    100_000_000_000_000u64.into()
                }),
                gas_price: None,
            },
            ttl: (row["explicit"] != "absent").then(|| raw(&row["explicit"])),
            default_ttl: raw(&row["inherited"]),
        };
        let actual = (|| -> Result<Transaction, Value> {
            let outer = if matches!(op, "deposit" | "withdraw") {
                options.adjustment_defaults(Default::default())
            } else {
                options.defaults(Default::default())
            };
            let value = script.ttl(outer.map_err(|e| error(e, op))?, op)?;
            let mut nonces = vec![];
            if options.pricing.nonce.is_none() {
                nonces.push(script.nonce()?);
            }
            let height = script.header()?;
            script
                .events
                .extend([json!(["pin", height.to_u64().unwrap()]), json!("load")]);
            let context = funding::Context {
                current_height: height,
                current_protocol: Protocol::Salus,
                pinned_height: 47.into(),
                pinned_protocol: Protocol::Salus,
                block_hash: key(4).0,
                minimum_miner_gas_price: 2_000_000.into(),
            };
            if matches!(op, "slash" | "settle") {
                let inner =
                    adjust(&options.default_ttl, Default::default()).map_err(|e| error(e, op))?;
                script.ttl(inner, op)?;
                nonces.push(script.nonce()?);
            }
            let kind = match op {
                "close_solo" => Some(unilateral::Kind::CloseSolo),
                "snapshot_solo" => Some(unilateral::Kind::SnapshotSolo),
                "slash" => Some(unilateral::Kind::Slash),
                "settle" => Some(unilateral::Kind::Settle),
                _ => None,
            };
            let value = if let Some(kind) = kind {
                unilateral::before_final_ttl(kind, &state, [key(1), key(2)]).unwrap();
                let next = adjust(&value, Default::default()).map_err(|e| error(e, op))?;
                let value = script.ttl(next, op)?;
                if matches!(
                    kind,
                    unilateral::Kind::CloseSolo | unilateral::Kind::SnapshotSolo
                ) {
                    unilateral::before_channel_read(kind, &state).unwrap();
                    script.events.push(json!("channel"));
                }
                value
            } else {
                value
            };
            options.ttl = Some(value);
            options.default_ttl = RawTtl::Zero;
            let mut nonces = nonces.into_iter();
            let nonce = |_| nonces.next().ok_or(funding::Error::NonceUnavailable);
            if op == "force" {
                let mut progress = force_progress::preparation::start(
                    &force_progress::RawOptions {
                        nonce: options.pricing.nonce,
                        fee: options.pricing.fee,
                        ..Default::default()
                    },
                    &context,
                    key(1),
                    nonce,
                    Default::default(),
                )
                .map_err(|e| error(force(e), op))?;
                loop {
                    progress = match progress {
                        force_progress::preparation::Progress::Build(next) => {
                            // Native executes the original call against the same
                            // scripted VM top each time. Execution itself is covered
                            // by the independent force preparation fixtures.
                            script.events.extend([json!("load"), json!("channel")]);
                            next.complete(force_progress::Input {
                                channel: key(9).0,
                                account: key(1),
                                state: &force_state,
                                update: &update,
                                candidate: &candidate,
                                onchain_round: &1.into(),
                            })
                            .map_err(|e| error(force(e), op))?
                        }
                        force_progress::preparation::Progress::Price(next) => {
                            let height = script.header()?;
                            script.events.push(json!("price"));
                            script.header()?;
                            next.resume(&height, Protocol::Salus, Protocol::Salus)
                                .map_err(|e| error(force(e), op))?
                        }
                        force_progress::preparation::Progress::Complete(signed) => {
                            return Ok(signed.transaction().clone());
                        }
                    };
                }
            }
            let prepared = match op {
                "deposit" | "withdraw" => {
                    let candidate = Signed::decode(&bytes(&fixture["candidates"][op])).unwrap();
                    adjustment::prepare_raw(
                        adjustment::Input {
                            kind: if op == "deposit" {
                                adjustment::Kind::Deposit
                            } else {
                                adjustment::Kind::Withdraw
                            },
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
                        adjustment::Error::Funding(e) => error(e, op),
                        e => panic!("{e:?}"),
                    })?
                }
                "mutual" => mutual::prepare_raw(
                    mutual::Input {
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
                    mutual::Error::Funding(e) => error(e, op),
                    e => panic!("{e:?}"),
                })?,
                _ => unilateral::prepare_raw(
                    kind.unwrap(),
                    unilateral::Input {
                        channel: key(9).0,
                        account: key(1),
                        participants: [key(1), key(2)],
                        state: &state,
                        onchain_round: Some(&1.into()),
                    },
                    &options,
                    &context,
                    nonce,
                    Default::default(),
                )
                .map_err(|e| error(solo(e), op))?,
            };
            Ok(prepared.signed.transaction().clone())
        })();
        let actual = actual.map(|tx| json!({"ok":true,"ttl":tx.view().ttl().map_or(json!("max_ttl"),|n|json!(n.to_u64().unwrap())),"transaction":hex::encode(tx.encode())})).unwrap_or_else(|e|e);
        assert_eq!(actual, row["result"], "{label}");
        assert_eq!(json!(script.events), row["events"], "{label}");
    }
}
