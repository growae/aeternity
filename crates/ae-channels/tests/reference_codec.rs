use ae_channels::codec::{self, *};
use num_bigint::BigInt;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

const LIMITS: Limits = Limits {
    message_bytes: 2 * 1024 * 1024,
    updates: 200_000,
};

fn unpack(v: &Value, pool: &[Value]) -> Value {
    match v {
        Value::Object(m) if m.len() == 1 && m.contains_key("$ref") => {
            unpack(&pool[m["$ref"].as_u64().unwrap() as usize], pool)
        }
        Value::Object(m) => m
            .iter()
            .map(|(k, v)| (k.clone(), unpack(v, pool)))
            .collect(),
        Value::Array(v) => v.iter().map(|v| unpack(v, pool)).collect(),
        v => v.clone(),
    }
}

struct Body {
    bytes: BTreeMap<String, Vec<u8>>,
    integers: BTreeMap<String, BigInt>,
    strategy: Option<MinimumDepthStrategy>,
    updates: Vec<Vec<u8>>,
}
impl Body {
    fn new(v: &Value) -> Self {
        let mut out = Self {
            bytes: BTreeMap::new(),
            integers: BTreeMap::new(),
            strategy: None,
            updates: vec![],
        };
        fn visit(path: String, v: &Value, out: &mut Body) {
            if let Some(v) = v.get("bytes") {
                out.bytes
                    .insert(path, hex::decode(v.as_str().unwrap()).unwrap());
            } else if let Some(v) = v.get("integer") {
                out.integers
                    .insert(path, v.as_str().unwrap().parse().unwrap());
            } else if path == "minimum_depth_strategy" {
                out.strategy = Some(if v["atom"] == "txfee" {
                    MinimumDepthStrategy::TxFee
                } else {
                    MinimumDepthStrategy::Undefined
                });
            } else if path == "data.updates" {
                out.updates = v
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|v| hex::decode(v["bytes"].as_str().unwrap()).unwrap())
                    .collect();
            } else {
                for (k, v) in v.as_object().unwrap() {
                    visit(
                        if path.is_empty() {
                            k.clone()
                        } else {
                            format!("{path}.{k}")
                        },
                        v,
                        out,
                    );
                }
            }
        }
        visit(String::new(), v, &mut out);
        out
    }
    fn b(&self, key: &str) -> &[u8] {
        &self.bytes[key]
    }
    fn n(&self, key: &str) -> BigInt {
        self.integers[key].clone()
    }
    fn id(&self) -> &[u8] {
        self.bytes
            .get("channel_id")
            .or_else(|| self.bytes.get("temporary_channel_id"))
            .unwrap()
    }
    fn created(&self) -> Created<'_> {
        Created {
            channel_id: self.id(),
            block_hash: self.b("block_hash"),
            tx: self.b("data.tx"),
            updates: self.updates.iter().map(Vec::as_slice).collect(),
        }
    }
    fn signed(&self) -> Signed<'_> {
        Signed {
            channel_id: self.id(),
            block_hash: self.b("block_hash"),
            tx: self.b("data.tx"),
        }
    }
    fn data(&self, key: &str) -> Data<'_> {
        Data {
            channel_id: self.id(),
            data: self.b(key),
        }
    }
    fn rejected(&self) -> Rejected<'_> {
        Rejected {
            channel_id: self.id(),
            round: self.n("round"),
            error_code: self.n("error_code"),
        }
    }
    fn message(&self, kind: &str) -> Message<'_> {
        match kind {
            "channel_open" => Message::ChannelOpen(Open {
                chain_hash: self.b("chain_hash"),
                temporary_channel_id: self.b("temporary_channel_id"),
                lock_period: self.n("lock_period"),
                push_amount: self.n("push_amount"),
                initiator_amount: self.n("initiator_amount"),
                responder_amount: self.n("responder_amount"),
                channel_reserve: self.n("channel_reserve"),
                initiator: self.b("initiator"),
                responder: self.b("responder"),
            }),
            "channel_accept" => Message::ChannelAccept(Accept {
                chain_hash: self.b("chain_hash"),
                temporary_channel_id: self.b("temporary_channel_id"),
                minimum_depth: self.n("minimum_depth"),
                minimum_depth_strategy: self.strategy,
                initiator_amount: self.n("initiator_amount"),
                responder_amount: self.n("responder_amount"),
                channel_reserve: self.n("channel_reserve"),
                initiator: self.b("initiator"),
                responder: self.b("responder"),
            }),
            "channel_reestablish" => Message::ChannelReestablish(Reestablish {
                chain_hash: self.b("chain_hash"),
                channel_id: self.id(),
                tx: self.b("data.tx"),
            }),
            "channel_reest_ack" => Message::ChannelReestablishAck(Reestablish {
                chain_hash: self.b("chain_hash"),
                channel_id: self.id(),
                tx: self.b("data.tx"),
            }),
            "funding_created" => Message::FundingCreated(self.created()),
            "funding_signed" => Message::FundingSigned(self.signed()),
            "funding_locked" => Message::FundingLocked {
                temporary_channel_id: self.b("temporary_channel_id"),
                channel_id: self.b("channel_id"),
            },
            "update" => Message::Update(self.created()),
            "update_ack" => Message::UpdateAck(self.data("data.tx")),
            "update_error" => Message::UpdateError(self.rejected()),
            "deposit_created" => Message::DepositCreated(self.created()),
            "deposit_signed" => Message::DepositSigned(self.signed()),
            "deposit_locked" => Message::DepositLocked(self.data("data.tx_hash")),
            "deposit_error" => Message::DepositError(self.rejected()),
            "withdraw_created" => Message::WithdrawCreated(self.created()),
            "withdraw_signed" => Message::WithdrawSigned(self.signed()),
            "withdraw_locked" => Message::WithdrawLocked(self.data("data.tx_hash")),
            "withdraw_error" => Message::WithdrawError(self.rejected()),
            "leave" => Message::Leave {
                channel_id: self.id(),
            },
            "leave_ack" => Message::LeaveAck {
                channel_id: self.id(),
            },
            "inband_msg" => Message::Inband {
                channel_id: self.id(),
                from: self.b("from"),
                to: self.b("to"),
                info: self.b("info"),
            },
            "error" => Message::Error(self.data("data")),
            "shutdown" => Message::Shutdown(self.signed()),
            "shutdown_ack" => Message::ShutdownAck(self.signed()),
            "shutdown_error" => Message::ShutdownError(self.rejected()),
            _ => panic!("unknown native kind {kind}"),
        }
    }
}

fn check_encode(m: &Message<'_>, native: &Value, label: &str) {
    if let Some(bytes) = native.get("ok") {
        let expected = hex::decode(bytes.as_str().unwrap()).unwrap();
        assert_eq!(m.encoded_len(LIMITS).unwrap(), expected.len(), "{label}");
        assert_eq!(m.encode(LIMITS).unwrap(), expected, "{label}");
    } else {
        let expected = if native["reason"] == "max_length_exceeded" {
            match native["field"].as_str().unwrap() {
                "from" => Error::InbandFromTooLong,
                "to" => Error::InbandToTooLong,
                "msg" => Error::InbandMessageTooLong,
                _ => panic!("unknown native error"),
            }
        } else {
            assert_eq!(native["reason"], "badarg", "{label}");
            Error::IdentifierTooShort
        };
        assert_eq!(m.encoded_len(LIMITS), Err(expected), "{label}");
        assert_eq!(m.encode(LIMITS), Err(expected), "{label}");
    }
}

fn check_decode(bytes: &[u8], native: &Value, label: &str) {
    if let Some(expected) = native.get("ok") {
        let body = Body::new(&expected["message"]);
        let m = codec::decode(bytes, LIMITS).unwrap_or_else(|e| panic!("{label}: {e:?}"));
        assert_eq!(
            m,
            body.message(expected["kind"].as_str().unwrap()),
            "{label}"
        );
        check_encode(&m, &native["reencoded"], label);
    } else {
        assert!(
            matches!(
                native["reason"].as_str(),
                Some("function_clause" | "badmatch")
            ),
            "{label}: {native}"
        );
        assert_eq!(
            codec::decode(bytes, LIMITS),
            Err(Error::Malformed),
            "{label}"
        );
    }
}

#[test]
fn all_native_peer_messages_encoding_decoding_and_canonicalization() {
    let packed: Value =
        serde_json::from_str(include_str!("fixtures/erlang_channel_codec.json")).unwrap();
    let f = unpack(&packed["root"], packed["values"].as_array().unwrap());
    let inputs = &f["inputs"];
    let native = &f["native"];
    assert_eq!(native["max_inband_msg_size"], MAX_INBAND_MESSAGE);
    let enc = inputs["encodings"].as_array().unwrap();
    let results = native["encodings"].as_array().unwrap();
    assert_eq!(enc.len(), 298);
    assert_eq!(enc.len(), results.len());
    assert_eq!(
        enc.iter()
            .map(|r| r["kind"].as_str().unwrap())
            .collect::<BTreeSet<_>>()
            .len(),
        25
    );
    for (i, (row, result)) in enc.iter().zip(results).enumerate() {
        let body = Body::new(&row["message"]);
        let m = body.message(row["kind"].as_str().unwrap());
        assert_eq!(m.name(), row["kind"].as_str().unwrap());
        let label = format!("encoding {i} {}", row["kind"]);
        check_encode(&m, result, &label);
        if let Some(bytes) = result.get("ok") {
            check_decode(
                &hex::decode(bytes.as_str().unwrap()).unwrap(),
                &result["decoded"],
                &label,
            );
        }
    }
    let dec = inputs["decodings"].as_array().unwrap();
    let decoded = native["decodings"].as_array().unwrap();
    assert_eq!(dec.len(), 4716);
    assert_eq!(dec.len(), decoded.len());
    for (i, (recipe, result)) in dec.iter().zip(decoded).enumerate() {
        let bytes = if let Some(raw) = recipe.get("raw") {
            hex::decode(raw.as_str().unwrap()).unwrap()
        } else {
            let mut bytes = hex::decode(
                results[recipe["base"].as_u64().unwrap() as usize]["ok"]
                    .as_str()
                    .unwrap(),
            )
            .unwrap();
            if let Some(take) = recipe.get("take") {
                bytes.truncate(take.as_u64().unwrap() as usize);
            }
            if let Some(patch) = recipe.get("patch") {
                bytes[patch[0].as_u64().unwrap() as usize] = patch[1].as_u64().unwrap() as u8;
            }
            if let Some(append) = recipe.get("append") {
                bytes.extend(hex::decode(append.as_str().unwrap()).unwrap());
            }
            bytes
        };
        check_decode(&bytes, result, &format!("decoding {i}"));
    }
    println!(
        "{} native encoding inputs; {} native decode inputs; all 25 message kinds",
        enc.len(),
        dec.len()
    );
}

#[test]
fn resource_bounds_are_separate_from_wire_validity_and_payloads_stay_borrowed() {
    let id = [3; 32];
    let payload = vec![7; 65_535];
    let m = Message::Update(Created {
        channel_id: &id,
        block_hash: &id,
        tx: &payload,
        updates: vec![&[], &payload],
    });
    let encoded = m.encode(LIMITS).unwrap();
    let exact = Limits {
        message_bytes: encoded.len(),
        updates: 2,
    };
    assert_eq!(m.encoded_len(exact), Ok(encoded.len()));
    for limit in [
        Limits {
            message_bytes: encoded.len() - 1,
            ..exact
        },
        Limits {
            updates: 1,
            ..exact
        },
    ] {
        assert_eq!(m.encode(limit), Err(Error::ResourceLimit));
        assert_eq!(codec::decode(&encoded, limit), Err(Error::ResourceLimit));
    }
    let Message::Update(decoded) = codec::decode(&encoded, exact).unwrap() else {
        panic!("update")
    };
    assert_eq!(decoded.tx, payload);
    assert_eq!(decoded.updates, vec![&[][..], payload.as_slice()]);
    let start = encoded.as_ptr() as usize;
    let end = start + encoded.len();
    for b in [decoded.tx, decoded.updates[1]] {
        assert!((start..end).contains(&(b.as_ptr() as usize)));
    }
    let mut many = vec![8];
    many.extend_from_slice(&id);
    many.extend_from_slice(&id);
    many.extend(std::iter::repeat_n(0, 2 * (16_385 + 1)));
    assert_eq!(
        codec::decode(&many, Limits::default()),
        Err(Error::ResourceLimit)
    );
    assert!(codec::decode(&many, LIMITS).is_ok());
}

#[test]
fn enormous_integer_prefix_work_is_bounded_and_decoder_only_inband_range_is_preserved() {
    let id = [3; 32];
    let m = Message::UpdateError(Rejected {
        channel_id: &id,
        round: (BigInt::from(1) << 1_000_000usize) + 0x1020304u32,
        error_code: -BigInt::from(257u32),
    });
    let bytes = m.encode(Limits::default()).unwrap();
    assert_eq!(&bytes[33..], &[1, 2, 3, 4, 254, 255]);
    let mut wire = vec![96];
    wire.extend_from_slice(&id);
    wire.extend_from_slice(&id);
    wire.extend_from_slice(&id);
    wire.extend_from_slice(&65535u16.to_be_bytes());
    wire.resize(wire.len() + 65535, 9);
    let m = codec::decode(&wire, Limits::default()).unwrap();
    assert_eq!(
        m.encode(Limits::default()),
        Err(Error::InbandMessageTooLong)
    );
}
