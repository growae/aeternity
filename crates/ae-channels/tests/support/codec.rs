use ae_channels::codec::*;
use num_bigint::BigInt;
use serde_json::Value;
use std::collections::BTreeMap;

pub(super) fn unpack(v: &Value, pool: &[Value]) -> Value {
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

pub(super) struct Body {
    bytes: BTreeMap<String, Vec<u8>>,
    integers: BTreeMap<String, BigInt>,
    strategy: Option<MinimumDepthStrategy>,
    updates: Vec<Vec<u8>>,
}
impl Body {
    pub(super) fn new(v: &Value) -> Self {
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
                out.strategy = Some(match v["atom"].as_str().unwrap() {
                    "txfee" => MinimumDepthStrategy::TxFee,
                    "undefined" => MinimumDepthStrategy::Undefined,
                    name => MinimumDepthStrategy::Other(name.into()),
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
    pub(super) fn message(&self, kind: &str) -> Message<'_> {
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
                minimum_depth_strategy: self.strategy.clone(),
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
