// aesc_fsm:mk_force_progress_tx/create_with_minimum_fee, fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use crate::{funding, unilateral::Ttl};
use ae_execution::channels::state::{self, Signed, State};
use ae_tx::{
    ChannelTransaction, Transaction, TransactionLeaf,
    channels::{OffchainTrees, Operation, Update},
};
use ae_types::{AccountPublicKey, Unsigned};
use num_bigint::{BigInt, Sign};

#[derive(Clone, Debug, Default)]
pub struct Options {
    pub nonce: Option<Unsigned>,
    pub fee: Option<Unsigned>,
    // Native accepts/defaults this option but mk_force_progress_tx omits it.
    pub ttl: Ttl,
}
#[derive(Clone, Debug, Default)]
pub struct RawOptions {
    pub nonce: Option<BigInt>,
    pub fee: Option<BigInt>,
    pub ttl: Option<crate::unilateral::RawTtl>,
    pub default_ttl: crate::unilateral::RawTtl,
}
impl From<&Options> for RawOptions {
    fn from(options: &Options) -> Self {
        Self {
            nonce: options.nonce.as_ref().map(number),
            fee: options.fee.as_ref().map(number),
            ttl: Some((&options.ttl).into()),
            default_ttl: Default::default(),
        }
    }
}
impl RawOptions {
    pub fn bounded(&self) -> bool {
        [self.nonce.as_ref(), self.fee.as_ref()]
            .into_iter()
            .flatten()
            .all(|n| n.bits() <= 32768)
            && self
                .ttl
                .as_ref()
                .is_none_or(crate::unilateral::RawTtl::bounded)
            && self.default_ttl.bounded()
    }
    pub fn defaults(
        &self,
        limits: funding::Limits,
    ) -> Result<crate::unilateral::ttl::Progress, funding::Error> {
        crate::unilateral::ttl::defaults(
            self.ttl.as_ref().unwrap_or(&self.default_ttl),
            self.ttl.as_ref(),
            limits,
        )
    }
}

pub fn command(state: crate::updates::flow::State) -> crate::updates::flow::LocalUpdate {
    use crate::updates::flow::{LocalUpdate, State};
    match state {
        State::Open | State::Closing => LocalUpdate::Begin,
        State::SigningTransfer
        | State::SigningContract
        | State::SigningAck
        | State::SigningSolo(_)
        | State::SigningAdjustment(_, _)
        | State::SigningShutdown
        | State::SigningShutdownAck
        | State::AwaitingAck
        | State::AwaitingLeaveAck
        | State::AdjustmentDepth(_)
        | State::MutualClosing => LocalUpdate::Postpone,
        _ => LocalUpdate::UnknownRequest,
    }
}
#[derive(Debug)]
pub enum Error {
    NotContractCall,
    ConflictingAccounts,
    Candidate,
    State(Box<state::Error>),
    Funding(funding::Error),
}
impl From<funding::Error> for Error {
    fn from(e: funding::Error) -> Self {
        Self::Funding(e)
    }
}
pub fn call(update: &Update, account: AccountPublicKey) -> Result<&Unsigned, Error> {
    match update {
        Update::CallContract {
            caller, gas_price, ..
        } if *caller == account => Ok(gas_price),
        Update::CallContract { .. } => Err(Error::ConflictingAccounts),
        _ => Err(Error::NotContractCall),
    }
}
#[derive(Clone, Copy)]
pub struct Input<'a> {
    pub channel: [u8; 32],
    pub account: AccountPublicKey,
    pub state: &'a State,
    pub update: &'a Update,
    // Executed against current top, independently of the selected signing pin.
    pub candidate: &'a Signed,
    pub onchain_round: &'a Unsigned,
}
fn number(n: &Unsigned) -> BigInt {
    BigInt::from_bytes_be(Sign::Plus, n.as_bytes())
}
pub fn prepare(
    input: Input<'_>,
    options: &Options,
    context: &funding::Context,
    next_nonce: impl FnOnce(AccountPublicKey) -> Result<funding::NextNonce, funding::Error>,
    limits: funding::Limits,
) -> Result<Signed, Error> {
    prepare_raw(input, &options.into(), context, next_nonce, limits)
}
pub fn prepare_raw(
    input: Input<'_>,
    options: &RawOptions,
    context: &funding::Context,
    next_nonce: impl FnOnce(AccountPublicKey) -> Result<funding::NextNonce, funding::Error>,
    limits: funding::Limits,
) -> Result<Signed, Error> {
    crate::unilateral::ttl::resolve(options.defaults(limits)?, &context.current_height)?;
    limits.check(call(input.update, input.account)?)?;
    let mut progress = preparation::start(options, context, input.account, next_nonce, limits)?;
    loop {
        progress = match progress {
            preparation::Progress::Build(build) => build.complete(input)?,
            preparation::Progress::Price(price) => price.resume(
                &context.current_height,
                context.current_protocol,
                context.current_protocol,
            )?,
            preparation::Progress::Complete(signed) => return Ok(*signed),
        };
    }
}
pub mod preparation;
fn construct(
    input: Input<'_>,
    nonce: &BigInt,
    fee: &BigInt,
    limits: funding::Limits,
) -> Result<(Transaction, Unsigned), Error> {
    let gas_price = call(input.update, input.account)?;
    limits.check(gas_price)?;
    funding::raw::check(nonce, limits)?;
    let (last_round, latest) = input
        .state
        .latest_signed()
        .map_err(|e| Error::State(Box::new(e)))?;
    let TransactionLeaf::Channel(tx) = input.candidate.transaction().leaf() else {
        return Err(Error::Candidate);
    };
    let Operation::Offchain {
        channel,
        state_hash,
        ..
    } = tx.operation()
    else {
        return Err(Error::Candidate);
    };
    let round = tx.nonce();
    if channel != &input.channel || *round != last_round.add(&1.into()) {
        return Err(Error::Candidate);
    }
    let payload = if last_round == *input.onchain_round {
        vec![]
    } else {
        latest.encode()
    };
    let trees = input
        .state
        .trees()
        .serialize_to_binary(Default::default())
        .map_err(|e| Error::State(Box::new(state::Error::Transport(e))))?;
    if trees.len() > limits.transaction_bytes {
        return Err(funding::Error::Capacity.into());
    }
    let operation = Operation::ForceProgress {
        channel: input.channel,
        from: input.account,
        payload,
        round: round.clone(),
        update: input.update.clone(),
        state_hash: state_hash.clone(),
        trees: OffchainTrees::decode(&trees, Default::default())
            .map_err(funding::Error::Transaction)?,
    };
    funding::raw::check(fee, limits)?;
    let fee = funding::raw::unsigned(fee, "fee")?;
    let nonce = funding::raw::unsigned(nonce, "nonce")?;
    let tx = ChannelTransaction::new(operation, nonce, fee, 0.into(), Default::default())
        .map_err(funding::Error::Transaction)?;
    if tx.wire_size() > limits.transaction_bytes {
        return Err(funding::Error::Capacity.into());
    }
    Ok((
        Transaction::new(TransactionLeaf::Channel(Box::new(tx))),
        gas_price.clone(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn original_force_command_admission_preserves_busy_and_funding_phases() {
        use crate::{
            adjustment::Kind,
            client::early,
            signing::Tag,
            updates::flow::{LocalUpdate, State},
        };
        let data: serde_json::Value = serde_json::from_str(include_str!(
            "../tests/fixtures/erlang_channel_force_frontend.json"
        ))
        .unwrap();
        let rows = data["cases"].as_array().unwrap();
        assert_eq!(rows.len(), 270);
        let live = [
            State::Open,
            State::Closing,
            State::AwaitingLeaveAck,
            State::SigningTransfer,
            State::SigningContract,
            State::SigningAck,
            State::SigningSolo(Tag::ForceProgress),
            State::SigningAdjustment(Kind::Deposit, false),
            State::SigningAdjustment(Kind::Withdraw, true),
            State::SigningShutdown,
            State::SigningShutdownAck,
            State::AwaitingAck,
            State::AdjustmentDepth(Kind::Deposit),
            State::AdjustmentDepth(Kind::Withdraw),
            State::AdjustmentHalf(Kind::Deposit),
            State::AdjustmentHalf(Kind::Withdraw),
            State::AdjustmentLocked(Kind::Deposit),
            State::AdjustmentLocked(Kind::Withdraw),
            State::MutualClosing,
            State::MutualClosed,
            State::Closed,
        ];
        for row in rows {
            let phase = row["phase"].as_str().unwrap();
            let result = &row["result"];
            for state in live.into_iter().filter(|s| s.name() == phase) {
                match command(state) {
                    LocalUpdate::Begin => {
                        assert_eq!(result["postpone"], false);
                        if row["option"] == "valid" {
                            assert_eq!(result["next"], "awaiting_signature");
                            assert_eq!(
                                row["messages"],
                                serde_json::json!([{"reply":"ok"},{"report":"force_progress_tx"}])
                            );
                        }
                    }
                    LocalUpdate::Postpone => {
                        assert_eq!(result["postpone"], true);
                        assert_eq!(result["replies"], serde_json::json!([]));
                        assert_eq!(row["nonce_reads"], 0);
                    }
                    LocalUpdate::UnknownRequest => assert_eq!(
                        result["replies"],
                        serde_json::json!([["error", "unknown_request"]])
                    ),
                    LocalUpdate::Conflict => panic!("force-progress never races with an update"),
                }
            }
            if let Some(state) = early::State::from_name(phase) {
                match early::call(state, early::Call::Transition) {
                    early::Action::Postpone => assert_eq!(result["postpone"], true),
                    early::Action::Error(reason) => {
                        assert_eq!(result["replies"], serde_json::json!([["error", reason]]))
                    }
                    _ => panic!(),
                }
            }
            assert_eq!(result["ledger_same"], true);
        }
    }
    #[test]
    fn original_force_builders_match_both_vms_rounds_fees_nonce_and_omitted_ttl() {
        let data: serde_json::Value = serde_json::from_str(include_str!(
            "../tests/fixtures/erlang_channel_force_command.json"
        ))
        .unwrap();
        let cases = data["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 210);
        use crate::{
            noise::Role,
            signing::Tag,
            updates::flow::{
                LocalUpdate, PeerUpdate, State as Flow, Timeout, signing_error_respond,
            },
        };
        let flow = Flow::SigningSolo(Tag::ForceProgress);
        let rows = data["flow"].as_array().unwrap();
        assert_eq!(rows.len(), 8);
        for row in rows {
            let result = &row["result"];
            match row["event"].as_str().unwrap() {
                "timeout" => {
                    assert_eq!(
                        flow.timeout(Role::Initiator, false),
                        Timeout::Recover { respond: false }
                    );
                    assert_eq!(result["next"], "open");
                    assert!(result["peer"].as_array().unwrap().is_empty());
                    assert_eq!(result["messages"][0]["report"]["info"]["error_code"], 3);
                }
                "local_update" => {
                    assert_eq!(flow.local_update(), LocalUpdate::Postpone);
                    assert_eq!(result["postpone"], true);
                }
                "signed_error" => {
                    assert!(signing_error_respond(
                        Tag::ForceProgress,
                        row["code"].as_u64().unwrap() as u16
                    ));
                    assert_eq!(result["next"], "open");
                    assert_eq!(result["peer"][0]["tag"], "update_error");
                    assert_eq!(result["peer"][0]["message"]["error_code"], row["code"]);
                }
                _ => {
                    assert_eq!(flow.peer_update(), PeerUpdate::Postpone);
                    assert_eq!(result["postpone"], true);
                }
            }
        }
        let mut account = [0; 32];
        account[31] = 1;
        let mut channel = [0; 32];
        channel[31] = 9;
        let decode = |v: &serde_json::Value| hex::decode(v.as_str().unwrap()).unwrap();
        for row in cases {
            let state = State::deserialize(
                &decode(&row["state"]),
                Default::default(),
                Default::default(),
            )
            .unwrap();
            let candidate = Signed::decode(&decode(&row["candidate"])).unwrap();
            let update = Update::decode(&decode(&row["input_update"])).unwrap();
            let option = row["option"].as_str().unwrap();
            let mut options = Options::default();
            match option {
                "preset" => {
                    options.fee = Some(100_000_000_000_000u64.into());
                    options.nonce = Some(17.into());
                }
                "low" => options.fee = Some(0.into()),
                "price_one_preset" => options.fee = Some(100_000_000_000_000u64.into()),
                "ttl" => {
                    options.ttl = Ttl::Absolute(999.into());
                    options.nonce = Some(17.into());
                }
                "wide" => {
                    options.nonce = Some(
                        Unsigned::from_field_bytes(
                            &((num_bigint::BigUint::from(1u8)) << 100usize).to_bytes_be(),
                        )
                        .unwrap(),
                    );
                    options.fee = Some(
                        Unsigned::from_field_bytes(
                            &((num_bigint::BigUint::from(1u8)) << 150usize).to_bytes_be(),
                        )
                        .unwrap(),
                    );
                }
                _ => (),
            }
            let protocol =
                ae_protocol::Protocol::try_from(row["protocol"].as_u64().unwrap() as u32).unwrap();
            let pinned =
                ae_protocol::Protocol::try_from(row["pinned_protocol"].as_u64().unwrap() as u32)
                    .unwrap();
            let context = funding::Context {
                current_height: 50.into(),
                current_protocol: protocol,
                pinned_height: 47.into(),
                pinned_protocol: pinned,
                block_hash: [4; 32],
                minimum_miner_gas_price: 2_000_000.into(),
            };
            let result = prepare(
                Input {
                    channel,
                    account: AccountPublicKey(account),
                    state: &state,
                    update: &update,
                    candidate: &candidate,
                    onchain_round: &row["onchain_round"].as_u64().unwrap().into(),
                },
                &options,
                &context,
                |_| {
                    Ok(if option == "ga" {
                        funding::NextNonce::Generalized
                    } else {
                        funding::NextNonce::Basic(41.into())
                    })
                },
                Default::default(),
            );
            if let Some(expected) = row["result"].get("signed") {
                let signed = result.unwrap();
                assert_eq!(
                    signed.encode(),
                    decode(expected),
                    "protocol {protocol:?} option {option}"
                );
                assert_eq!(signed.transaction().view().ttl(), None);
            } else {
                assert_eq!(row["result"]["error"], "too_low_fee");
                assert!(
                    matches!(result, Err(Error::Funding(funding::Error::TooLowFee))),
                    "{result:?}"
                );
            }
        }
    }
}
