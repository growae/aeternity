// aesc_fsm new_onchain_tx / tx_defaults, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC notice: repository LICENSE.
use crate::{funding, signing::Tag};
use ae_execution::channels::state::{self, ProofKey, Signed, State};
use ae_tx::{
    ChannelTransaction, Transaction, TransactionKind, TransactionLeaf, Wrapper, channels::Operation,
};
use ae_types::{AccountPublicKey, Unsigned};
pub mod flow;
mod raw;
pub mod ttl;
pub use raw::{RawOptions, RawTtl};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    CloseSolo,
    SnapshotSolo,
    Slash,
    Settle,
}
impl Kind {
    pub fn tag(self) -> Tag {
        match self {
            Self::CloseSolo => Tag::CloseSolo,
            Self::SnapshotSolo => Tag::SnapshotSolo,
            Self::Slash => Tag::Slash,
            Self::Settle => Tag::Settle,
        }
    }
    // Slash/settle rebuild their defaults inside new_onchain_tx, including an
    // account/nonce lookup even when the outer options supplied a nonce.
    pub fn needs_nonce(self, options: &Options) -> bool {
        options.pricing.nonce.is_none() || matches!(self, Self::Slash | Self::Settle)
    }
    pub fn needs_raw_nonce(self, options: &RawOptions) -> bool {
        options.pricing.nonce.is_none() || matches!(self, Self::Slash | Self::Settle)
    }
}
#[derive(Debug, Clone, Default)]
pub enum Ttl {
    #[default]
    Zero,
    Absolute(Unsigned),
    Undefined,
}
impl Ttl {
    pub fn resolve(&self, height: &Unsigned) -> Unsigned {
        match self {
            Self::Zero => 0.into(),
            Self::Absolute(n) => n.clone(),
            Self::Undefined => height.add(&100.into()),
        }
    }
}
#[derive(Debug, Clone, Default)]
pub struct Options {
    pub pricing: funding::Options,
    pub ttl: Ttl,
}
pub struct Input<'a> {
    pub channel: [u8; 32],
    pub account: AccountPublicKey,
    pub participants: [AccountPublicKey; 2],
    pub state: &'a State,
    pub onchain_round: Option<&'a Unsigned>,
}
#[derive(Debug)]
pub enum Error {
    Funding(funding::Error),
    State(Box<state::Error>),
    ChannelUnavailable,
    NotOffchain,
    AlreadyOnchain,
    AccountUnavailable,
}
impl From<funding::Error> for Error {
    fn from(error: funding::Error) -> Self {
        Self::Funding(error)
    }
}
impl From<state::Error> for Error {
    fn from(error: state::Error) -> Self {
        Self::State(Box::new(error))
    }
}
pub struct Prepared {
    pub signed: Signed,
    pub block_hash: [u8; 32],
}
pub fn prepare(
    kind: Kind,
    input: Input<'_>,
    options: &Options,
    context: &funding::Context,
    next_nonce: impl FnOnce(AccountPublicKey) -> Result<funding::NextNonce, funding::Error>,
    limits: funding::Limits,
) -> Result<Prepared, Error> {
    // The typed API has always accepted a one-shot captured nonce provider.
    let mut provider = Some(next_nonce);
    let mut captured: Option<funding::NextNonce> = None;
    prepare_raw(
        kind,
        input,
        &options.into(),
        context,
        |account| {
            if let Some(value) = &captured {
                return Ok(value.clone());
            }
            let value = provider.take().expect("first nonce read")(account)?;
            captured = Some(value.clone());
            Ok(value)
        },
        limits,
    )
}
pub fn prepare_raw(
    kind: Kind,
    input: Input<'_>,
    options: &RawOptions,
    context: &funding::Context,
    next_nonce: impl FnMut(AccountPublicKey) -> Result<funding::NextNonce, funding::Error>,
    limits: funding::Limits,
) -> Result<Prepared, Error> {
    let progress = start_raw(kind, input, options, context, next_nonce, limits)?;
    let transaction = funding::pricing::resolve(progress, &context.minimum_miner_gas_price)?;
    finish(transaction, context, limits)
}
pub fn start_raw(
    kind: Kind,
    input: Input<'_>,
    options: &RawOptions,
    context: &funding::Context,
    mut next_nonce: impl FnMut(AccountPublicKey) -> Result<funding::NextNonce, funding::Error>,
    limits: funding::Limits,
) -> Result<funding::pricing::Progress, Error> {
    let ttl = ttl::resolve(options.defaults(limits)?, &context.current_height)?;
    let default_nonce = if options.pricing.nonce.is_none() {
        Some(match next_nonce(input.account)? {
            funding::NextNonce::Basic(n) => funding::number(&n),
            funding::NextNonce::Generalized => 0.into(),
        })
    } else {
        None
    };
    let nonce = options
        .pricing
        .nonce
        .clone()
        .or(default_nonce)
        .ok_or(funding::Error::NonceUnavailable)?;
    funding::raw::check(&nonce, limits)?;
    // The inner slash/settle defaults read the account even though the merged
    // outer nonce wins. Preserve errors from that otherwise discarded read.
    if matches!(kind, Kind::Slash | Kind::Settle) {
        ttl::resolve(
            ttl::adjust(&options.default_ttl, limits)?,
            &context.current_height,
        )?;
        next_nonce(input.account)?;
    }
    before_final_ttl(kind, input.state, input.participants)?;
    let ttl =
        ttl::resolve(ttl::adjust(&ttl, limits)?, &context.current_height)?.constructor(limits)?;
    for n in [&ttl, &context.current_height, &context.pinned_height] {
        limits.check(n)?;
    }
    let proof = || {
        input.state.proof(
            &input.participants.map(ProofKey::Account),
            Default::default(),
        )
    };
    let operation = match kind {
        Kind::Settle => {
            let amount = |key| {
                input
                    .state
                    .balance(key)
                    .map_err(Error::from)?
                    .ok_or(Error::AccountUnavailable)
            };
            Operation::Settle {
                channel: input.channel,
                from: input.account,
                initiator_amount: amount(input.participants[0])?,
                responder_amount: amount(input.participants[1])?,
            }
        }
        Kind::Slash => Operation::Slash {
            channel: input.channel,
            from: input.account,
            payload: input.state.latest_signed()?.1.encode(),
            proof: proof()?,
        },
        Kind::CloseSolo | Kind::SnapshotSolo => {
            before_channel_read(kind, input.state)?;
            let (round, signed) = input.state.latest_signed()?;
            let onchain = input.onchain_round.ok_or(Error::ChannelUnavailable)?;
            if kind == Kind::SnapshotSolo {
                if &round <= onchain {
                    return Err(Error::AlreadyOnchain);
                }
                Operation::SnapshotSolo {
                    channel: input.channel,
                    from: input.account,
                    payload: signed.encode(),
                }
            } else {
                Operation::CloseSolo {
                    channel: input.channel,
                    from: input.account,
                    payload: if &round == onchain {
                        vec![]
                    } else {
                        signed.encode()
                    },
                    proof: proof()?,
                }
            }
        }
    };
    let progress = funding::pricing::prepare(&options.pricing, context, limits, |fee| {
        funding::raw::check(&fee, limits)?;
        let fee = funding::raw::unsigned(&fee, "fee")?;
        let nonce = funding::raw::unsigned(&nonce, "nonce")?;
        let tx = ChannelTransaction::new(
            operation.clone(),
            nonce.clone(),
            fee,
            ttl.clone(),
            Default::default(),
        )
        .map_err(funding::Error::Transaction)?;
        if tx.wire_size() > limits.transaction_bytes {
            return Err(funding::Error::Capacity);
        }
        Ok(Transaction::new(TransactionLeaf::Channel(Box::new(tx))))
    })?;
    Ok(progress)
}
pub fn before_final_ttl(
    kind: Kind,
    state: &State,
    participants: [AccountPublicKey; 2],
) -> Result<(), Error> {
    if kind == Kind::Settle {
        for key in participants {
            state.balance(key)?.ok_or(Error::AccountUnavailable)?;
        }
    }
    Ok(())
}
pub fn before_channel_read(kind: Kind, state: &State) -> Result<(), Error> {
    let (_, signed) = state.latest_signed()?;
    if kind == Kind::SnapshotSolo {
        let mut inner = signed.transaction().view();
        while matches!(inner.layer().map(|l| l.wrapper()), Some(Wrapper::GaMeta(_))) {
            inner = inner.inner().expect("GA inner");
        }
        if inner.kind() != TransactionKind::ChannelOffchain {
            return Err(Error::NotOffchain);
        }
    }
    Ok(())
}
pub fn finish(
    transaction: Transaction,
    context: &funding::Context,
    limits: funding::Limits,
) -> Result<Prepared, Error> {
    funding::check_fee(&transaction, context)?;
    let signed = Signed::new(transaction, vec![]);
    if signed.encode().len() > limits.transaction_bytes {
        return Err(funding::Error::Capacity.into());
    }
    Ok(Prepared {
        signed,
        block_hash: context.block_hash,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    fn key(n: u8) -> AccountPublicKey {
        let mut bytes = [0; 32];
        bytes[31] = n;
        AccountPublicKey(bytes)
    }
    #[test]
    fn native_unilateral_builders_match_historical_bytes_proofs_fees_ttls_and_errors() {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../tests/fixtures/erlang_channel_unilateral_client.json"
        ))
        .unwrap();
        let cases = fixture["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 288);
        for row in cases {
            let protocol = row["protocol"].as_u64().unwrap();
            let state = fixture["states"]
                .as_array()
                .unwrap()
                .iter()
                .find(|s| s["protocol"] == protocol && s["kind"] == row["state"])
                .unwrap();
            let state = State::deserialize(
                &hex::decode(state["bytes"].as_str().unwrap()).unwrap(),
                Default::default(),
                Default::default(),
            )
            .unwrap();
            let kind = match row["kind"].as_str().unwrap() {
                "channel_close_solo_tx" => Kind::CloseSolo,
                "channel_snapshot_solo_tx" => Kind::SnapshotSolo,
                "channel_slash_tx" => Kind::Slash,
                "channel_settle_tx" => Kind::Settle,
                _ => panic!(),
            };
            let option = row["option"].as_str().unwrap();
            let mut options = Options::default();
            match option {
                "preset" => {
                    options.pricing.fee = Some(100_000_000_000_000u64.into());
                    options.pricing.nonce = Some(17.into());
                }
                "low" => {
                    options.pricing.fee = Some(0.into());
                    options.pricing.nonce = Some(17.into());
                }
                "both" => {
                    options.pricing.fee = Some(1.into());
                    options.pricing.gas_price = Some(2_000_000.into());
                }
                "ttl" => options.ttl = Ttl::Undefined,
                "wide" => {
                    options.pricing.nonce = Some(
                        Unsigned::from_field_bytes(&[vec![16], vec![0; 12]].concat()).unwrap(),
                    );
                    options.ttl = Ttl::Absolute(
                        Unsigned::from_field_bytes(&[vec![4], vec![0; 16]].concat()).unwrap(),
                    );
                }
                "pinned" => options.pricing.gas_price = Some(1.into()),
                "default" | "generalized" => (),
                _ => panic!(),
            }
            let round = row["round"].as_u64().unwrap().into();
            let mut channel = [0; 32];
            channel[31] = 9;
            let mut block = [0; 32];
            block[31] = 4;
            let result = prepare(
                kind,
                Input {
                    channel,
                    account: key(if row["role"] == "initiator" { 1 } else { 2 }),
                    participants: [key(1), key(2)],
                    state: &state,
                    onchain_round: Some(&round),
                },
                &options,
                &funding::Context {
                    current_height: 50.into(),
                    pinned_height: 47.into(),
                    current_protocol: (protocol as u32).try_into().unwrap(),
                    pinned_protocol: (row["pinned_protocol"].as_u64().unwrap() as u32)
                        .try_into()
                        .unwrap(),
                    block_hash: block,
                    minimum_miner_gas_price: 2_000_000.into(),
                },
                |_| {
                    Ok(if option == "generalized" {
                        funding::NextNonce::Generalized
                    } else {
                        funding::NextNonce::Basic(41.into())
                    })
                },
                Default::default(),
            );
            match result {
                Ok(prepared) => {
                    assert_eq!(
                        hex::encode(prepared.signed.encode()),
                        row["result"]["signed"],
                        "{row}"
                    );
                    assert_eq!(prepared.block_hash, block);
                }
                Err(error) => assert_eq!(
                    match error {
                        Error::NotOffchain => "not_offchain_tx",
                        Error::AlreadyOnchain => "already_onchain",
                        Error::Funding(funding::Error::TooLowFee) => "too_low_fee",
                        other => panic!("{other:?}: {row}"),
                    },
                    row["result"]["error"],
                    "{row}"
                ),
            }
        }
    }
}
