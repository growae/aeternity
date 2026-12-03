// aesc_fsm deposit/withdraw preparation and signed-response checks, fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use crate::{funding, signing, unilateral, updates};
use ae_execution::channels::state::Signed;
use ae_tx::{
    ChannelTransaction, Transaction, TransactionKind, TransactionLeaf,
    channels::{Operation, Update},
};
use ae_types::{AccountPublicKey, Unsigned};
pub use unilateral::{Options, Prepared, RawOptions, RawTtl, Ttl};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Deposit,
    Withdraw,
}
impl Kind {
    pub fn name(self) -> &'static str {
        match self {
            Self::Deposit => "deposit",
            Self::Withdraw => "withdraw",
        }
    }
    pub fn peer_kind(self) -> crate::updates::flow::PeerKind {
        match self {
            Self::Deposit => crate::updates::flow::PeerKind::Deposit,
            Self::Withdraw => crate::updates::flow::PeerKind::Withdraw,
        }
    }
    pub fn tag(self) -> signing::Tag {
        match self {
            Self::Deposit => signing::Tag::Deposit,
            Self::Withdraw => signing::Tag::Withdraw,
        }
    }
    pub fn created_tag(self) -> signing::Tag {
        match self {
            Self::Deposit => signing::Tag::DepositCreated,
            Self::Withdraw => signing::Tag::WithdrawCreated,
        }
    }
    pub fn transaction_kind(self) -> TransactionKind {
        match self {
            Self::Deposit => TransactionKind::ChannelDeposit,
            Self::Withdraw => TransactionKind::ChannelWithdraw,
        }
    }
    pub fn wrong_kind(self) -> updates::Error {
        match self {
            Self::Deposit => updates::Error::NotDeposit,
            Self::Withdraw => updates::Error::NotWithdraw,
        }
    }
    pub fn update(self, account: AccountPublicKey, amount: Unsigned) -> Update {
        match self {
            Self::Deposit => Update::Deposit {
                from: account,
                amount,
            },
            Self::Withdraw => Update::Withdraw {
                to: account,
                amount,
            },
        }
    }
}
pub struct Input<'a> {
    pub kind: Kind,
    pub channel: [u8; 32],
    pub account: AccountPublicKey,
    pub amount: &'a Unsigned,
    // Produced by the off-chain ledger using the pinned environment and reserve.
    pub candidate: &'a Signed,
}
#[derive(Debug)]
pub enum Error {
    Funding(funding::Error),
    Candidate,
}
impl From<funding::Error> for Error {
    fn from(e: funding::Error) -> Self {
        Self::Funding(e)
    }
}

pub fn prepare(
    input: Input<'_>,
    options: &Options,
    context: &funding::Context,
    next_nonce: impl FnOnce(AccountPublicKey) -> Result<funding::NextNonce, funding::Error>,
    limits: funding::Limits,
) -> Result<Prepared, Error> {
    prepare_raw(input, &options.into(), context, next_nonce, limits)
}
pub fn prepare_raw(
    input: Input<'_>,
    options: &RawOptions,
    context: &funding::Context,
    next_nonce: impl FnOnce(AccountPublicKey) -> Result<funding::NextNonce, funding::Error>,
    limits: funding::Limits,
) -> Result<Prepared, Error> {
    let progress = start_raw(input, options, context, next_nonce, limits)?;
    let transaction = funding::pricing::resolve(progress, &context.minimum_miner_gas_price)?;
    finish(transaction, context, limits)
}
pub fn start_raw(
    input: Input<'_>,
    options: &RawOptions,
    context: &funding::Context,
    next_nonce: impl FnOnce(AccountPublicKey) -> Result<funding::NextNonce, funding::Error>,
    limits: funding::Limits,
) -> Result<funding::pricing::Progress, Error> {
    let ttl = unilateral::ttl::resolve(
        options.adjustment_defaults(limits)?,
        &context.current_height,
    )?;
    let nonce = match &options.pricing.nonce {
        Some(n) => {
            funding::raw::check(n, limits)?;
            n.clone()
        }
        None => match next_nonce(input.account)? {
            funding::NextNonce::Basic(n) => funding::number(&n),
            funding::NextNonce::Generalized => 0.into(),
        },
    };
    funding::raw::check(&nonce, limits)?;
    limits.check(input.amount)?;
    if !input.candidate.transaction().layers().is_empty() {
        return Err(Error::Candidate);
    }
    let TransactionLeaf::Channel(candidate) = input.candidate.transaction().leaf() else {
        return Err(Error::Candidate);
    };
    let Operation::Offchain {
        channel,
        state_hash,
        ..
    } = candidate.operation()
    else {
        return Err(Error::Candidate);
    };
    if *channel != input.channel {
        return Err(Error::Candidate);
    }
    let state_hash: [u8; 32] = state_hash
        .as_slice()
        .try_into()
        .map_err(|_| Error::Candidate)?;
    let round = candidate.nonce();
    limits.check(round)?;
    let progress = funding::pricing::prepare(&options.pricing, context, limits, |fee| {
        let ttl = ttl.constructor(limits)?;
        let fee = funding::raw::unsigned(&fee, "fee")?;
        let nonce = funding::raw::unsigned(&nonce, "nonce")?;
        let operation = match input.kind {
            Kind::Deposit => Operation::Deposit {
                channel: input.channel,
                from: input.account,
                amount: input.amount.clone(),
                state_hash,
                round: round.clone(),
            },
            Kind::Withdraw => Operation::Withdraw {
                channel: input.channel,
                to: input.account,
                amount: input.amount.clone(),
                state_hash,
                round: round.clone(),
            },
        };
        let tx = ChannelTransaction::new(
            operation,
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

// Native signing/acknowledgement checks compare channel, round and state hash,
// then type. They deliberately do not compare nonce, fee, TTL, account or amount.
pub fn expected(kind: Kind, signed: &Signed, old: &Signed) -> Result<(), updates::Error> {
    use updates::Error as E;
    if unilateral::flow::inner(signed).layer().is_some() {
        return Err(E::UndefinedCallback);
    }
    let TransactionLeaf::Channel(old) = old.transaction().leaf() else {
        return Err(E::UndefinedCallback);
    };
    if let Operation::Settle { channel, .. } = old.operation() {
        return unilateral::flow::expected_close(
            signed,
            *channel,
            TransactionKind::ChannelSettle,
            kind.wrong_kind(),
        );
    }
    let (channel, round, hash) = match (kind, old.operation()) {
        (
            Kind::Deposit,
            Operation::Deposit {
                channel,
                round,
                state_hash,
                ..
            },
        )
        | (
            Kind::Withdraw,
            Operation::Withdraw {
                channel,
                round,
                state_hash,
                ..
            },
        ) => (*channel, round, state_hash),
        _ => return Err(kind.wrong_kind()),
    };
    let TransactionLeaf::Channel(tx) = signed.transaction().leaf() else {
        return Err(E::UndefinedCallback);
    };
    let actual = match tx.operation() {
        Operation::Create {
            initiator,
            responder,
            ..
        } => {
            ae_state::channels::channel_id(
                *initiator,
                ae_state::channels::Nonce::Number(tx.nonce()),
                *responder,
            )
            .0
        }
        other => other.channel().ok_or(E::UndefinedCallback)?,
    };
    if actual != channel {
        return Err(E::ChannelId);
    }
    let (actual_round, actual_hash) = match tx.operation() {
        Operation::Offchain { state_hash, .. } => {
            (Some(tx.nonce().clone()), Some(state_hash.as_slice()))
        }
        Operation::Create { state_hash, .. } => (Some(1.into()), Some(state_hash.as_slice())),
        Operation::Deposit {
            round, state_hash, ..
        }
        | Operation::Withdraw {
            round, state_hash, ..
        } => (Some(round.clone()), Some(state_hash.as_slice())),
        Operation::SetDelegates {
            round, state_hash, ..
        }
        | Operation::ForceProgress {
            round, state_hash, ..
        } => (Some(round.clone()), Some(state_hash.as_slice())),
        Operation::CloseMutual { .. } | Operation::Settle { .. } => (None, None),
        _ => return Err(E::UndefinedCallback),
    };
    if actual_round.is_some_and(|n| &n != round) {
        return Err(E::WrongRound);
    }
    if actual_hash.is_some_and(|h| h != hash) {
        return Err(E::StateHash);
    }
    if tx.kind() != kind.transaction_kind() {
        return Err(kind.wrong_kind());
    }
    Ok(())
}
// Native check_tx obtains the next round first and special-cases settlement
// before the expected callback type. true requests the ordinary ledger check.
pub fn incoming(
    kind: Kind,
    signed: &Signed,
    state: &ae_execution::channels::state::State,
    channel: [u8; 32],
) -> Result<bool, updates::Error> {
    let next = state
        .latest_signed()
        .map_err(|_| updates::Error::MissingState)?
        .0
        .add(&1.into());
    let view = unilateral::flow::inner(signed);
    if view.layer().is_some() {
        return Err(kind.wrong_kind());
    }
    let TransactionLeaf::Channel(tx) = signed.transaction().leaf() else {
        return Err(kind.wrong_kind());
    };
    if matches!(tx.operation(), Operation::Settle { .. }) {
        return Ok(false);
    }
    let (actual, round) = match (kind, tx.operation()) {
        (Kind::Deposit, Operation::Deposit { channel, round, .. })
        | (Kind::Withdraw, Operation::Withdraw { channel, round, .. }) => (*channel, round),
        _ => return Err(kind.wrong_kind()),
    };
    if actual != channel {
        return Err(updates::Error::ChannelId);
    }
    if round != &next {
        return Err(updates::Error::WrongRound);
    }
    Ok(true)
}

#[cfg(test)]
mod tests;
