// aesc_fsm mutual-close preparation and comparisons, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use crate::{funding, unilateral, updates};
use ae_execution::channels::state::{self, Signed, State};
use ae_tx::{
    ChannelTransaction, Transaction, TransactionKind, TransactionLeaf, channels::Operation,
};
use ae_types::{AccountPublicKey, Id, IdTag, Unsigned};
use num_bigint::BigUint;
use num_traits::{FromPrimitive, ToPrimitive};

pub use unilateral::{Options, Prepared, RawOptions, RawTtl, Ttl};

pub struct Input<'a> {
    pub channel: [u8; 32],
    pub account: AccountPublicKey,
    pub participants: [AccountPublicKey; 2],
    pub state: &'a State,
}

#[derive(Debug)]
pub enum Error {
    Funding(funding::Error),
    State(Box<state::Error>),
    AccountUnavailable,
    InsufficientBalance,
    Arithmetic,
}
impl From<funding::Error> for Error {
    fn from(error: funding::Error) -> Self {
        Self::Funding(error)
    }
}

// Erlang evaluates Fee/2 as floating point before either balance check. Exact
// integer halves would change its observable result for fees above 2^53.
pub fn split_fee(
    fee: &Unsigned,
    initiator: &Unsigned,
    responder: &Unsigned,
    limits: funding::Limits,
) -> Result<[Unsigned; 2], Error> {
    for n in [fee, initiator, responder] {
        limits.check(n)?;
    }
    let fee = BigUint::from_bytes_be(fee.as_bytes());
    let floating = fee
        .to_f64()
        .filter(|n| n.is_finite())
        .ok_or(Error::Arithmetic)?;
    let half = floating / 2.0;
    let ceil = BigUint::from_f64(half.ceil()).ok_or(Error::Arithmetic)?;
    let floor = BigUint::from_f64(half.floor()).ok_or(Error::Arithmetic)?;
    let i = BigUint::from_bytes_be(initiator.as_bytes());
    let r = BigUint::from_bytes_be(responder.as_bytes());
    let total = &i + &r;
    if total < fee {
        return Err(Error::InsufficientBalance);
    }
    let amounts = if i >= ceil && r >= floor {
        [i - ceil, r - floor]
    } else if r >= ceil && i >= floor {
        [i - floor, r - ceil]
    } else if i > r {
        [total - fee, BigUint::default()]
    } else {
        [BigUint::default(), total - fee]
    };
    Ok(amounts.map(|n| Unsigned::from_field_bytes(&n.to_bytes_be()).expect("canonical integer")))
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
    let ttl = unilateral::ttl::resolve(options.defaults(limits)?, &context.current_height)?;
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
    for n in [&context.current_height, &context.pinned_height] {
        limits.check(n)?;
    }
    let balance = |key| -> Result<Unsigned, Error> {
        input
            .state
            .balance(key)
            .map_err(|e| Error::State(Box::new(e)))?
            .ok_or(Error::AccountUnavailable)
    };
    let i = balance(input.participants[0])?;
    let r = balance(input.participants[1])?;
    limits.check(&i)?;
    limits.check(&r)?;
    let build = |i: Unsigned,
                 r: Unsigned,
                 fee: num_bigint::BigInt|
     -> Result<Transaction, funding::Error> {
        funding::raw::check(&fee, limits)?;
        let ttl = ttl.constructor(limits)?;
        let fee = funding::raw::unsigned(&fee, "fee")?;
        let nonce = funding::raw::unsigned(&nonce, "nonce")?;
        let tx = ChannelTransaction::new(
            Operation::CloseMutual {
                channel: input.channel,
                from: Id::new(IdTag::Account, input.account.0),
                initiator_amount: i,
                responder_amount: r,
            },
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
    };
    let progress = funding::pricing::prepare(&options.pricing, context, limits, |fee| {
        build(i.clone(), r.clone(), fee)
    })?;
    Ok(progress)
}
pub fn finish(
    initial: Transaction,
    context: &funding::Context,
    limits: funding::Limits,
) -> Result<Prepared, Error> {
    let TransactionLeaf::Channel(tx) = initial.leaf() else {
        return Err(funding::Error::WrongPhase.into());
    };
    let Operation::CloseMutual {
        channel,
        from,
        initiator_amount,
        responder_amount,
    } = tx.operation()
    else {
        return Err(funding::Error::WrongPhase.into());
    };
    let [i, r] = split_fee(tx.fee(), initiator_amount, responder_amount, limits)?;
    let tx = ChannelTransaction::new(
        Operation::CloseMutual {
            channel: *channel,
            from: *from,
            initiator_amount: i,
            responder_amount: r,
        },
        tx.nonce().clone(),
        tx.fee().clone(),
        tx.ttl().clone(),
        Default::default(),
    )
    .map_err(funding::Error::Transaction)?;
    if tx.wire_size() > limits.transaction_bytes {
        return Err(funding::Error::Capacity.into());
    }
    let transaction = Transaction::new(TransactionLeaf::Channel(Box::new(tx)));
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

// This is the native signed-response/acknowledgement field check, not complete
// authentication or incoming-shutdown validation. Fees, nonce, TTL and final
// balances may change here; the native incoming request has a stricter check.
pub fn expected(signed: &Signed, channel: [u8; 32]) -> Result<(), updates::Error> {
    unilateral::flow::expected_close(
        signed,
        channel,
        TransactionKind::ChannelCloseMutual,
        updates::Error::NotCloseMutual,
    )
}

// Compare the independently reconstructed close to the incoming close after
// pin, transaction and authentication checks. Nonce alone is omitted.
pub fn same_proposal(incoming: &Signed, reconstructed: &Signed) -> bool {
    let close = |signed: &Signed| {
        let view = unilateral::flow::inner(signed);
        view.layer().is_none() && view.kind() == TransactionKind::ChannelCloseMutual
    };
    if !close(incoming) || !close(reconstructed) {
        return false;
    }
    let (TransactionLeaf::Channel(a), TransactionLeaf::Channel(b)) = (
        incoming.transaction().leaf(),
        reconstructed.transaction().leaf(),
    ) else {
        return false;
    };
    a.operation() == b.operation() && a.fee() == b.fee() && a.ttl() == b.ttl()
}

#[cfg(test)]
mod tests;
