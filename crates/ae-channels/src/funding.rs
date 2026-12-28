// aesc_fsm create_tx_for_signing/new_onchain_tx_, aeternity fa2a6d7.
// Copyright (c) 2018, Aeternity Anstalt. ISC notice: LICENSE.
use crate::{noise::Role, opening};
use ae_protocol::Protocol;
use ae_tx::{
    ChannelTransaction, SignedTransaction, Transaction, TransactionLeaf,
    channels::{CreateDelegates, Operation},
};
use ae_types::{AccountPublicKey, Unsigned};
use num_bigint::{BigInt, BigUint, Sign};

pub mod depth;
pub mod exchange;
pub mod pin;
pub mod pricing;
pub(crate) mod raw;
pub use raw::RawOptions;

#[derive(Debug)]
pub enum Error {
    AccountUnavailable,
    NonceUnavailable,
    TooLowFee,
    CouldNotComputeFee,
    Capacity,
    WrongRole,
    WrongPhase,
    Transaction(ae_tx::Error),
    IllegalInteger {
        field: &'static str,
        value: BigInt,
    },
    IllegalAtom {
        field: &'static str,
        value: &'static str,
    },
    TtlFunctionClause,
}

// The basic value is the selected next nonce, not the on-chain account nonce.
// The caller resolves it through the existing mempool account-index policy.
#[derive(Debug, Clone)]
pub enum NextNonce {
    Basic(Unsigned),
    Generalized,
}

#[derive(Debug, Clone, Default)]
pub struct Options {
    pub nonce: Option<Unsigned>,
    pub fee: Option<Unsigned>,
    pub gas_price: Option<Unsigned>,
}

// Initial observations and the signing pin are explicit deterministic inputs.
// Async owners supply fresh pricing observations to resume_at; fixed-context
// callers may use resume. This module does not perform chain I/O.
#[derive(Debug, Clone)]
pub struct Context {
    pub current_height: Unsigned,
    pub current_protocol: Protocol,
    pub pinned_height: Unsigned,
    pub pinned_protocol: Protocol,
    pub block_hash: [u8; 32],
    pub minimum_miner_gas_price: Unsigned,
}

// Local resource limits can be raised without changing canonical output.
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub integer_bytes: usize,
    pub transaction_bytes: usize,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            integer_bytes: 4096,
            transaction_bytes: 1 << 20,
        }
    }
}
impl Limits {
    pub(crate) fn check(self, n: &Unsigned) -> Result<(), Error> {
        if n.as_bytes().len() > self.integer_bytes {
            Err(Error::Capacity)
        } else {
            Ok(())
        }
    }
}

// Initial create requests always have zero signatures and no off-chain updates.
// Preparation does not authenticate a response, deliver a client event, publish
// a transaction or advance the session to a funded/open channel.
pub struct CreateRequest {
    transaction: SignedTransaction<Transaction>,
    block_hash: [u8; 32],
}
impl CreateRequest {
    pub fn transaction(&self) -> &SignedTransaction<Transaction> {
        &self.transaction
    }
    pub fn block_hash(&self) -> &[u8; 32] {
        &self.block_hash
    }
}

// OTP 26 on a 64-bit runtime rounds each word as it builds the float.
// Rounding the whole integer only once can change the confirmation
// depth or which participant can cover half the mutual close fee.
pub(crate) fn otp_float(value: &BigUint) -> Option<f64> {
    let mut result = 0.0_f64;
    for word in value.iter_u64_digits().rev() {
        result = result * (1_u128 << 64) as f64 + word as f64;
        if !result.is_finite() {
            return None;
        }
    }
    Some(result)
}

pub(crate) fn number(n: &Unsigned) -> BigInt {
    BigInt::from_bytes_be(Sign::Plus, n.as_bytes())
}

pub fn create(
    negotiation: &opening::Negotiation,
    options: &Options,
    context: &Context,
    next_nonce: impl FnOnce(AccountPublicKey) -> Result<NextNonce, Error>,
    limits: Limits,
) -> Result<CreateRequest, Error> {
    create_raw(
        negotiation,
        &RawOptions::from(options),
        context,
        next_nonce,
        limits,
    )
}

pub fn create_raw(
    negotiation: &opening::Negotiation,
    options: &RawOptions,
    context: &Context,
    next_nonce: impl FnOnce(AccountPublicKey) -> Result<NextNonce, Error>,
    limits: Limits,
) -> Result<CreateRequest, Error> {
    let mut progress = prepare_raw(negotiation, options, context, next_nonce, limits)?;
    loop {
        progress = match progress {
            CreateProgress::Complete(request) => return Ok(*request),
            CreateProgress::Price(pricing) => pricing.resume(&context.minimum_miner_gas_price)?,
        };
    }
}

// Each Price step follows construction of that iteration's transaction. The
// node supplies a fresh bounded pool read, including with an explicit gas price:
// Erlang eagerly evaluates maps:get's default expression in min_tx_fee.
pub enum CreateProgress {
    Complete(Box<CreateRequest>),
    Price(Box<CreatePricing>),
}
struct CreateBuilder {
    delegate_protocol: Protocol,
    terms: opening::Terms,
    nonce: BigInt,
    state_hash: [u8; 32],
    context: Context,
    limits: Limits,
}
pub struct CreatePricing {
    builder: CreateBuilder,
    gas_price: Option<BigInt>,
    preset: Option<Transaction>,
    candidate: Transaction,
    remaining: u8,
}
pub fn prepare_raw(
    negotiation: &opening::Negotiation,
    options: &RawOptions,
    context: &Context,
    next_nonce: impl FnOnce(AccountPublicKey) -> Result<NextNonce, Error>,
    limits: Limits,
) -> Result<CreateProgress, Error> {
    prepare_raw_with_delegate_protocol(
        negotiation,
        options,
        context,
        context.current_protocol,
        next_nonce,
        limits,
    )
}
// create_tx_for_signing selects the delegate shape before nonce and pin reads.
// Keep that observation separate from both the signing pin and later pricing.
pub fn prepare_raw_with_delegate_protocol(
    negotiation: &opening::Negotiation,
    options: &RawOptions,
    context: &Context,
    delegate_protocol: Protocol,
    next_nonce: impl FnOnce(AccountPublicKey) -> Result<NextNonce, Error>,
    limits: Limits,
) -> Result<CreateProgress, Error> {
    let terms = negotiation.terms().ok_or(Error::WrongPhase)?.clone();
    let nonce = match &options.nonce {
        Some(n) => {
            raw::check(n, limits)?;
            n.clone()
        }
        None => match next_nonce(AccountPublicKey(terms.initiator))? {
            NextNonce::Basic(n) => number(&n),
            NextNonce::Generalized => 0.into(),
        },
    };
    raw::check(&nonce, limits)?;
    raw::check(&terms.responder_amount, limits)?;
    for value in [
        &terms.initiator_amount,
        &terms.channel_reserve,
        &terms.lock_period,
        &context.current_height,
        &context.pinned_height,
    ] {
        limits.check(value)?;
    }
    let state_hash = negotiation.ledger().hash().0;
    let builder = CreateBuilder {
        delegate_protocol,
        terms,
        nonce,
        state_hash,
        context: context.clone(),
        limits,
    };
    let preset = options
        .fee
        .as_ref()
        .map(|fee| builder.build(fee.clone()))
        .transpose()?;
    if options.gas_price.is_none()
        && let Some(transaction) = preset
    {
        return builder
            .finish(transaction)
            .map(|r| CreateProgress::Complete(Box::new(r)));
    }
    let candidate = builder.build(0.into())?;
    Ok(CreateProgress::Price(Box::new(CreatePricing {
        builder,
        gas_price: options.gas_price.clone(),
        preset,
        candidate,
        remaining: 5,
    })))
}
impl CreateBuilder {
    fn build(&self, fee: BigInt) -> Result<Transaction, Error> {
        raw::check(&fee, self.limits)?;
        // The native constructor serializes in field order. Do not reject a
        // supplied negative nonce before a preceding deposit or fee field.
        let responder_amount = raw::unsigned(&self.terms.responder_amount, "responder_amount")?;
        let fee = raw::unsigned(&fee, "fee")?;
        let nonce = raw::unsigned(&self.nonce, "nonce")?;
        let tx = ChannelTransaction::new(
            Operation::Create {
                initiator: AccountPublicKey(self.terms.initiator),
                initiator_amount: self.terms.initiator_amount.clone(),
                responder: AccountPublicKey(self.terms.responder),
                responder_amount,
                reserve: self.terms.channel_reserve.clone(),
                lock_period: self.terms.lock_period.clone(),
                delegates: if self.delegate_protocol < Protocol::Iris {
                    CreateDelegates::Shared(vec![])
                } else {
                    CreateDelegates::Separate {
                        initiator: vec![],
                        responder: vec![],
                    }
                },
                state_hash: self.state_hash,
            },
            nonce,
            fee,
            0.into(),
            Default::default(),
        )
        .map_err(Error::Transaction)?;
        if tx.wire_size() > self.limits.transaction_bytes {
            return Err(Error::Capacity);
        }
        Ok(Transaction::new(TransactionLeaf::Channel(Box::new(tx))))
    }
    fn finish(self, transaction: Transaction) -> Result<CreateRequest, Error> {
        check_fee(&transaction, &self.context)?;
        let transaction = SignedTransaction::new(transaction, vec![]);
        if transaction.encode().len() > self.limits.transaction_bytes {
            return Err(Error::Capacity);
        }
        Ok(CreateRequest {
            transaction,
            block_hash: self.context.block_hash,
        })
    }
}
impl CreatePricing {
    pub fn resume(self, pool_price: &Unsigned) -> Result<CreateProgress, Error> {
        let height = self.builder.context.current_height.clone();
        let protocol = self.builder.context.current_protocol;
        self.resume_at(pool_price, &height, protocol)
    }
    pub fn resume_at(
        mut self,
        pool_price: &Unsigned,
        height: &Unsigned,
        protocol: Protocol,
    ) -> Result<CreateProgress, Error> {
        self.builder.limits.check(height)?;
        let price = self
            .gas_price
            .clone()
            .unwrap_or_else(|| number(pool_price).max(protocol.minimum_gas_price().into()));
        raw::check(&price, self.builder.limits)?;
        let fee = self.candidate.view().pricing(height, protocol).fee_gas * price;
        if fee <= number(self.candidate.view().fee()) {
            let transaction = match self.preset {
                Some(tx) if tx.view().fee() > self.candidate.view().fee() => tx,
                _ => self.candidate,
            };
            return self
                .builder
                .finish(transaction)
                .map(|r| CreateProgress::Complete(Box::new(r)));
        }
        if self.remaining == 1 {
            return Err(Error::CouldNotComputeFee);
        }
        self.remaining -= 1;
        self.candidate = self.builder.build(fee)?;
        Ok(CreateProgress::Price(Box::new(self)))
    }
}

pub(crate) fn check_fee(transaction: &Transaction, context: &Context) -> Result<(), Error> {
    let minimum = transaction
        .view()
        .pricing(&context.pinned_height, context.pinned_protocol)
        .minimum_fee;
    if minimum > number(transaction.view().fee()) {
        return Err(Error::TooLowFee);
    }
    Ok(())
}

impl opening::Accepted {
    pub fn create_raw_request(
        &self,
        options: &RawOptions,
        context: &Context,
        next_nonce: impl FnOnce(AccountPublicKey) -> Result<NextNonce, Error>,
        limits: Limits,
    ) -> Result<CreateRequest, Error> {
        if self.role() != Role::Initiator {
            return Err(Error::WrongRole);
        }
        create_raw(self.negotiation(), options, context, next_nonce, limits)
    }
    pub fn create_request(
        &self,
        options: &Options,
        context: &Context,
        next_nonce: impl FnOnce(AccountPublicKey) -> Result<NextNonce, Error>,
        limits: Limits,
    ) -> Result<CreateRequest, Error> {
        if self.role() != Role::Initiator {
            return Err(Error::WrongRole);
        }
        create(self.negotiation(), options, context, next_nonce, limits)
    }
}

#[cfg(test)]
mod tests;
