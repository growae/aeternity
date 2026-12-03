// aesc_fsm create_tx_for_signing/new_onchain_tx_, aeternity fa2a6d7.
// Copyright (c) 2018, Aeternity Anstalt. ISC notice: LICENSE.
use crate::{noise::Role, opening};
use ae_protocol::Protocol;
use ae_tx::{
    ChannelTransaction, SignedTransaction, Transaction, TransactionLeaf,
    channels::{CreateDelegates, Operation},
};
use ae_types::{AccountPublicKey, Unsigned};
use num_bigint::{BigInt, Sign};

pub mod depth;
pub mod exchange;
pub mod pin;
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
    IllegalInteger { field: &'static str, value: BigInt },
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

// One explicitly supplied chain snapshot keeps this preparation deterministic.
// Selecting/loading the pinned block and acquiring account/pool inputs belong
// to the node owner; this module does not perform chain I/O.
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
    let terms = negotiation.terms().ok_or(Error::WrongPhase)?;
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
    let build = |fee: BigInt| -> Result<Transaction, Error> {
        raw::check(&fee, limits)?;
        // The native constructor serializes in field order. Do not reject a
        // supplied negative nonce before a preceding deposit or fee field.
        let responder_amount = raw::unsigned(&terms.responder_amount, "responder_amount")?;
        let fee = raw::unsigned(&fee, "fee")?;
        let nonce = raw::unsigned(&nonce, "nonce")?;
        let tx = ChannelTransaction::new(
            Operation::Create {
                initiator: AccountPublicKey(terms.initiator),
                initiator_amount: terms.initiator_amount.clone(),
                responder: AccountPublicKey(terms.responder),
                responder_amount,
                reserve: terms.channel_reserve.clone(),
                lock_period: terms.lock_period.clone(),
                delegates: if context.current_protocol < Protocol::Iris {
                    CreateDelegates::Shared(vec![])
                } else {
                    CreateDelegates::Separate {
                        initiator: vec![],
                        responder: vec![],
                    }
                },
                state_hash,
            },
            nonce,
            fee,
            0.into(),
            Default::default(),
        )
        .map_err(Error::Transaction)?;
        if tx.wire_size() > limits.transaction_bytes {
            return Err(Error::Capacity);
        }
        Ok(Transaction::new(TransactionLeaf::Channel(Box::new(tx))))
    };
    let transaction = raw::priced(options, context, limits, build)?;
    let transaction = SignedTransaction::new(transaction, vec![]);
    if transaction.encode().len() > limits.transaction_bytes {
        return Err(Error::Capacity);
    }
    Ok(CreateRequest {
        transaction,
        block_hash: context.block_hash,
    })
}

pub(crate) fn priced(
    options: &Options,
    context: &Context,
    limits: Limits,
    build: impl Fn(Unsigned) -> Result<Transaction, Error>,
) -> Result<Transaction, Error> {
    let transaction = price(options, context, limits, build)?;
    check_fee(&transaction, context)?;
    Ok(transaction)
}

// Mutual close prices the original balances, deducts the resulting fee, then
// checks the minimum against the smaller final transaction.
pub(crate) fn price(
    options: &Options,
    context: &Context,
    limits: Limits,
    build: impl Fn(Unsigned) -> Result<Transaction, Error>,
) -> Result<Transaction, Error> {
    let preset = options
        .fee
        .as_ref()
        .map(|fee| {
            limits.check(fee)?;
            build(fee.clone())
        })
        .transpose()?;
    let transaction = match (preset, options.gas_price.as_ref()) {
        (Some(tx), None) => tx,
        (preset, _) => {
            let governance_price = context.current_protocol.minimum_gas_price().into();
            let price = if let Some(price) = &options.gas_price {
                price
            } else {
                (&context.minimum_miner_gas_price).max(&governance_price)
            };
            limits.check(price)?;
            let price = number(price);
            let mut fee = 0.into();
            let mut minimum = None;
            for _ in 0..5 {
                let tx = build(fee)?;
                let min_fee = tx
                    .view()
                    .pricing(&context.current_height, context.current_protocol)
                    .fee_gas
                    * &price;
                if min_fee <= number(tx.view().fee()) {
                    minimum = Some(tx);
                    break;
                }
                // These channel fee-gas values are nonnegative; preserve wide integers.
                let (sign, bytes) = min_fee.to_bytes_be();
                if sign == Sign::Minus {
                    return Err(Error::CouldNotComputeFee);
                }
                fee = Unsigned::from_field_bytes(&bytes).map_err(|_| Error::CouldNotComputeFee)?;
            }
            let minimum = minimum.ok_or(Error::CouldNotComputeFee)?;
            match preset {
                Some(tx) if tx.view().fee() > minimum.view().fee() => tx,
                _ => minimum,
            }
        }
    };
    Ok(transaction)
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
