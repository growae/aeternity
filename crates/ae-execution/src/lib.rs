#![forbid(unsafe_code)]
// Behavioral reference: aeternity fa2a6d7, aetx.erl and aeprimop.erl.
// Copyright (c) 2019, Aeternity Anstalt. ISC notice in repository LICENSE.
use ae_protocol::{NetworkProfile, Protocol};
use ae_state::{
    accounts::{Account, AccountError, Accounts},
    names::{self as name_state, NameResolver},
};
use ae_trie::{NodeReader, NodeWriter};
use ae_tx::{SignedTransaction, Spend};
use ae_types::{AccountPublicKey, Hash256, Unsigned};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
};

pub mod aevm_chain;
pub mod chain_history;
pub mod channels;
pub mod contracts;
pub mod dry_run;
pub mod fate_chain;
pub mod fate_compat;
pub mod fate_store;
pub mod names;
pub mod oracles;
pub mod standalone;
pub mod transactions;
mod ttl;
pub use ttl::check_ttl;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Origin {
    Transaction,
    Contract,
    Generalized,
}

// Authentication entries and payer identity must come from already validated
// wrapper/VM execution, never from caller-supplied HTTP transaction fields.
#[derive(Debug, Clone)]
pub struct Context {
    pub name_claim_bid_timeout: Option<Unsigned>,
    pub height: u64,
    pub protocol: Protocol,
    pub origin: Origin,
    pub dry_run: bool,
    pub payer: Option<AccountPublicKey>,
    pub ga_authenticated: BTreeSet<AccountPublicKey>,
    pub ga_nonces: BTreeMap<AccountPublicKey, Vec<u8>>,
    pub ga_transaction: Option<std::sync::Arc<ae_tx::WireTransaction>>,
    pub ga_transaction_hash: Option<Hash256>,
}
impl Context {
    pub fn transaction(height: u64, protocol: Protocol) -> Self {
        Self {
            name_claim_bid_timeout: None,
            height,
            protocol,
            origin: Origin::Transaction,
            dry_run: false,
            payer: None,
            ga_authenticated: BTreeSet::new(),
            ga_nonces: BTreeMap::new(),
            ga_transaction: None,
            ga_transaction_hash: None,
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    OracleTransaction(oracles::Failure),
    OracleAbi(oracles::abi::Error),
    Oracle(ae_state::oracles::Error),
    OracleRefundAccountMissing(AccountPublicKey),
    State(AccountError),
    Name(name_state::Error),
    Signature(ae_tx::Error),
    Naming(names::Failure),
    InvalidAtProtocol,
    BadTransaction,
    TooLowFee,
    TtlExpired,
    AccountNotFound,
    NotBasicAccount,
    NotGeneralizedAccount,
    GeneralizedAccountsUnavailable,
    GaNonceMustBeZero,
    BadGaEnvironment,
    NonceAlreadyUsed,
    NonceTooHigh,
    InsufficientFunds,
    AccountNotPayable,
    ReferenceException {
        class: &'static str,
        reason: &'static str,
    },
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for Error {}
impl From<AccountError> for Error {
    fn from(e: AccountError) -> Self {
        Self::State(e)
    }
}
impl From<name_state::Error> for Error {
    fn from(e: name_state::Error) -> Self {
        match e {
            name_state::Error::PointerNotId => Self::ReferenceException {
                class: "error",
                reason: "function_clause",
            },
            _ => Self::Name(e),
        }
    }
}
impl From<ae_tx::Error> for Error {
    fn from(e: ae_tx::Error) -> Self {
        Self::Signature(e)
    }
}
impl From<ae_state::oracles::Error> for Error {
    fn from(e: ae_state::oracles::Error) -> Self {
        match e {
            ae_state::oracles::Error::SkippedExpiryHeight
            | ae_state::oracles::Error::InvalidIdType => Self::ReferenceException {
                class: "error",
                reason: "function_clause",
            },
            _ => Self::Oracle(e),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    ContractDelta {
        account: AccountPublicKey,
        amount: Unsigned,
        debit: bool,
        info: &'static str,
    },
    OracleQueryFee {
        account: AccountPublicKey,
        amount: Unsigned,
    },
    OracleRefund {
        account: AccountPublicKey,
        amount: Unsigned,
    },
    NameDebit {
        account: AccountPublicKey,
        amount: Unsigned,
    },
    NameRefund {
        account: AccountPublicKey,
        amount: Unsigned,
    },
    NameFeeLocked {
        amount: Unsigned,
    },
    Spend {
        from: AccountPublicKey,
        to: AccountPublicKey,
        amount: Unsigned,
    },
    FeeDebit {
        account: AccountPublicKey,
        amount: Unsigned,
    },
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Receipt {
    pub gas: Unsigned,
    pub fee: Unsigned,
    pub transaction_hash: Option<Hash256>,
    // New events in aetx_env order (most recent first).
    pub events: Vec<Event>,
}
fn simple_gas(size: usize) -> Unsigned {
    Unsigned::from(size as u64)
        .mul_u64(ae_protocol::gas::TRANSACTION_BYTE)
        .add(&ae_protocol::gas::TRANSACTION.into())
}
fn simple_minimum_fee(size: usize, context: &Context) -> Unsigned {
    let size = if context.origin == Origin::Generalized && context.protocol < Protocol::Iris {
        0
    } else {
        size
    };
    simple_gas(size).mul_u64(context.protocol.minimum_gas_price())
}
pub fn spend_gas(tx: &Spend) -> Unsigned {
    simple_gas(tx.wire_size())
}
pub fn spend_minimum_fee(tx: &Spend, context: &Context) -> Unsigned {
    simple_minimum_fee(tx.wire_size(), context)
}
fn check_simple(
    size: usize,
    fee: &Unsigned,
    ttl: &Unsigned,
    valid_at_protocol: bool,
    context: &Context,
) -> Result<(), Error> {
    if context.origin != Origin::Contract {
        if fee < &simple_minimum_fee(size, context) {
            return Err(Error::TooLowFee);
        }
        ttl::check_transaction(ttl, context.height)?;
        if !valid_at_protocol {
            return Err(Error::InvalidAtProtocol);
        }
    }
    Ok(())
}

pub fn execute_signed_spend<S: NodeWriter, N: NameResolver>(
    signed: &SignedTransaction<Spend>,
    accounts: &mut Accounts<S>,
    names: &N,
    network: &NetworkProfile,
    context: &Context,
) -> Result<Receipt, Error> {
    let sender = signed.transaction().sender();
    let signers = if context.ga_authenticated.contains(&sender) {
        vec![]
    } else {
        vec![sender]
    };
    // The reference's dont_verify_signature option is independent of dry_run.
    // Simulation callers can explicitly use process_spend after their checks.
    signed.verify_signers(&signers, network, context.protocol, context.payer.is_some())?;
    let mut receipt = process_spend(signed.transaction(), accounts, names, context)?;
    receipt.transaction_hash = Some(signed.hash());
    Ok(receipt)
}

// Entry point shared with VM-created spends. Signature/GA authentication is the
// enclosing execution layer's responsibility. All mutations are staged; neither
// account roots nor events are published on any semantic or backend failure.
pub fn process_spend<S: NodeWriter, N: NameResolver>(
    tx: &Spend,
    accounts: &mut Accounts<S>,
    names: &N,
    context: &Context,
) -> Result<Receipt, Error> {
    spend_resolving(tx, accounts, context, |hash| names.resolve_account(hash))
}

fn staged_spend<A: NodeWriter, S: NodeWriter>(
    tx: &Spend,
    trees: &mut ae_state::Trees<A, S>,
    context: &Context,
) -> Result<Receipt, Error> {
    spend_resolving(tx, &mut trees.accounts, context, |hash| {
        names::resolve_staged(&mut trees.names, hash, b"account_pubkey").map(AccountPublicKey)
    })
}

fn spend_resolving<S: NodeWriter>(
    tx: &Spend,
    accounts: &mut Accounts<S>,
    context: &Context,
    resolve: impl FnOnce([u8; 32]) -> Result<AccountPublicKey, name_state::Error>,
) -> Result<Receipt, Error> {
    check_simple(tx.wire_size(), tx.fee(), tx.ttl(), true, context)?;
    let mut changes = BTreeMap::new();
    let sender = tx.sender();
    prepare_sender(accounts, &mut changes, sender, tx.nonce(), context)?;
    let recipient = if tx.recipient().tag == ae_types::IdTag::Name {
        resolve(tx.recipient().value)?
    } else {
        AccountPublicKey(tx.recipient().value)
    };
    let payer = fee_payer(sender, tx.fee(), context);
    debit(accounts, &mut changes, payer, tx.fee())?;
    debit(accounts, &mut changes, sender, tx.amount())?;
    let mut receiver = load(accounts, &mut changes, recipient, true)?;
    if !receiver.is_payable() {
        return Err(Error::AccountNotPayable);
    }
    receiver.earn(tx.amount());
    changes.insert(recipient, receiver);
    accounts.apply(&changes.into_values().collect::<Vec<_>>())?;
    Ok(Receipt {
        gas: spend_gas(tx),
        fee: tx.fee().clone(),
        transaction_hash: None,
        events: vec![
            Event::Spend {
                from: sender,
                to: recipient,
                amount: tx.amount().clone(),
            },
            Event::FeeDebit {
                account: payer,
                amount: tx.fee().clone(),
            },
        ],
    })
}
fn prepare_sender<S: NodeReader>(
    accounts: &Accounts<S>,
    changes: &mut BTreeMap<AccountPublicKey, Account>,
    sender: AccountPublicKey,
    nonce: &Unsigned,
    context: &Context,
) -> Result<(), Error> {
    prepare_sender_with_nonce(accounts, changes, sender, nonce, context, false)
}
fn fee_payer(sender: AccountPublicKey, fee: &Unsigned, context: &Context) -> AccountPublicKey {
    // spend_fee/5 selects From when the delegated amount is zero, even if
    // another payer is present (and even if that payer account is absent).
    if fee == &0.into() {
        sender
    } else {
        context.payer.unwrap_or(sender)
    }
}
fn prepare_sender_with_nonce<S: NodeReader>(
    accounts: &Accounts<S>,
    changes: &mut BTreeMap<AccountPublicKey, Account>,
    sender: AccountPublicKey,
    nonce: &Unsigned,
    context: &Context,
    force: bool,
) -> Result<(), Error> {
    let mut account = load(accounts, changes, sender, context.payer.is_some())?;
    if context.ga_authenticated.contains(&sender) {
        if context.protocol < Protocol::Fortuna {
            return Err(Error::GeneralizedAccountsUnavailable);
        }
        if account.authorization().is_none() {
            return Err(Error::NotGeneralizedAccount);
        }
        if nonce != &0.into() {
            return Err(Error::GaNonceMustBeZero);
        }
        if !context.ga_nonces.contains_key(&sender) {
            return Err(Error::BadGaEnvironment);
        }
    } else if context.dry_run && account.authorization().is_some() {
        if nonce != &0.into() {
            return Err(Error::GaNonceMustBeZero);
        }
    } else {
        if account.authorization().is_some() {
            return Err(Error::NotBasicAccount);
        }
        if nonce <= account.nonce() {
            return Err(Error::NonceAlreadyUsed);
        }
        if nonce != &account.nonce().add(&1.into()) {
            return Err(Error::NonceTooHigh);
        }
        if force || context.origin != Origin::Contract || context.protocol == Protocol::Roma {
            account.set_nonce(nonce.clone());
        }
    }
    changes.insert(sender, account);
    Ok(())
}
fn load<S: NodeReader>(
    accounts: &Accounts<S>,
    changes: &mut BTreeMap<AccountPublicKey, Account>,
    key: AccountPublicKey,
    create: bool,
) -> Result<Account, Error> {
    if let Some(account) = changes.get(&key) {
        return Ok(account.clone());
    }
    if let Some(account) = accounts.lookup(key)? {
        return Ok(account);
    }
    if create {
        Ok(Account::new(key, 0.into()))
    } else {
        Err(Error::AccountNotFound)
    }
}
fn debit<S: NodeReader>(
    accounts: &Accounts<S>,
    changes: &mut BTreeMap<AccountPublicKey, Account>,
    key: AccountPublicKey,
    amount: &Unsigned,
) -> Result<(), Error> {
    let mut account = load(accounts, changes, key, false)?;
    if account.balance() < amount {
        return Err(Error::InsufficientFunds);
    }
    account.spend_without_nonce_bump(amount)?;
    changes.insert(key, account);
    Ok(())
}
