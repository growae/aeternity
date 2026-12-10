// aec_consensus_hc:create_consensus_call_contract_transaction, fa2a6d7.
// Copyright (c) Aeternity developers. ISC notice in repository LICENSE.
use ae_codec::api::{self, ApiError, ApiType, SafeDecodeError};
use ae_state::{Trees, contracts::LoadOptions};
use ae_trie::NodeReader;
use ae_tx::{ContractOperation, ContractTransaction, Transaction, TransactionLeaf};
use ae_types::{AccountPublicKey, Id, IdTag, Unsigned};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    Contract(ae_state::contracts::Error),
    Account(ae_state::accounts::AccountError),
    MissingContract([u8; 32]),
    MissingAccount(AccountPublicKey),
    Calldata(SafeDecodeError),
    ResourceLimit,
    Transaction(ae_tx::Error),
}
pub enum Calldata<'a> {
    Encoded {
        value: &'a str,
        maximum_bytes: usize,
    },
    Decoded(Vec<u8>),
}
pub struct Request<'a> {
    pub owner: AccountPublicKey,
    // Resolve the configured role with Contracts::public_key. The chain helper
    // selects Election; the consensus helper also permits Staking and Rewards.
    pub contract: [u8; 32],
    pub calldata: Calldata<'a>,
    pub amount: Unsigned,
    pub nonce_offset: &'a Unsigned,
}

// Construct an unsigned call without funding, executing, signing or changing
// the caller's state. These fees differ from consensus_contract::prepare.
pub fn create<A: NodeReader, C: NodeReader>(
    trees: &Trees<A, C>,
    request: Request<'_>,
) -> Result<Transaction, Error> {
    // Native lookup order loads the contract (including its store), then the
    // caller account, and only then decodes the API bytearray.
    let contract = trees
        .contracts
        .lookup(request.contract, LoadOptions::default())
        .map_err(Error::Contract)?
        .ok_or(Error::MissingContract(request.contract))?;
    let account = trees
        .accounts
        .lookup(request.owner)
        .map_err(Error::Account)?
        .ok_or(Error::MissingAccount(request.owner))?;
    let calldata = match request.calldata {
        Calldata::Decoded(bytes) => bytes,
        Calldata::Encoded {
            value,
            maximum_bytes,
        } => {
            let (kind, bytes) = api::decode_with_limit(value, maximum_bytes).map_err(|error| {
                if error == ApiError::ResourceLimit {
                    Error::ResourceLimit
                } else {
                    Error::Calldata(SafeDecodeError::InvalidEncoding)
                }
            })?;
            if kind != ApiType::ContractBytearray {
                return Err(Error::Calldata(SafeDecodeError::InvalidPrefix));
            }
            bytes
        }
    };
    let mut tx = ContractTransaction::new(
        Id::new(IdTag::Account, request.owner.0),
        ContractOperation::Call {
            contract: Id::new(IdTag::Contract, request.contract),
            abi_version: u64::from(contract.contract.version.abi).into(),
            call_data: calldata,
        },
    )
    .map_err(Error::Transaction)?;
    tx.set_nonce(account.nonce().add(request.nonce_offset));
    tx.set_fee(1_859_800_000_000.into());
    tx.set_gas(600_000.into());
    tx.set_gas_price(1_000_000.into());
    tx.set_amount(request.amount);
    Ok(Transaction::new(TransactionLeaf::Contract(tx)))
}
