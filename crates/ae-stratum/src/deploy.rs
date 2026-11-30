// aestratum_deploy:deploy_payout_contract/1, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC notice in repository LICENSE.
use ae_crypto::{Ed25519SecretKey, blake2b_256};
use ae_protocol::{Protocol, contracts::Version};
use ae_tx::{CanonicalTransaction, ContractOperation, ContractTransaction, SignedTransaction};
use ae_types::{ContractPublicKey, Id, IdTag, Unsigned};

// Original compiled_contract(), serialized by aect_sophia at version 2, and
// aeb_aevm_abi:create_calldata("init", [], [], {tuple,[typerep,{tuple,[]}]}).
// These are deployment assets, not a recompilation with a newer compiler/VM.
pub const CODE: &[u8] = include_bytes!("deploy/payout.aeb");
pub const INIT: &[u8] = include_bytes!("deploy/init.aeb");

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    Limit,
    Transaction(ae_tx::Error),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Deployment {
    pub transaction: SignedTransaction<ContractTransaction>,
    pub contract: ContractPublicKey,
}

// Deterministic construction only. Like the native helper this preserves AEVM
// Sophia 3 (VM number 4), even where new deployments of that VM are no longer
// executable. Admission and execution remain the node's responsibility.
pub fn prepare(
    key: &Ed25519SecretKey,
    account_nonce: &Unsigned,
    protocol: Protocol,
    minimum_miner_gas_price: &Unsigned,
    network: &[u8],
) -> Result<Deployment, Error> {
    let bound = (super::MAX_INTEGER_BITS / 8) as usize;
    if network.len() > 1024
        || account_nonce.as_bytes().len() > bound
        || minimum_miner_gas_price.as_bytes().len() > bound
    {
        return Err(Error::Limit);
    }
    let nonce = account_nonce.add(&1.into());
    let price = minimum_miner_gas_price
        .clone()
        .max(protocol.minimum_gas_price().into());
    let fee = price.mul_u64(1_400_000);
    if nonce.as_bytes().len() > bound || fee.as_bytes().len() > bound {
        return Err(Error::Limit);
    }
    let owner = key.public_key();
    let mut address = owner.0.to_vec();
    address.extend_from_slice(nonce.as_bytes());
    let contract = ContractPublicKey(blake2b_256(&address).0);
    let mut tx = ContractTransaction::new(
        Id::new(IdTag::Account, owner.0),
        ContractOperation::Create {
            version: Version { vm: 4, abi: 1 },
            code: CODE.to_vec(),
            deposit: 0.into(),
            call_data: INIT.to_vec(),
        },
    )
    .map_err(Error::Transaction)?;
    tx.set_nonce(nonce);
    tx.set_gas(100_000.into());
    tx.set_gas_price(price);
    tx.set_fee(fee);
    let mut signing = network.to_vec();
    signing.extend(tx.encode());
    Ok(Deployment {
        transaction: SignedTransaction::new(tx, vec![key.sign(&signing)]),
        contract,
    })
}
