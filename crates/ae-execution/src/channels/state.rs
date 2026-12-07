// aesc_offchain_state.erl, aeternity fa2a6d7.
// Copyright (c) 2018, Aeternity Anstalt. ISC: repository LICENSE.
use crate::{Context, transactions};
use ae_codec::rlp::{self, Rlp};
use ae_protocol::Protocol;
use ae_state::{
    Trees,
    accounts::Account,
    calls::{Call, Calls},
    transport,
};
use ae_trie::{MemoryStore, NodeWriter};
use ae_tx::{
    ChannelTransaction, SignedTransaction, Transaction, TransactionKind, TransactionLeaf,
    TransactionLimits, Wrapper,
    channels::{Operation, Update},
};
use ae_types::{AccountPublicKey, Hash256, Unsigned};
use ae_vm_fate::maps::MapOrder;
use std::collections::{BTreeMap, BTreeSet};

pub type Signed = SignedTransaction<Transaction>;
pub type UpdateCandidate = (ChannelTransaction, Vec<Option<Call>>);
type Applied<A, C> = (Trees<A, C>, Vec<Option<Call>>);

#[derive(Debug)]
pub enum Error<A = MemoryStore, C = MemoryStore> {
    Rejected(&'static str),
    Native(&'static str),
    Account(ae_state::accounts::AccountError),
    Call(ae_state::contracts::Error),
    Transaction(ae_tx::Error),
    Transport(transport::Error),
    Rlp(rlp::DecodeError),
    Execution(Box<transactions::Error<A, C>>),
}

#[derive(Debug, Clone)]
pub struct Initial {
    pub initiator: AccountPublicKey,
    pub responder: AccountPublicKey,
    pub initiator_amount: Unsigned,
    pub responder_amount: Unsigned,
    pub push_amount: Unsigned,
}

#[derive(Debug, Clone)]
pub struct State<A = MemoryStore, C = MemoryStore> {
    trees: Trees<A, C>,
    calls: Calls<C>,
    signed: Option<Signed>,
    half_signed: Option<Signed>,
}

// This is the off-chain ledger, not the peer actor. Its setters deliberately
// do not authenticate signatures or substitute for the FSM's transaction
// checks. Native mutually_signed only counts authentication entries.
impl State {
    pub fn new(initial: &Initial) -> Result<Self, Error> {
        let mut accounts = ae_state::accounts::Accounts::default();
        let initiator = initial
            .initiator_amount
            .checked_sub(&initial.push_amount)
            .map_err(|_| Error::Native("negative_initial_balance"))?;
        for (key, amount) in [
            (initial.initiator, initiator),
            (
                initial.responder,
                initial.responder_amount.add(&initial.push_amount),
            ),
        ] {
            accounts
                .enter(&Account::new(key, amount))
                .map_err(Error::Account)?;
        }
        Ok(Self {
            trees: Trees {
                accounts,
                calls: Default::default(),
                channels: Default::default(),
                contracts: Default::default(),
                names: Default::default(),
                oracles: Default::default(),
            },
            calls: Calls::default(),
            signed: None,
            half_signed: None,
        })
    }
}

impl<A: NodeWriter + Clone, C: NodeWriter + Clone> State<A, C> {
    pub fn trees(&self) -> &Trees<A, C> {
        &self.trees
    }
    pub fn calls(&self) -> &Calls<C> {
        &self.calls
    }
    pub fn hash(&self) -> Hash256 {
        self.trees.roots().hash()
    }
    pub fn balance(&self, key: AccountPublicKey) -> Result<Option<Unsigned>, Error<A, C>> {
        Ok(self
            .trees
            .accounts
            .lookup(key)
            .map_err(Error::Account)?
            .map(|a| a.balance().clone()))
    }
    pub fn latest_signed(&self) -> Result<(Unsigned, &Signed), Error<A, C>> {
        let signed = self.signed.as_ref().ok_or(Error::Native("no_tx"))?;
        Ok((round::<A, C>(signed)?, signed))
    }
    pub fn latest_half_signed(&self) -> Result<&Signed, Error<A, C>> {
        self.half_signed.as_ref().ok_or(Error::Native("no_tx"))
    }
    pub fn set_half_signed(&mut self, signed: Signed) {
        self.half_signed = Some(signed);
    }
    pub fn is_latest_signed(&self, signed: &Signed) -> bool {
        self.signed
            .as_ref()
            .is_some_and(|old| old.encode() == signed.encode())
    }
    pub fn check_reestablish(&self, signed: &Signed) -> Result<(), Error<A, C>> {
        if !mutually_signed(signed) {
            return Err(Error::Rejected("not_mutually_signed"));
        }
        if !self.is_latest_signed(signed) {
            return Err(Error::Rejected("not_latest_state"));
        }
        Ok(())
    }
    pub fn fallback(&mut self) -> Result<Unsigned, Error<A, C>> {
        let (round, _) = self.latest_signed()?;
        self.half_signed = None;
        Ok(round)
    }
    pub fn fallback_to_stable(&mut self) -> Result<(), Error<A, C>> {
        if self.signed.is_none() {
            return Err(Error::Native("missing_signed_state"));
        }
        self.half_signed = None;
        Ok(())
    }
    pub fn prune_calls(&mut self) {
        self.calls.prune();
    }
    pub fn contract_call(
        &self,
        contract: [u8; 32],
        caller: AccountPublicKey,
        round: &Unsigned,
    ) -> Result<Option<Call>, Error<A, C>> {
        self.calls
            .lookup(
                &contract,
                ae_state::calls::call_id(caller.0, round, contract).0,
            )
            .map_err(Error::Call)
    }
    pub fn check_initial(&self, signed: &Signed) -> Result<(), Error<A, C>> {
        let tx = channel::<A, C>(signed).map_err(|_| Error::Rejected("not_create_tx"))?;
        let Operation::Create { state_hash, .. } = tx.operation() else {
            return Err(Error::Rejected("not_create_tx"));
        };
        if state_hash != &self.hash().0 {
            return Err(Error::Rejected("bad_state_hash"));
        }
        Ok(())
    }

    pub fn proof(
        &self,
        keys: &[ProofKey],
        limits: transport::Limits,
    ) -> Result<transport::Proofs, Error<A, C>> {
        let mut proof = transport::Proofs::from_trees(&self.trees);
        for key in keys {
            match key {
                ProofKey::Account(key) => proof.add_account(*key, &self.trees.accounts, limits),
                ProofKey::Contract(key) => proof.add_contract(*key, &self.trees.contracts, limits),
            }
            .map_err(Error::Transport)?;
        }
        Ok(proof)
    }

    pub fn serialize_for_client(
        &self,
        limits: transport::Limits,
    ) -> Result<BTreeMap<&'static str, String>, Error<A, C>> {
        let tx = |signed: &Option<Signed>| {
            signed
                .as_ref()
                .map(|s| ae_codec::api::encode(ae_codec::api::ApiType::Transaction, &s.encode()))
                .unwrap_or_default()
        };
        Ok(BTreeMap::from([
            (
                "trees",
                self.trees
                    .serialize_to_client(limits)
                    .map_err(Error::Transport)?,
            ),
            (
                "calls",
                self.calls
                    .serialize_to_client(limits)
                    .map_err(Error::Transport)?,
            ),
            ("signed_tx", tx(&self.signed)),
            ("half_signed_tx", tx(&self.half_signed)),
        ]))
    }

    pub fn make_update<O: MapOrder>(
        &self,
        updates: &[Update],
        channel: [u8; 32],
        protocol: Protocol,
        execution: &Execution<'_, '_, O, A, C>,
    ) -> Result<UpdateCandidate, Error<A, C>> {
        let round = self.latest_signed()?.0.add(&1.into());
        let (trees, results) = self.apply(updates, &round, execution)?;
        let tx = ChannelTransaction::new(
            Operation::Offchain {
                channel,
                updates: (protocol <= Protocol::Minerva)
                    .then(|| updates.iter().map(Update::encode).collect()),
                state_hash: trees.roots().hash().0.to_vec(),
            },
            round,
            0.into(),
            0.into(),
            transport::Limits::default(),
        )
        .map_err(Error::Transaction)?;
        Ok((tx, results))
    }

    pub fn check_update<O: MapOrder>(
        &self,
        signed: &Signed,
        updates: &[Update],
        channel_key: [u8; 32],
        protocol: Protocol,
        execution: &Execution<'_, '_, O, A, C>,
    ) -> Result<(), Error<A, C>> {
        if self.signed.is_none() {
            return Err(Error::Native("missing_signed_state"));
        }
        let tx = channel::<A, C>(signed)?;
        if !tx.valid_at_protocol(protocol).map_err(Error::Transaction)? {
            return Err(Error::Rejected("invalid_at_protocol"));
        }
        if matches!(tx.operation(), Operation::CloseMutual { .. }) {
            return Ok(());
        }
        let previous = round::<A, C>(signed)?
            .checked_sub(&1.into())
            .map_err(|_| Error::Native("invalid_previous_round_assertion"))?;
        if previous == 0.into() {
            return Err(Error::Native("invalid_previous_round_assertion"));
        }
        let last = self.latest_signed()?.0;
        if previous != last {
            return Err(Error::Rejected("invalid_previous_round"));
        }
        let (candidate, _) = self.make_update(updates, channel_key, protocol, execution)?;
        if state_hash::<A, C>(&candidate)? != state_hash::<A, C>(tx)? {
            return Err(Error::Rejected("bad_state_hash"));
        }
        Ok(())
    }

    pub fn set_signed<O: MapOrder>(
        &mut self,
        signed: Signed,
        updates: &[Update],
        check_authentication_count: bool,
        execution: &Execution<'_, '_, O, A, C>,
    ) -> Result<(), Error<A, C>> {
        if check_authentication_count && !mutually_signed(&signed) {
            return Err(Error::Native("not_mutually_signed_assertion"));
        }
        let is_create = channel::<A, C>(&signed)
            .is_ok_and(|tx| matches!(tx.operation(), Operation::Create { .. }));
        if !is_create {
            let mut trees = self.trees.clone();
            trees.calls.prune();
            let mut calls = self.calls.clone();
            for update in updates {
                let round = round::<A, C>(&signed)?;
                execution
                    .config
                    .check()
                    .map_err(|e| Error::Execution(Box::new(e)))?;
                super::offchain::apply(
                    update,
                    &mut trees,
                    execution.onchain,
                    execution.context,
                    &round,
                    execution.reserve,
                    execution.config,
                )
                .map_err(|e| Error::Execution(Box::new(e)))?;
                let (contract, caller) = match update {
                    Update::CreateContract { owner, .. } => (
                        ae_state::contracts::contract_id(
                            *owner,
                            ae_state::contracts::Nonce::Number(&round),
                        )
                        .0,
                        *owner,
                    ),
                    Update::CallContract {
                        contract, caller, ..
                    } => (*contract, *caller),
                    _ => continue,
                };
                let id = ae_state::calls::call_id(caller.0, &round, contract);
                let call = trees
                    .calls
                    .lookup(&contract, id.0)
                    .map_err(Error::Call)?
                    .ok_or(Error::Native("call_not_found"))?;
                calls.insert(&call).map_err(Error::Call)?;
            }
            self.trees = trees;
            self.calls = calls;
        }
        self.signed = Some(signed);
        self.half_signed = None;
        Ok(())
    }

    fn apply<O: MapOrder>(
        &self,
        updates: &[Update],
        round: &Unsigned,
        execution: &Execution<'_, '_, O, A, C>,
    ) -> Result<Applied<A, C>, Error<A, C>> {
        let mut trees = self.trees.clone();
        trees.calls.prune();
        let mut results = Vec::with_capacity(updates.len());
        for update in updates {
            execution
                .config
                .check()
                .map_err(|e| Error::Execution(Box::new(e)))?;
            results.push(
                super::offchain::apply(
                    update,
                    &mut trees,
                    execution.onchain,
                    execution.context,
                    round,
                    execution.reserve,
                    execution.config,
                )
                .map_err(|e| Error::Execution(Box::new(e)))?,
            );
        }
        Ok((trees, results))
    }

    pub fn serialize(&self, limits: transport::Limits) -> Result<Vec<u8>, Error<A, C>> {
        // Check retained transactions before allocating their encodings.
        for signed in self.signed.iter().chain(self.half_signed.iter()) {
            signed
                .signatures()
                .len()
                .checked_mul(66)
                .and_then(|n| n.checked_add(signed.transaction().view().wire_size()))
                .filter(|n| *n <= limits.max_input_bytes)
                .ok_or(Error::Transport(transport::Error::ResourceLimit))?;
        }
        let trees = self
            .trees
            .serialize_to_binary(limits)
            .map_err(Error::Transport)?;
        let calls = self
            .calls
            .serialize_to_binary(limits)
            .map_err(Error::Transport)?;
        let signed = self.signed.as_ref().map(Signed::encode).unwrap_or_default();
        let half = self
            .half_signed
            .as_ref()
            .map(Signed::encode)
            .unwrap_or_default();
        let bytes = rlp::encode(&Rlp::List(vec![
            Rlp::Bytes(&trees),
            Rlp::Bytes(&calls),
            Rlp::Bytes(&signed),
            Rlp::Bytes(&half),
        ]));
        if bytes.len() > limits.max_input_bytes {
            return Err(Error::Transport(transport::Error::ResourceLimit));
        }
        Ok(bytes)
    }

    pub fn deserialize_with(
        bytes: &[u8],
        accounts: A,
        shared: C,
        config: transport::Config<'_>,
        tx_limits: TransactionLimits,
    ) -> Result<Self, Error<A, C>> {
        let limits = config.limits;
        let decoded = rlp::decode_with_limits(
            bytes,
            rlp::DecodeLimits {
                max_input_bytes: limits.max_input_bytes,
                max_items: limits.max_items,
                max_depth: limits.max_depth,
            },
        )
        .map_err(Error::Rlp)?;
        let Rlp::List(fields) = decoded else {
            return Err(Error::Native("deserialization_failed"));
        };
        let [
            Rlp::Bytes(trees),
            Rlp::Bytes(calls),
            Rlp::Bytes(signed),
            Rlp::Bytes(half),
        ] = fields.as_slice()
        else {
            return Err(Error::Native("deserialization_failed"));
        };
        let trees = Trees::deserialize_from_binary(trees, accounts, shared.clone(), config)
            .map_err(Error::Transport)?;
        let calls =
            Calls::deserialize_from_binary(calls, shared, limits).map_err(Error::Transport)?;
        let decode = |b: &[u8]| {
            if b.is_empty() {
                Ok(None)
            } else {
                Signed::decode_with_state_config(b, tx_limits, config)
                    .map(Some)
                    .map_err(Error::Transaction)
            }
        };
        Ok(Self {
            trees,
            calls,
            signed: decode(signed)?,
            half_signed: decode(half)?,
        })
    }
}

impl State {
    pub fn deserialize(
        bytes: &[u8],
        config: transport::Config<'_>,
        tx_limits: TransactionLimits,
    ) -> Result<Self, Error> {
        Self::deserialize_with(
            bytes,
            MemoryStore::default(),
            MemoryStore::default(),
            config,
            tx_limits,
        )
    }
}

#[derive(Debug, Clone, Copy)]
pub enum ProofKey {
    Account(AccountPublicKey),
    Contract([u8; 32]),
}

pub struct Execution<'a, 'config, O, A = MemoryStore, C = MemoryStore> {
    pub onchain: &'a Trees<A, C>,
    pub context: &'a Context,
    pub reserve: &'a Unsigned,
    pub config: &'a transactions::Config<'config, O>,
}

fn channel<A, C>(signed: &Signed) -> Result<&ChannelTransaction, Error<A, C>> {
    // Native innermost_tx unwraps GA metadata only, never paying-for.
    if signed
        .transaction()
        .layers()
        .iter()
        .any(|l| !matches!(l.wrapper(), Wrapper::GaMeta(_)))
    {
        return Err(Error::Native("not_channel_tx"));
    }
    match signed.transaction().leaf() {
        TransactionLeaf::Channel(tx) => Ok(tx),
        _ => Err(Error::Native("not_channel_tx")),
    }
}

fn round<A, C>(signed: &Signed) -> Result<Unsigned, Error<A, C>> {
    let tx = channel::<A, C>(signed)?;
    match tx.operation() {
        Operation::Create { .. } => Ok(1.into()),
        Operation::Deposit { round, .. }
        | Operation::Withdraw { round, .. }
        | Operation::SetDelegates { round, .. }
        | Operation::ForceProgress { round, .. } => Ok(round.clone()),
        Operation::Offchain { .. } => Ok(tx.nonce().clone()),
        _ => Err(Error::Native("round_undefined")),
    }
}
fn state_hash<A, C>(tx: &ChannelTransaction) -> Result<&[u8], Error<A, C>> {
    match tx.operation() {
        Operation::Create { state_hash, .. }
        | Operation::Deposit { state_hash, .. }
        | Operation::Withdraw { state_hash, .. } => Ok(state_hash),
        Operation::Offchain { state_hash, .. }
        | Operation::ForceProgress { state_hash, .. }
        | Operation::SetDelegates { state_hash, .. } => Ok(state_hash),
        _ => Err(Error::Native("state_hash_undefined")),
    }
}

pub fn mutually_signed(signed: &Signed) -> bool {
    let tx = signed.transaction();
    let mut accounts = BTreeSet::new();
    let mut signatures = signed.signatures();
    let mut kind = tx.leaf().kind();
    for layer in tx.layers().iter().rev() {
        match layer.wrapper() {
            Wrapper::GaMeta(meta) => {
                accounts.insert(meta.account);
                signatures = layer.inner_signatures();
            }
            Wrapper::PayingFor(_) => {
                kind = TransactionKind::PayingFor;
                break;
            }
        }
    }
    let required = if kind == TransactionKind::ChannelForceProgress {
        1
    } else {
        2
    };
    accounts.len() + signatures.len() == required
}

#[cfg(test)]
#[path = "state_signable_tests.rs"]
mod signable_tests;
