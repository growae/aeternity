use super::*;
use ae_trie::{MemoryStore, Nibbles};
use ae_vm_fate::value::Value;
use ae_vm_fate::{
    machine::{
        Exception,
        program::remote::context::{AddressTest, Environment},
        program::remote::{Host, HostFailure, LoadedCode},
    },
    store::{
        Backend,
        read::CachedSubtreeBackend,
        write::{RawMap, SubtreeBackend},
    },
};
use num_bigint::{BigInt, Sign};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
#[derive(Debug, Clone, Default)]
pub struct Authentication {
    pub dry_run: bool,
    pub payer: Option<AccountPublicKey>,
    pub ga_authenticated: BTreeSet<AccountPublicKey>,
    pub ga_nonces: BTreeMap<AccountPublicKey, Vec<u8>>,
}

#[derive(Debug, Clone)]
pub struct State<A = MemoryStore, C = MemoryStore> {
    pub name_claim_bid_timeout: Option<ae_types::Unsigned>,
    // Pending records and stores belong to this invocation, before publication.
    pub contract_cache: super::deployment::Cache,
    // Trusted invocation input; wire shape alone does not authenticate/admit a transaction.
    pub auth_tx: Option<Arc<ae_tx::WireTransaction>>,
    pub accounts: Accounts<A>,
    pub contracts: Contracts<C>,
    pub height: u64,
    pub authentication: Authentication,
    pub events: Vec<TransferEvent>,
    pub names: ae_state::names::Names<C, C>,
    pub name_cache: super::names::Cache,
    pub oracles: ae_state::oracles::Oracles<C, C>,
    pub oracle_reads: super::oracle::Cache,
    // Invocation-entry trees, before any primitive cache publication. Start
    // each new invocation with None; protected snapshots preserve this field.
    pub name_base: Option<ae_state::names::Names<C, C>>,
    pub oracle_base: Option<ae_state::oracles::Oracles<C, C>>,
    pub onchain: Option<Box<View<A, C>>>,
    pub environment: Environment,
    pub history: Arc<super::history::Snapshot>,
}
#[derive(Debug, Clone)]
pub struct View<A = MemoryStore, C = MemoryStore> {
    pub accounts: Accounts<A>,
    pub contracts: Contracts<C>,
    pub names: ae_state::names::Names<C, C>,
    pub name_cache: super::names::Cache,
    pub oracles: ae_state::oracles::Oracles<C, C>,
    pub oracle_reads: super::oracle::Cache,
}
fn key<S: NodeReader>(
    tree: &ae_trie::Trie<S>,
    key: &[u8],
    error: fn(Vec<u8>) -> Error,
    tree_error: fn(ae_trie::Error) -> Error,
) -> Result<Option<[u8; 32]>, HostFailure<Error>> {
    match key.try_into() {
        Ok(k) => Ok(Some(k)),
        Err(_) => match tree
            .get(&Nibbles::from_bytes(key))
            .map_err(|e| HostFailure::Backend(tree_error(e)))?
        {
            None => Ok(None),
            Some(_) => Err(HostFailure::Backend(error(key.to_vec()))),
        },
    }
}
fn failure(error: Error) -> HostFailure<Error> {
    match error {
        Error::ResourceLimit => HostFailure::ResourceLimit,
        e => HostFailure::Backend(e),
    }
}
impl<A: NodeWriter + Clone, C: NodeWriter + Clone>
    ae_vm_fate::machine::program::remote::StoreAccess<Error> for State<A, C>
{
    fn store_loaded(
        &mut self,
        key: [u8; 32],
        limits: Limits,
    ) -> Result<Limits, HostFailure<Error>> {
        self.contract_cache.budget(limits)?;
        if self.contract_cache.pending.contains_key(&key) {
            return Ok(limits);
        }
        let contract = self
            .contracts
            .record(key)
            .map_err(|e| HostFailure::Backend(Error::Contracts(e)))?
            .ok_or(HostFailure::Exception(Exception::Native("aeprimop_state")))?;
        let mut cache = self.contract_cache.clone();
        cache.pending.insert(
            key,
            super::deployment::Pending {
                contract,
                writes: Default::default(),
            },
        );
        let remaining = cache.budget(limits)?;
        self.contract_cache = cache;
        Ok(remaining)
    }
}
impl<A: NodeWriter + Clone, C: NodeWriter + Clone> Host<Error> for State<A, C> {
    fn is_on_chain(&self) -> bool {
        self.onchain.is_none()
    }
    fn dry_run(&self) -> bool {
        self.authentication.dry_run
    }
    fn deploy(
        &mut self,
        creator: [u8; 32],
        source: &Value,
        amount: &Value,
        vm: Version,
        protocol: u32,
        limits: Limits,
    ) -> Result<[u8; 32], HostFailure<Error>> {
        use ae_vm_fate::value::{ObjectKind, ObjectPayload};
        let source = match source {
            Value::ContractBytearray(b) => super::deployment::Source::Inline(b),
            Value::Object(ObjectKind::Contract, ObjectPayload::Bytes(b)) => {
                super::deployment::Source::Reference(b)
            }
            _ => return Err(HostFailure::Exception(Exception::Native("function_clause"))),
        };
        let key =
            super::deployment::put(self, creator, source, amount, vm as u16, protocol, limits)?;
        self.events.insert(0, source.event());
        Ok(key)
    }
    fn remove_deployment(
        &mut self,
        contract: [u8; 32],
        current: [u8; 32],
        amount: &Value,
        limits: Limits,
    ) -> Result<(), HostFailure<Error>> {
        super::deployment::remove(self, contract, current, amount, limits)
    }

    fn auth_transaction(
        &mut self,
        vm: Version,
        limits: Limits,
    ) -> Result<(BigInt, Value), HostFailure<Error>> {
        super::auth_transaction::project(self, vm, limits)
    }
    fn code(
        &mut self,
        key: &[u8],
        limits: Limits,
    ) -> Result<Option<LoadedCode>, HostFailure<Error>> {
        let Ok(fixed) = <[u8; 32]>::try_from(key) else {
            return match self
                .contracts
                .tree()
                .get(&Nibbles::from_bytes(key))
                .map_err(|e| failure(Error::Contracts(e.into())))?
            {
                None => Ok(None),
                Some(_) => Err(HostFailure::Backend(Error::UnsupportedContractKey(
                    key.to_vec(),
                ))),
            };
        };
        self.contract_cache.budget(limits)?;
        match super::code_from(
            |key| self.contract_cache.record(&self.contracts, key),
            fixed,
            limits,
        )
        .map_err(failure)?
        {
            CodeLookup::Loaded(code) => Ok(Some(LoadedCode {
                code: Arc::new(code.code),
                vm_version: code.vm_version,
            })),
            CodeLookup::Unavailable => Ok(None),
            CodeLookup::Exception(e) => Err(HostFailure::Exception(Exception::Host {
                operation: "contract_fate_bytecode",
                detail: format!("{e:?}"),
            })),
        }
    }
    fn transfer(
        &mut self,
        from: [u8; 32],
        to: [u8; 32],
        value: &BigInt,
    ) -> Result<(), HostFailure<Error>> {
        if value.sign() == Sign::Minus {
            return Err(HostFailure::Call("negative_value"));
        }
        let amount = Unsigned::from_field_bytes(&value.to_bytes_be().1)
            .expect("unsigned magnitude is canonical");
        match transfer_value(
            &mut self.accounts,
            AccountPublicKey(from),
            AccountPublicKey(to),
            &amount,
        )
        .map_err(failure)?
        {
            Transfer::Rejected(TransferFailure::AccountNotFound) => {
                Err(HostFailure::Call("account_not_found"))
            }
            Transfer::Rejected(TransferFailure::InsufficientFunds) => {
                Err(HostFailure::Call("insufficient_funds"))
            }
            Transfer::Rejected(TransferFailure::AccountNotPayable) => {
                unreachable!("value transfer ignores payability")
            }
            Transfer::Transferred(events) => {
                self.events.splice(0..0, *events);
                Ok(())
            }
        }
    }
    fn height(&self) -> u64 {
        self.height
    }
    fn spend(
        &mut self,
        from: [u8; 32],
        to: &[u8],
        value: &BigInt,
    ) -> Result<(), HostFailure<Error>> {
        let to = <[u8; 32]>::try_from(to)
            .map_err(|_| HostFailure::Exception(Exception::Native("function_clause")))?;
        if value.sign() == Sign::Minus {
            return Err(HostFailure::Exception(Exception::Native("function_clause")));
        }
        let amount =
            Unsigned::from_field_bytes(&value.to_bytes_be().1).expect("canonical magnitude");
        match super::spend(
            &mut self.accounts,
            AccountPublicKey(from),
            AccountPublicKey(to),
            &amount,
        )
        .map_err(failure)?
        {
            Transfer::Transferred(events) => {
                self.events.splice(0..0, *events);
                Ok(())
            }
            Transfer::Rejected(r) => Err(HostFailure::Primop {
                operation: "spend",
                reason: match r {
                    TransferFailure::AccountNotFound => "account_not_found",
                    TransferFailure::InsufficientFunds => "insufficient_funds",
                    TransferFailure::AccountNotPayable => "account_is_not_payable",
                },
            }),
        }
    }
    fn oracle_read(
        &mut self,
        request: ae_vm_fate::machine::program::remote::hosts::OracleRead<'_>,
        limits: Limits,
    ) -> Result<ae_vm_fate::value::Value, HostFailure<Error>> {
        match &mut self.onchain {
            Some(v) => super::oracle::read(&v.oracles, &mut v.oracle_reads, request, limits),
            // aeprimop_state:find_x checks the typed cache, then the tree at
            // invocation entry. An empty query ID shares an oracle's raw trie
            // key, but cannot see a pending registration as a stored query.
            None => super::oracle::read(
                self.oracle_base.as_ref().unwrap_or(&self.oracles),
                &mut self.oracle_reads,
                request,
                limits,
            ),
        }
    }
    fn oracle_write(
        &mut self,
        request: &ae_vm_fate::machine::program::remote::oracle_write::Request,
        protocol: u32,
        limits: Limits,
    ) -> Result<ae_vm_fate::machine::program::remote::oracle_write::ResultValue, HostFailure<Error>>
    {
        super::oracle_write::execute(self, request, protocol, limits)
    }
    fn name_hash(
        &mut self,
        operation: &'static str,
        name: &[u8],
        limits: Limits,
    ) -> Result<[u8; 32], HostFailure<Error>> {
        super::names::hash(operation, name, limits)
    }
    fn name_read(
        &mut self,
        name: &[u8],
        pointer: Option<&[u8]>,
        limits: Limits,
    ) -> Result<Option<ae_vm_fate::machine::program::remote::names::Read>, HostFailure<Error>> {
        match &mut self.onchain {
            Some(v) => super::names::read(&v.names, &mut v.name_cache, name, pointer, limits),
            None => super::names::read(&self.names, &mut self.name_cache, name, pointer, limits),
        }
    }
    fn name_write(
        &mut self,
        request: &ae_vm_fate::machine::program::remote::names::Request,
        protocol: u32,
        vm: Version,
        limits: Limits,
    ) -> Result<BigInt, HostFailure<Error>> {
        super::names::write(self, request, protocol, vm, limits)
    }
    fn verify_delegation(
        &mut self,
        signer: &[u8],
        message: &[u8],
        signature: &[u8; 64],
        vm: Version,
    ) -> Result<bool, HostFailure<Error>> {
        let key = key(
            self.accounts.tree(),
            signer,
            Error::UnsupportedAccountKey,
            |e| Error::Accounts(e.into()),
        )?;
        let account = match key {
            Some(key) => self
                .accounts
                .lookup(AccountPublicKey(key))
                .map_err(|e| failure(e.into()))?,
            None => None,
        };
        if account
            .as_ref()
            .is_some_and(|a| a.authorization().is_some())
            || (account.is_none() && vm < Version::Three)
        {
            return Ok(false);
        }
        let signer = signer
            .try_into()
            .map_err(|_| HostFailure::Exception(Exception::Native("badarg")))?;
        Ok(ae_crypto::verify_ed25519(
            &AccountPublicKey(signer),
            message,
            &ae_types::Signature(*signature),
        ))
    }
    fn environment(&self) -> &Environment {
        &self.environment
    }
    fn balance(&mut self, k: &[u8]) -> Result<Option<BigInt>, HostFailure<Error>> {
        let local = key(self.accounts.tree(), k, Error::UnsupportedAccountKey, |e| {
            Error::Accounts(e.into())
        })?;
        let amount = if let Some(k) = local {
            account_balance(
                &self.accounts,
                self.onchain.as_ref().map(|v| &v.accounts),
                AccountPublicKey(k),
            )
            .map_err(failure)?
        } else {
            if let Some(v) = &self.onchain {
                key(v.accounts.tree(), k, Error::UnsupportedAccountKey, |e| {
                    Error::Accounts(e.into())
                })?;
            }
            None
        };
        Ok(amount.map(|n| BigInt::from_bytes_be(Sign::Plus, n.as_bytes())))
    }
    fn creator(&mut self, k: [u8; 32]) -> Result<[u8; 32], HostFailure<Error>> {
        self.contract_cache
            .record(&self.contracts, k)
            .map_err(failure)?
            .map(|c| c.owner.0)
            .ok_or(HostFailure::Exception(Exception::Native("badmatch")))
    }
    fn address_test(&mut self, what: AddressTest, k: &[u8]) -> Result<bool, HostFailure<Error>> {
        if matches!(what, AddressTest::Oracle) {
            return match &mut self.onchain {
                Some(v) => {
                    super::oracle::lookup(&v.oracles, &mut v.oracle_reads, k).map(|v| v.is_some())
                }
                // IS_ORACLE uses the same typed cache and invocation-entry
                // tree as oracle_read. Pending queries are a separate record kind.
                None => super::oracle::lookup(
                    self.oracle_base.as_ref().unwrap_or(&self.oracles),
                    &mut self.oracle_reads,
                    k,
                )
                .map(|v| v.is_some()),
            };
        }
        let (accounts, contracts) = match &self.onchain {
            Some(v) => (&v.accounts, &v.contracts),
            None => (&self.accounts, &self.contracts),
        };
        match what {
            AddressTest::Payable => Ok(
                match key(accounts.tree(), k, Error::UnsupportedAccountKey, |e| {
                    Error::Accounts(e.into())
                })? {
                    Some(k) => accounts
                        .lookup(AccountPublicKey(k))
                        .map_err(|e| failure(e.into()))?
                        .is_none_or(|a| a.is_payable()),
                    None => true,
                },
            ),
            AddressTest::Contract => Ok(
                match key(contracts.tree(), k, Error::UnsupportedContractKey, |e| {
                    Error::Contracts(e.into())
                })? {
                    Some(k) => {
                        if self.onchain.is_none() {
                            self.contract_cache
                                .record(contracts, k)
                                .map_err(failure)?
                                .is_some()
                        } else {
                            contracts
                                .record(k)
                                .map_err(|e| failure(e.into()))?
                                .is_some()
                        }
                    }
                    None => false,
                },
            ),
            AddressTest::Oracle => unreachable!(),
        }
    }
    fn block_hash(
        &mut self,
        height: u64,
        vm: Version,
        limits: Limits,
    ) -> Result<[u8; 32], HostFailure<Error>> {
        super::history::block_hash(
            &self.history,
            height,
            self.environment.key_hash,
            vm,
            limits.max_nodes,
        )
    }
}

// Unify state-host and VM store backend errors without erasing their typed
// causes or converting operational failures into a protected-call result.
#[derive(Debug, Clone)]
pub struct Store<S = MemoryStore>(pub crate::fate_store::Backend<S>);
impl<S: NodeReader + Clone, A: NodeWriter + Clone, C: NodeWriter + Clone>
    ae_vm_fate::machine::program::remote::finalize::StoreHost<Store<S>> for State<A, C>
{
    fn set_contract_store(
        &mut self,
        key: [u8; 32],
        store: Store<S>,
        limits: Limits,
    ) -> Result<Limits, HostFailure<Error>> {
        self.contract_cache.budget(limits)?;
        let contract = self
            .contract_cache
            .record(&self.contracts, key)
            .map_err(HostFailure::Backend)?
            .ok_or(HostFailure::Exception(Exception::Native("badmatch")))?;
        let writes = store.0.0.write_cache();
        contract
            .validate_writes(writes)
            .map_err(|_| HostFailure::Exception(Exception::Native("illegal")))?;
        let mut cache = self.contract_cache.clone();
        cache.pending.insert(
            key,
            super::deployment::Pending {
                contract,
                writes: writes.clone(),
            },
        );
        let remaining = cache.budget(limits)?;
        self.contract_cache = cache;
        Ok(remaining)
    }
}
impl<S: NodeReader + Clone> Backend for Store<S> {
    type Error = Error;
    fn get(&self, key: &[u8]) -> Result<Vec<u8>, Error> {
        self.0.get(key).map_err(Error::Contracts)
    }
    fn get_cached(&mut self, key: &[u8]) -> Result<Vec<u8>, Error> {
        self.0.get_cached(key).map_err(Error::Contracts)
    }
    fn put(&mut self, key: Vec<u8>, value: Vec<u8>) {
        self.0.put(key, value);
    }
}
impl<S: NodeReader + Clone> SubtreeBackend for Store<S> {
    fn subtree(
        &self,
        prefix: &[u8],
        maximum_bytes: usize,
    ) -> Result<Option<(RawMap, usize)>, Error> {
        self.0
            .subtree(prefix, maximum_bytes)
            .map_err(Error::Contracts)
    }
}
impl<S: NodeReader + Clone> CachedSubtreeBackend for Store<S> {
    fn subtree_cached(
        &mut self,
        prefix: &[u8],
        maximum_bytes: usize,
    ) -> Result<Option<(RawMap, usize)>, Error> {
        self.0
            .subtree_cached(prefix, maximum_bytes)
            .map_err(Error::Contracts)
    }
}
