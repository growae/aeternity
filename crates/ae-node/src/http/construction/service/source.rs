use super::*;
use crate::http::construction::{Source, SourceError};
use ae_chain::{account, contract, name, oracle};
use ae_mempool::pool::accounts::{Limits as PoolLimits, Strategy};
use ae_state::names::PointerValue;
use ae_storage::snapshots;
use ae_tx::{
    CanonicalTransaction, SignedTransaction, Transaction, TransactionLeaf,
    channels::SignerRequirement,
};
use ae_types::{AccountPublicKey, Id, Unsigned};
use ae_vm_fate::maps::order::Otp26;

type Failure = SourceError<Response>;
type State = repo::View<snapshots::Reader>;
pub(in crate::http) struct Live {
    parent: runtime::Handle,
    importer: Arc<chain::Importer>,
    database: Arc<Database>,
    cancel: blocking::Cancellation,
    deadline: Instant,
    pub pool: Option<worker::Client>,
    pub pool_credits: Option<worker::accounts::Credits>,
}
impl Live {
    pub fn new(
        parent: runtime::Handle,
        importer: Option<Arc<chain::Importer>>,
        cancel: blocking::Cancellation,
        deadline: Instant,
    ) -> Result<Self, Response> {
        let importer = importer.ok_or_else(|| Response::unavailable(false))?;
        let database = parent
            .information
            .construction
            .database
            .upgrade()
            .ok_or_else(|| Response::unavailable(false))?;
        let live = Self {
            parent,
            importer,
            database,
            cancel,
            deadline,
            pool: None,
            pool_credits: None,
        };
        live.check()?;
        Ok(live)
    }
    pub fn order(&self) -> Otp26 {
        self.parent.information.order.clone()
    }
    pub fn check(&self) -> Result<(), Response> {
        if self.cancel.cancelled() || Instant::now() >= self.deadline || !self.parent.status().ready
            // The cached marker also fences closed, recovering, or retired
            // policy owners without consuming an additional read-work slot.
            || self.importer.cached_height().is_none()
            || self.parent.importer().is_none_or(|live| !Arc::ptr_eq(&live, &self.importer))
            || self.pool.as_ref().is_some_and(|old| {
                self.parent.worker_bindings().and_then(|b| b.admission.current())
                    .is_none_or(|live| !old.same_worker(&live.client))
            })
        {
            Err(Response::unavailable(false))
        } else {
            Ok(())
        }
    }
    fn active(&self) -> Result<(), Failure> {
        self.check().map_err(SourceError::Operational)
    }
    pub fn view(&self) -> Result<State, Failure> {
        self.active()?;
        let owner = snapshots::Owner::current(&self.database).map_err(snapshot_error)?;
        let captured = owner.view().map_err(snapshot_error)?;
        if captured.value.identity() != &self.parent.information.construction.identity {
            return Err(SourceError::Operational(Response::unavailable(false)));
        }
        self.active()?;
        Ok(captured.value)
    }
    fn oracle(&self, state: &State, key: [u8; 32], kind: oracle::Kind) -> Result<bool, Failure> {
        self.active()?;
        let result =
            oracle::Reader::new(state, Default::default()).and_then(|r| r.query(key, kind));
        self.active()?;
        match result {
            Ok(_) => Ok(true),
            Err(oracle::Error::NotPresent) => Ok(false),
            Err(oracle::Error::ResourceLimit) => Err(SourceError::Capacity),
            Err(_) => Err(SourceError::Native),
        }
    }
}
fn snapshot_error(error: snapshots::Error) -> Failure {
    match error {
        snapshots::Error::ResourceLimit
        | snapshots::Error::Repository(repo::Error::ResourceLimit) => SourceError::Capacity,
        snapshots::Error::NotRunning => SourceError::Operational(Response::unavailable(false)),
        _ => SourceError::Native,
    }
}
impl Source for Live {
    type Error = Response;
    type State = State;
    fn nonce(&mut self, key: [u8; 32]) -> Result<Option<Unsigned>, Failure> {
        let view = self.view()?;
        let result =
            account::repository::Reader::new(&view, chain::query::accounts::limits(), false)
                .and_then(|r| r.account(AccountPublicKey(key), account::Selection::Current));
        // The pool may be committing earlier accepted work. Release the actual
        // DB snapshot before waiting on that independent owner.
        drop(view);
        self.active()?;
        let account = match result {
            Ok(a) => a,
            Err(account::Error::AccountNotFound) => return Ok(None),
            Err(account::Error::ResourceLimit) => return Err(SourceError::Capacity),
            Err(_) => return Err(SourceError::Native),
        };
        if account.authorization().is_some() {
            return Ok(Some(0.into()));
        }
        let pool = self
            .parent
            .worker_bindings()
            .and_then(|b| b.admission.current())
            .map(|b| b.client)
            .filter(|p| p.uses_database(&self.database))
            .ok_or_else(|| SourceError::Operational(Response::unavailable(false)))?;
        self.pool = Some(pool.clone());
        self.active()?;
        let result = pool
            .account_nonce(
                AccountPublicKey(key),
                account.nonce().clone(),
                Strategy::Max,
                PoolLimits::default(),
            )
            .and_then(|ticket| {
                ticket.wait_timeout(self.deadline.saturating_duration_since(Instant::now()))
            });
        self.active()?;
        match result {
            Ok(held) => {
                self.pool_credits = Some(held.credits);
                Ok(Some(held.value))
            }
            Err(worker::Error::Saturated | worker::Error::RequestTooLarge) => {
                Err(SourceError::Capacity)
            }
            Err(worker::Error::Stopped) => {
                Err(SourceError::Operational(Response::unavailable(false)))
            }
            Err(_) => Err(SourceError::Native),
        }
    }
    fn top_state(&mut self) -> Result<State, Failure> {
        let view = self.view()?;
        if view.status().tip.is_none() {
            return Err(SourceError::Native);
        }
        // Each point reader verifies the selected record/header state binding
        // before its lookup, under its byte/item budget and this pinned view.
        Ok(view)
    }
    fn resolve_contract(&mut self, state: &State, key: [u8; 32]) -> Result<Option<Id>, Failure> {
        self.active()?;
        let result = name::Reader::new(state, Default::default())
            .and_then(|r| r.query(&key, name::Kind::Hash));
        self.active()?;
        match result {
            Ok(name::Reply::Name(name)) => {
                match name.pointers.iter().find(|p| p.key == b"contract_pubkey") {
                    Some(p) => match p.value {
                        PointerValue::Id(id) => Ok(Some(id)),
                        PointerValue::Data(_) => Err(SourceError::Native),
                    },
                    None => Ok(None),
                }
            }
            Err(name::Error::NotPresent | name::Error::Revoked) => Ok(None),
            Err(name::Error::ResourceLimit) => Err(SourceError::Capacity),
            _ => Err(SourceError::Native),
        }
    }
    fn contract_code_exists(&mut self, state: &State, key: [u8; 32]) -> Result<bool, Failure> {
        self.active()?;
        let result = contract::Reader::new(state, Default::default())
            .and_then(|r| r.query(key, contract::Kind::Code));
        self.active()?;
        match result {
            Ok(_) => Ok(true),
            Err(contract::Error::NotPresent) => Ok(false),
            Err(contract::Error::ResourceLimit) => Err(SourceError::Capacity),
            Err(_) => Err(SourceError::Native),
        }
    }
    fn oracle_exists(&mut self, state: &State, key: [u8; 32]) -> Result<bool, Failure> {
        self.oracle(state, key, oracle::Kind::Metadata)
    }
    fn query_exists(
        &mut self,
        state: &State,
        key: [u8; 32],
        query: [u8; 32],
    ) -> Result<bool, Failure> {
        self.oracle(state, key, oracle::Kind::Query(query))
    }
}

impl crate::http::construction::Authentication for Live {
    fn authenticate(
        &mut self,
        _payer: [u8; 32],
        signed: &SignedTransaction<Transaction>,
    ) -> Result<bool, Failure> {
        // The constructor has decoded an account payer. A fresh native
        // transaction environment has no inherited generalized-account IDs;
        // setting its payer selects the sponsored signature domain below.
        let state = self.view()?;
        let protocol =
            repo::point::current_protocol(&state, Default::default()).map_err(|e| match e {
                repo::Error::ResourceLimit
                | repo::Error::Trie(ae_trie::Error::ResourceLimit)
                | repo::Error::Trie(ae_trie::Error::Decode(
                    ae_codec::rlp::DecodeError::ResourceLimit,
                )) => SourceError::Capacity,
                _ => SourceError::Native,
            })?;
        self.active()?;
        let signers = match signed.transaction().view().leaf() {
            TransactionLeaf::Channel(tx) => {
                match tx.signer_requirement().map_err(|_| SourceError::Native)? {
                    SignerRequirement::Accounts(accounts) => accounts,
                    SignerRequirement::Channel(key) => {
                        let result = ae_chain::channel::Reader::new(&state, Default::default())
                            .and_then(|reader| reader.query(key));
                        self.active()?;
                        match result {
                            Ok(channel) => channel.peers().to_vec(),
                            Err(ae_chain::channel::Error::NotPresent) => return Ok(false),
                            Err(ae_chain::channel::Error::ResourceLimit) => {
                                return Err(SourceError::Capacity);
                            }
                            Err(_) => return Err(SourceError::Native),
                        }
                    }
                }
            }
            leaf => vec![leaf.origin().map_err(|_| SourceError::Native)?],
        };
        let valid = ae_tx::verify_signatures(
            &signed.transaction().encode(),
            signed.signatures(),
            &signers,
            &self.parent.information.construction.network,
            protocol,
            true,
        )
        .is_ok();
        self.active()?;
        Ok(valid)
    }
}
