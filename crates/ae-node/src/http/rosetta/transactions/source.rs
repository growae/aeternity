use super::*;
use crate::{
    http::construction::{SourceError, service},
    runtime,
};
use ae_chain::repository as repo;
use ae_storage::{
    pool::{Stored, worker},
    snapshots,
};
use ae_sync::{blocking, chain};
use num_traits::ToPrimitive;
use std::time::Instant;

type State = repo::View<repo::point::Meter<snapshots::Reader>>;
pub(in crate::http::rosetta) struct Live {
    parent: runtime::Handle,
    importer: Option<Arc<chain::Importer>>,
    cancel: blocking::Cancellation,
    deadline: Instant,
    state: Option<State>,
    pub pool: Option<worker::Client>,
    pub credits: Option<worker::accounts::Credits>,
    pub state_used: bool,
}
impl Live {
    pub fn new(
        parent: runtime::Handle,
        importer: Option<Arc<chain::Importer>>,
        cancel: blocking::Cancellation,
        deadline: Instant,
    ) -> Self {
        Self {
            parent,
            importer,
            cancel,
            deadline,
            state: None,
            pool: None,
            credits: None,
            state_used: false,
        }
    }
    pub fn check(&self) -> Result<()> {
        if self.cancel.cancelled()
            || Instant::now() >= self.deadline
            || !self.parent.status().ready
            || self
                .pool
                .as_ref()
                .is_some_and(|pool| !super::super::pool::current(&self.parent, pool))
            || (self.state_used
                && !super::super::pool::same_importer(&self.parent, self.importer.as_ref()))
        {
            Err(Error::Operational(Response::unavailable(false)))
        } else {
            Ok(())
        }
    }
    fn state(&mut self) -> Result<&State> {
        self.check()?;
        if self.state.is_none() {
            let live = service::Live::new(
                self.parent.clone(),
                self.importer.clone(),
                self.cancel.clone(),
                self.deadline,
            )
            .map_err(Error::Operational)?;
            let view = live.view().map_err(|e| match e {
                SourceError::Capacity => Error::Capacity,
                SourceError::Native => Error::Native,
                SourceError::Operational(r) => Error::Operational(r),
            })?;
            self.state = Some(repo::point::view(&view, Default::default()).map_err(repository)?);
            self.state_used = true;
        }
        Ok(self.state.as_ref().expect("captured Rosetta selection"))
    }
    // Pool work can publish state. Release the selection snapshot before its
    // actor wait and before the execution worker captures its historical view.
    pub fn release_selection(&mut self) {
        self.state = None;
    }
}
fn repository(error: repo::Error) -> Error {
    match error {
        repo::Error::ResourceLimit
        | repo::Error::Trie(ae_trie::Error::ResourceLimit)
        | repo::Error::TransactionStorage(ae_tx::storage::Error::ResourceLimit) => Error::Capacity,
        _ => Error::Native,
    }
}
impl Source for Live {
    fn height(&mut self, height: &BigInt) -> Result<Option<Header>> {
        let Some(height) = height.to_u64() else {
            return Ok(None);
        };
        let view = self.state()?;
        view.canonical_key(height)
            .and_then(|hash| hash.map_or(Ok(None), |h| view.header(h)))
            .map_err(repository)
    }
    fn header(&mut self, hash: Hash256) -> Result<Option<Header>> {
        self.state()?.header(hash).map_err(repository)
    }
    fn find(&mut self, hash: Hash256) -> Result<Option<(Location, Arc<Signed>)>> {
        Stored::load(self.state()?.clone())
            .and_then(|s| s.find_transaction(hash))
            .map(|v| v.map(|(l, t)| (l, Arc::new(t))))
            .map_err(repository)
    }
    fn location(&mut self, hash: Hash256) -> Result<Location> {
        Stored::load(self.state()?.clone())
            .and_then(|s| s.location(hash))
            .map_err(repository)
    }
    fn signed(&mut self, hash: Hash256) -> Result<Option<Arc<Signed>>> {
        Stored::load(self.state()?.clone())
            .and_then(|s| s.transaction(hash))
            .map(|v| v.map(Arc::new))
            .map_err(repository)
    }
    fn block(&mut self, hash: Hash256) -> Result<Option<Block>> {
        self.state()?
            .block(hash)
            .map(|v| {
                v.map(|b| match b {
                    ae_chain::block::Block::Key(header) => Block {
                        header: Header::Key(header),
                        transactions: None,
                    },
                    ae_chain::block::Block::Micro(b) => Block {
                        header: Header::Micro(b.header),
                        transactions: Some(b.transactions.into_iter().map(Arc::new).collect()),
                    },
                })
            })
            .map_err(repository)
    }
    fn pending_before(
        &mut self,
        account: Option<AccountPublicKey>,
        nonce: &Unsigned,
    ) -> Result<Vec<Arc<Signed>>> {
        self.release_selection();
        self.check()?;
        let client = self
            .parent
            .worker_bindings()
            .and_then(|b| b.admission.current())
            .map(|b| b.client)
            .filter(|p| self.parent.information.construction.owns_pool(p))
            .ok_or_else(|| Error::Operational(Response::unavailable(false)))?;
        self.pool = Some(client.clone());
        self.check()?;
        let reply = client
            .pending_before(account, nonce.clone(), Default::default())
            .and_then(|t| t.wait_timeout(self.deadline.saturating_duration_since(Instant::now())));
        self.check()?;
        let reply = reply.map_err(|e| match e {
            worker::Error::Saturated | worker::Error::RequestTooLarge => Error::Capacity,
            worker::Error::Service(ae_storage::pool::Failure::Policy(e)) if e.is_operational() => {
                Error::Capacity
            }
            worker::Error::Stopped => Error::Operational(Response::unavailable(false)),
            _ => Error::Native,
        })?;
        self.credits = Some(reply.credits);
        Ok(reply.value)
    }
}
