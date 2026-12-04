use super::*;
use crate::{http::construction::service, runtime};
use ae_storage::pool::worker;
use ae_sync::{blocking, chain};
use std::time::Instant;

pub(in crate::http::rosetta) struct Live {
    parent: runtime::Handle,
    importer: Option<Arc<chain::Importer>>,
    cancel: blocking::Cancellation,
    deadline: Instant,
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
            pool: None,
            credits: None,
            state_used: false,
        }
    }
    pub fn check(&self) -> std::result::Result<(), Response> {
        if self.cancel.cancelled()
            || Instant::now() >= self.deadline
            || !self.parent.status().ready
            || self
                .pool
                .as_ref()
                .is_some_and(|pool| !current(&self.parent, pool))
            || (self.state_used && !same_importer(&self.parent, self.importer.as_ref()))
        {
            Err(Response::unavailable(false))
        } else {
            Ok(())
        }
    }
    fn active(&self) -> Result<()> {
        self.check().map_err(SourceError::Operational)
    }
    fn client(&mut self) -> Result<worker::Client> {
        self.active()?;
        if self.pool.is_none() {
            self.pool = self
                .parent
                .worker_bindings()
                .and_then(|b| b.admission.current())
                .map(|b| b.client);
        }
        self.active()?;
        self.pool
            .clone()
            .ok_or_else(|| SourceError::Operational(Response::unavailable(false)))
    }
    fn wait<T>(&self, ticket: std::result::Result<worker::Ticket<T>, worker::Error>) -> Result<T> {
        let result = ticket
            .and_then(|t| t.wait_timeout(self.deadline.saturating_duration_since(Instant::now())));
        self.active()?;
        result.map_err(failure)
    }
}
pub(in crate::http::rosetta) fn current(parent: &runtime::Handle, pool: &worker::Client) -> bool {
    pool.info().accepting
        && parent
            .worker_bindings()
            .and_then(|b| b.admission.current())
            .is_some_and(|live| pool.same_worker(&live.client))
}
pub(in crate::http::rosetta) fn same_importer(
    parent: &runtime::Handle,
    importer: Option<&Arc<chain::Importer>>,
) -> bool {
    importer.is_some_and(|old| {
        old.cached_height().is_some()
            && parent
                .importer()
                .is_some_and(|live| Arc::ptr_eq(old, &live))
    })
}
fn failure(error: worker::Error) -> Failure {
    match error {
        worker::Error::Saturated | worker::Error::RequestTooLarge => SourceError::Capacity,
        worker::Error::Service(ae_storage::pool::Failure::Policy(error))
            if error.is_operational() =>
        {
            SourceError::Capacity
        }
        worker::Error::Stopped => SourceError::Operational(Response::unavailable(false)),
        _ => SourceError::Native,
    }
}
impl Source for Live {
    fn fee(&mut self) -> Result<Unsigned> {
        let pool = self.client()?;
        self.wait(pool.minimum_miner_gas_price())
    }
    fn nonce(&mut self, account: [u8; 32]) -> Result<Option<Unsigned>> {
        // Use the same bounded, state-root-checked account reader as internal
        // construction. It releases its DB snapshot before asking the pool,
        // and selects max nonce + 1 (or zero for generalized accounts).
        self.state_used = true;
        self.active()?;
        let mut source = service::Live::new(
            self.parent.clone(),
            self.importer.clone(),
            self.cancel.clone(),
            self.deadline,
        )
        .map_err(SourceError::Operational)?;
        let result = crate::http::construction::Source::nonce(&mut source, account);
        self.active()?;
        if source
            .pool
            .as_ref()
            .is_some_and(|used| self.pool.as_ref().is_none_or(|old| !old.same_worker(used)))
        {
            return Err(SourceError::Operational(Response::unavailable(false)));
        }
        self.credits = source.pool_credits;
        result
    }
    fn pending(&mut self) -> Result<Vec<Arc<Signed>>> {
        let pool = self.client()?;
        let held = self.wait(pool.pending(Default::default()))?;
        self.credits = Some(held.credits);
        Ok(held.value)
    }
}
