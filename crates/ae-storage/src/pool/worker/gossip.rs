use super::*;
use crate::pool::{Signed, Submission};
use ae_mempool::{
    gossip::{Cache, Stats},
    pool::Event,
};

mod lifecycle;
pub use lifecycle::{
    CacheConfigurationError, CacheController, CacheHandle, CacheOwner, LifecycleError,
};

#[derive(Clone)]
enum Source {
    Fixed(Arc<Mutex<Cache>>),
    Managed(Arc<lifecycle::State>),
}

// Separate cache ownership allows a supervisor to restart just the pool
// worker while retaining the original independent gossip-cache lifetime.
#[derive(Clone)]
pub struct GossipCache {
    source: Source,
    timeout: Duration,
}
impl Default for GossipCache {
    fn default() -> Self {
        Self {
            source: Source::Fixed(Default::default()),
            timeout: Duration::from_secs(3),
        }
    }
}
impl GossipCache {
    pub fn new(capacity: usize, limit: usize) -> Result<Self, ae_mempool::gossip::Error> {
        Ok(Self {
            source: Source::Fixed(Arc::new(Mutex::new(Cache::new(capacity, limit)?))),
            timeout: Duration::from_secs(3),
        })
    }
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }
    fn instance(&self) -> Result<Arc<Mutex<Cache>>, Error> {
        match &self.source {
            Source::Fixed(cache) => Ok(cache.clone()),
            Source::Managed(state) => state.current(),
        }
    }
    fn lock<'a>(
        &self,
        instance: &'a Mutex<Cache>,
        recover: bool,
    ) -> Result<std::sync::MutexGuard<'a, Cache>, Error> {
        let start = Instant::now();
        loop {
            if let Source::Managed(state) = &self.source
                && !state.is_current(instance)
            {
                return Err(Error::CacheUnavailable);
            }
            match instance.try_lock() {
                Ok(guard) => {
                    if let Source::Managed(state) = &self.source
                        && !state.is_current(instance)
                    {
                        return Err(Error::CacheUnavailable);
                    }
                    return Ok(guard);
                }
                Err(std::sync::TryLockError::Poisoned(error)) => {
                    return if recover {
                        Ok(error.into_inner())
                    } else {
                        Err(Error::CacheUnavailable)
                    };
                }
                Err(std::sync::TryLockError::WouldBlock) => {
                    let remaining = self.timeout.saturating_sub(start.elapsed());
                    if remaining.is_zero() {
                        return Err(Error::CacheUnavailable);
                    }
                    thread::sleep(remaining.min(Duration::from_millis(1)));
                }
            }
        }
    }
    pub fn stats(&self) -> Result<Stats, Error> {
        let instance = self.instance()?;
        self.lock(&instance, false).map(|c| c.stats().clone())
    }
    pub fn reconfigure(&self, capacity: usize) -> Result<(), Error> {
        let instance = self.instance()?;
        let mut cache = self.lock(&instance, false)?;
        match &self.source {
            Source::Fixed(_) => cache.reconfigure(capacity).map_err(Error::Cache),
            Source::Managed(state) => state.reconfigure(&instance, &mut cache, capacity),
        }
    }
    pub fn reset(&self) -> Result<(), Error> {
        let instance = self.instance()?;
        let mut cache = self.lock(&instance, matches!(self.source, Source::Fixed(_)))?;
        cache.reset();
        instance.clear_poison();
        Ok(())
    }
    // Checking records a miss, matching the native shared first-level filter.
    pub fn check(&self, hash: ae_types::Hash256) -> bool {
        // Cache failure must not reject a transaction. The original API
        // returns a miss when its process is unavailable or its call times out.
        let Ok(instance) = self.instance() else {
            return false;
        };
        self.check_instance(&instance, hash)
    }
    fn check_instance(&self, instance: &Mutex<Cache>, hash: ae_types::Hash256) -> bool {
        let Ok(mut cache) = self.lock(instance, false) else {
            return false;
        };
        match self.check_staged(&mut cache, hash) {
            Ok(hit) => hit,
            Err(()) => {
                self.retire(instance);
                false
            }
        }
    }
    fn check_staged(&self, cache: &mut Cache, hash: ae_types::Hash256) -> Result<bool, ()> {
        if let Source::Managed(state) = &self.source
            && let Some(source) = state.capacity_source()
        {
            let capacity = source.threshold().map_err(|_| ())?;
            cache.check_with_threshold(hash, &capacity).map_err(|_| ())
        } else {
            Ok(cache.check(hash))
        }
    }
    fn retire(&self, instance: &Mutex<Cache>) {
        if let Source::Managed(state) = &self.source {
            state.retire(instance);
        }
    }
}
impl ae_mempool::gossip::Transactional for GossipCache {
    fn transact(&self, operation: ae_mempool::gossip::Transaction<'_>) {
        let instance = self.instance().ok();
        let mut guard = None;
        let mut staged = None;
        let mut attempted = false;
        let mut failed = false;
        // Do not lock/clone for callbacks that never check a transaction hash
        // (notably parent/finalization I/O). At most one bounded lock attempt
        // is made per callback. A retired instance never overwrites its successor.
        let commit = operation(&mut |hash| {
            if !attempted {
                attempted = true;
                guard = instance
                    .as_ref()
                    .and_then(|cache| self.lock(cache, false).ok());
                staged = guard.as_deref().cloned();
            }
            if failed {
                return false;
            }
            staged
                .as_mut()
                .is_some_and(|cache| match self.check_staged(cache, hash) {
                    Ok(hit) => hit,
                    Err(()) => {
                        failed = true;
                        false
                    }
                })
        });
        if commit && let (Some(mut guard), Some(staged)) = (guard, staged) {
            if failed {
                self.retire(instance.as_ref().expect("captured instance"));
            } else {
                *guard = staged;
            }
        }
    }
}
impl Client {
    pub fn gossip_cache(&self) -> GossipCache {
        self.shared.gossip.clone()
    }
    pub fn prepare_received(&self, transaction: Arc<Signed>) -> Result<Received, Error> {
        if !self.shared.lock().info.accepting {
            return Err(Error::Stopped);
        }
        // One actual check records the miss before admission. No database,
        // validation or cache guard is retained by the continuation.
        if self.shared.gossip.check(transaction.hash()) {
            self.push(transaction, Event::Received, true)
                .map(Received::Cached)
        } else {
            Ok(Received::Miss(ReceivedMiss {
                client: self.clone(),
                transaction,
            }))
        }
    }
    pub fn receive(&self, transaction: Arc<Signed>) -> Result<Ticket<Submission>, Error> {
        match self.prepare_received(transaction)? {
            Received::Cached(ticket) => Ok(ticket),
            Received::Miss(pending) => pending.submit(),
        }
    }
}

// Neither decision nor token is Clone. A miss can only resume on its captured
// worker and transaction; it cannot perform another cache lookup or rebind.
pub enum Received {
    Cached(Ticket<Submission>),
    Miss(ReceivedMiss),
}
pub struct ReceivedMiss {
    client: Client,
    transaction: Arc<Signed>,
}
// This token retains no view, writer, cache lock or configuration lock. It is
// permanently tied to the exact client and captured admission; consuming it
// cannot consult the cache or bind a replacement worker.
pub struct PreparedReceived {
    client: Client,
    admission: ae_mempool::pool::PreparedPush,
    bytes: usize,
    event_bytes: usize,
}
impl PreparedReceived {
    pub fn submit(self) -> Result<Ticket<Submission>, Error> {
        let Self {
            client,
            admission,
            bytes,
            event_bytes,
        } = self;
        let shared = Arc::downgrade(&client.shared);
        client.submit(bytes, move |service| {
            let transaction = admission.transaction().clone();
            let submission = service.submit_prepared(admission)?;
            let shared = shared
                .upgrade()
                .expect("executing worker owns shared state");
            let mut control = shared.lock();
            control.info.pool = service.inspection();
            control.feed.publish(transaction, &submission, event_bytes);
            shared.signal(&mut control);
            Ok(submission)
        })
    }
}
impl ReceivedMiss {
    pub fn prepare_call(self) -> Result<PreparedReceived, Error> {
        let client = self.client;
        // Encoding and admission are inside the jobs callback, but outside the
        // mutation mailbox and its five-second call timeout.
        let encoded = client.tx_bytes(&self.transaction)?;
        let config = client
            .shared
            .caller_config
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let db = client.shared.database.upgrade().ok_or(Error::Stopped)?;
        let admission =
            Service::prepare_received(&db, &client.shared.network, &config, self.transaction)?;
        // The captured arbitrary-precision TTL is bounded by policy limits and
        // charged to the existing storage mailbox budget, not an extra inbox.
        let bytes = admission
            .retained_bytes()
            .and_then(|n| n.checked_add(BASE_WEIGHT))
            .ok_or(Error::RequestTooLarge)?
            .max(encoded);
        if bytes > client.shared.settings.single_request_bytes {
            return Err(Error::RequestTooLarge);
        }
        Ok(PreparedReceived {
            client,
            admission,
            bytes,
            event_bytes: encoded,
        })
    }
    pub fn submit(self) -> Result<Ticket<Submission>, Error> {
        self.client.push(self.transaction, Event::Received, false)
    }
}
#[cfg(test)]
mod tests;
