use super::super::watcher::{self, Notification, Request};
use super::*;
#[cfg(test)]
mod tests;
use std::collections::{BTreeMap, BTreeSet};

pub(super) struct Registered {
    pub monitor: core::Monitor,
    pub active: Arc<Active>,
}
#[derive(Default)]
struct WatchState {
    registered: AtomicBool,
    confirmed: AtomicBool,
    failure: Mutex<Option<watcher::Error>>,
}
struct CloseWatch {
    state: Arc<WatchState>,
    task: Option<tokio::task::JoinHandle<()>>,
}
impl CloseWatch {
    fn stop(&mut self, executor: &tokio::runtime::Handle) {
        if let Some(task) = self.task.take() {
            task.abort();
            // This runs on the cache's dedicated thread. Joining releases the
            // task's client and runtime/database ownership before reporting
            // cache retirement or node shutdown complete.
            let _ = executor.block_on(task);
        }
    }
}
impl Drop for CloseWatch {
    fn drop(&mut self) {
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}
pub(super) struct Worker {
    pub cache: Stored,
    pub owners: BTreeMap<Id, Registered>,
    watches: BTreeMap<[u8; 32], CloseWatch>,
    parent: runtime::Handle,
    executor: tokio::runtime::Handle,
    failure: Option<Arc<Error>>,
}
impl Worker {
    pub fn admit(&self, id: Id) -> Result<(), Error> {
        if self.owners.contains_key(&id) {
            return Err(Error::AlreadyOwned);
        }
        let channels: BTreeSet<_> = self
            .owners
            .keys()
            .map(|id| id.channel)
            .chain(self.watches.keys().copied())
            .collect();
        if !channels.contains(&id.channel) && channels.len() >= OWNERS {
            return Err(Error::Capacity);
        }
        Ok(())
    }
    pub fn status(&self, channel: [u8; 32]) -> Result<Status, Error> {
        let watch = self.watches.get(&channel);
        let failure = watch
            .and_then(|w| {
                w.state
                    .failure
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone()
            })
            .map(|e| Arc::new(Error::Watcher(e)));
        Ok(Status {
            state: self.cache.status(channel)?,
            close_watch_registered: watch
                .is_some_and(|w| w.state.registered.load(Ordering::Acquire)),
            close_watch_pending: watch.is_some(),
            last_failure: failure.or_else(|| self.failure.clone()),
        })
    }
    pub fn delete(&mut self, channel: [u8; 32]) -> Result<(), Error> {
        let effect = self.cache.delete_channel(channel)?;
        self.owners.retain(|id, owner| {
            if id.channel == channel {
                owner.active.live.store(false, Ordering::Release);
                false
            } else {
                true
            }
        });
        self.effect(effect);
        Ok(())
    }
    pub fn effect(&mut self, effect: core::Effect) {
        match effect {
            core::Effect::StopCloseWatch { channel } => {
                if let Some(mut watch) = self.watches.remove(&channel) {
                    watch.stop(&self.executor);
                }
            }
            core::Effect::StartCloseWatch {
                channel,
                minimum_depth,
            } => {
                if self.watches.contains_key(&channel) {
                    return;
                }
                let state = Arc::new(WatchState::default());
                let task = self.executor.spawn(close_watch(
                    self.parent.clone(),
                    channel,
                    minimum_depth,
                    state.clone(),
                ));
                self.watches.insert(
                    channel,
                    CloseWatch {
                        state,
                        task: Some(task),
                    },
                );
            }
        }
    }
    fn confirmed(&mut self) {
        let channels: Vec<_> = self
            .watches
            .iter()
            .filter(|(_, w)| w.state.confirmed.load(Ordering::Acquire))
            .map(|(id, _)| *id)
            .collect();
        for channel in channels {
            if let Err(error) = self.delete(channel) {
                self.failure = Some(Arc::new(error));
            }
        }
    }
    fn sweep(&mut self) {
        self.confirmed();
        let retired: Vec<_> = self
            .owners
            .iter()
            .filter(|(_, o)| !o.active.live.load(Ordering::Acquire))
            .map(|(id, o)| (*id, o.monitor))
            .collect();
        for (id, monitor) in retired {
            match self
                .cache
                .down(monitor, self.watches.contains_key(&id.channel))
            {
                Ok(effect) => {
                    self.owners.remove(&id);
                    if let Some(effect) = effect {
                        self.effect(effect);
                    }
                }
                Err(error) => {
                    self.failure = Some(Arc::new(error.into()));
                }
            }
        }
    }
}
async fn close_watch(
    parent: runtime::Handle,
    channel: [u8; 32],
    minimum_depth: u64,
    state: Arc<WatchState>,
) {
    loop {
        let result = async {
            let mut client = parent
                .watch_channels(Instant::now() + Duration::from_secs(5))
                .await?;
            client
                .register_requests(
                    channel,
                    vec![Request::Close {
                        minimum_depth: minimum_depth.into(),
                    }],
                    Instant::now() + Duration::from_secs(5),
                )
                .await?;
            state.registered.store(true, Ordering::Release);
            *state.failure.lock().unwrap_or_else(|e| e.into_inner()) = None;
            loop {
                match client.recv(Instant::now() + Duration::from_secs(5)).await {
                    Ok(Notification::MinimumDepth {
                        channel: got,
                        transaction: None,
                        tag,
                    }) if got == channel && tag == "close" => return Ok(()),
                    Ok(_) | Err(watcher::Error::Timeout) => (),
                    Err(e) => return Err(e),
                }
            }
        }
        .await;
        state.registered.store(false, Ordering::Release);
        match result {
            Ok(()) => {
                state.confirmed.store(true, Ordering::Release);
                return;
            }
            Err(e) => {
                *state.failure.lock().unwrap_or_else(|e| e.into_inner()) = Some(e);
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}
pub(super) fn run(
    parent: runtime::Handle,
    importer: Weak<ae_sync::chain::Importer>,
    database: Arc<ae_storage::Database>,
    executor: tokio::runtime::Handle,
    closed: Arc<AtomicBool>,
    receiver: mpsc::Receiver<Task>,
) -> Result<(), Failure> {
    let writer = match Writer::start(database, Default::default()) {
        Ok(writer) => writer,
        Err(error) => {
            let failure = Failure::without_recovery(Error::Storage(error));
            for _ in 0..JOBS {
                let Ok(task) = receiver.try_recv() else {
                    break;
                };
                task(Err(Error::Failed(failure.clone())));
            }
            return Err(failure);
        }
    };
    let mut worker = Worker {
        cache: Stored::new(writer, Default::default()),
        owners: BTreeMap::new(),
        watches: BTreeMap::new(),
        parent,
        executor,
        failure: None,
    };
    // The supervisor owns accepted RAM state, writer lease, actor guards and
    // the mailbox. Only the borrowed work invocation unwinds on a worker fault.
    // Reusing this owner also prevents uncertain writes from being retried by
    // constructing a second writer or recreating a task whose reply was lost.
    loop {
        if closed.load(Ordering::Acquire) || watch::live(&worker.parent, &importer).is_err() {
            break;
        }
        let invocation = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            worker.sweep();
            match receiver.recv_timeout(Duration::from_millis(50)) {
                Ok(task) => {
                    if closed.load(Ordering::Acquire)
                        || watch::live(&worker.parent, &importer).is_err()
                    {
                        task(Err(Error::Closed));
                        return false;
                    }
                    worker.sweep();
                    task(Ok(&mut worker));
                    true
                }
                Err(mpsc::RecvTimeoutError::Timeout) => true,
                Err(mpsc::RecvTimeoutError::Disconnected) => false,
            }
        }));
        match invocation {
            Ok(true) => (),
            Ok(false) => break,
            Err(_) => {
                worker.failure = Some(Arc::new(Error::WorkerPanic));
                if !worker.parent.information.channel_services.restart_worker() {
                    break;
                }
            }
        }
    }
    // Producers racing retirement cannot prolong this drain indefinitely.
    for _ in 0..JOBS {
        let Ok(task) = receiver.try_recv() else {
            break;
        };
        // A faulty abandoned task cannot bypass the retained-state flush.
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            task(Err(Error::Closed));
        }));
    }
    // Freeze confirmation state and join every task before the final delete
    // decision. A callback that completed during retirement must be included.
    for watch in worker.watches.values_mut() {
        watch.stop(&worker.executor);
    }
    let confirmed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| worker.confirmed()));
    if confirmed.is_err() {
        worker.failure = Some(Arc::new(Error::WorkerPanic));
    }
    for owner in worker.owners.values() {
        owner.active.live.store(false, Ordering::Release);
    }
    let deletes: Vec<_> = worker
        .watches
        .iter()
        .filter(|(_, w)| w.state.confirmed.load(Ordering::Acquire))
        .map(|(channel, _)| *channel)
        .collect();
    worker.watches.clear();
    if !deletes.is_empty() || confirmed.is_err() {
        // A confirmed close whose deletion failed must be retried before any
        // remaining state is flushed; do not resurrect it during shutdown.
        return Err(Failure::retaining(
            worker.failure.unwrap_or_else(|| Arc::new(Error::Closed)),
            worker.cache,
            deletes,
        ));
    }
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| worker.cache.flush())) {
        Ok(Ok(())) => Ok(()),
        Ok(Err(error)) => Err(Failure::retaining(Error::from(error), worker.cache, vec![])),
        Err(_) => Err(Failure::retaining(Error::WorkerPanic, worker.cache, vec![])),
    }
}
