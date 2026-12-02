use super::super::watcher::{self, Notification, Request};
use super::*;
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
    task: tokio::task::JoinHandle<()>,
}
impl Drop for CloseWatch {
    fn drop(&mut self) {
        self.task.abort();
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
                self.watches.remove(&channel);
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
                self.watches.insert(channel, CloseWatch { state, task });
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
    loop {
        if closed.load(Ordering::Acquire) || watch::live(&worker.parent, &importer).is_err() {
            break;
        }
        worker.sweep();
        match receiver.recv_timeout(Duration::from_millis(50)) {
            Ok(task) => {
                if closed.load(Ordering::Acquire) || watch::live(&worker.parent, &importer).is_err()
                {
                    task(Err(Error::Closed));
                    break;
                }
                worker.sweep();
                task(Ok(&mut worker));
            }
            Err(mpsc::RecvTimeoutError::Timeout) => (),
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
        }
    }
    // Producers racing retirement cannot prolong this drain indefinitely.
    for _ in 0..JOBS {
        let Ok(task) = receiver.try_recv() else {
            break;
        };
        task(Err(Error::Closed));
    }
    worker.confirmed();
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
    if !deletes.is_empty() {
        // A confirmed close whose deletion failed must be retried before any
        // remaining state is flushed; do not resurrect it during shutdown.
        return Err(Failure::retaining(
            worker.failure.unwrap_or_else(|| Arc::new(Error::Closed)),
            worker.cache,
            deletes,
        ));
    }
    match worker.cache.flush() {
        Ok(()) => Ok(()),
        Err(error) => Err(Failure::retaining(Error::from(error), worker.cache, vec![])),
    }
}
