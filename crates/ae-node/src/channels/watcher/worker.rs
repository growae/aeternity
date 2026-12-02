use super::*;
use ae_chain::{
    channel::{events as txlog, history::index::Index},
    publication::{BlockInfo, Effect, Payload},
};
use ae_execution::transactions;
use ae_sync::chain;
use ae_types::Hash256;
use std::{collections::BTreeSet, sync::Weak, time::Duration};

struct Subscription {
    active: Arc<AtomicBool>,
    _permit: OwnedSemaphorePermit,
    closed: report::CloseInfo<()>,
}
struct Slot {
    sender: mpsc::Sender<Delivery>,
    failure: signal::Sender<Option<Error>>,
    _permit: Arc<OwnedSemaphorePermit>,
    subscriptions: BTreeMap<[u8; 32], Subscription>,
}
pub(super) struct Worker {
    parent: runtime::Handle,
    importer: Weak<chain::Importer>,
    source: events::Reader,
    cursor: events::Cursor,
    wake: Arc<Notify>,
    clients: BTreeMap<u64, Slot>,
    log: txlog::Log,
    index: Index,
    reports: report::Log<u64>,
    heights: BTreeMap<[u8; 32], u64>,
    last_top: Option<Hash256>,
    bytes: Arc<Semaphore>,
}
impl Worker {
    pub fn new(
        parent: runtime::Handle,
        importer: Weak<chain::Importer>,
        source: events::Reader,
        cursor: events::Cursor,
        wake: Arc<Notify>,
    ) -> Self {
        Self {
            parent,
            importer,
            source,
            cursor,
            wake,
            clients: BTreeMap::new(),
            log: Default::default(),
            index: Default::default(),
            reports: Default::default(),
            heights: BTreeMap::new(),
            last_top: None,
            bytes: Arc::new(Semaphore::new(CALLBACK_BYTES)),
        }
    }
    pub async fn run(
        mut self,
        mut commands: mpsc::Receiver<Command>,
        mut stop: signal::Receiver<bool>,
    ) {
        let result = tokio::select! {
            biased;
            _ = async { while !*stop.borrow_and_update() { if stop.changed().await.is_err() { break; } } } => Err(Error::Unavailable),
            result = self.work(&mut commands) => result,
        };
        let error = result.err().unwrap_or(Error::Unavailable);
        for slot in self.clients.values() {
            slot.failure.send_replace(Some(error.clone()));
        }
    }
    async fn work(&mut self, commands: &mut mpsc::Receiver<Command>) -> Result<(), Error> {
        loop {
            watch::live(&self.parent, &self.importer)?;
            self.cleanup();
            // At most one publication between command checks. A command is
            // fenced against the source before changing the subscription set.
            match commands.try_recv() {
                Ok(command) => {
                    self.command(command).await?;
                    continue;
                }
                Err(mpsc::error::TryRecvError::Disconnected) => return Ok(()),
                Err(mpsc::error::TryRecvError::Empty) => {}
            }
            if self.step().await? {
                tokio::task::yield_now().await;
                continue;
            }
            let wake = self.wake.clone();
            tokio::select! {
                command = commands.recv() => match command { Some(command) => self.command(command).await?, None => return Ok(()) },
                _ = wake.notified() => (),
                _ = tokio::time::sleep(Duration::from_millis(25)) => (),
            }
        }
    }
    fn cleanup(&mut self) {
        let mut removed = BTreeSet::new();
        self.clients.retain(|_, slot| {
            if slot.sender.is_closed() {
                removed.extend(slot.subscriptions.keys().copied());
                return false;
            }
            slot.subscriptions.retain(|channel, subscription| {
                let live = subscription.active.load(Ordering::Acquire);
                if !live {
                    removed.insert(*channel);
                }
                live
            });
            true
        });
        // Native delete_pid clears shared history/state-height entries even if
        // another registered client watches the same channel.
        for channel in removed {
            self.index.remove_channel(channel);
            self.heights.remove(&channel);
        }
    }
    fn registered(&self, channel: &[u8; 32]) -> bool {
        self.clients
            .values()
            .any(|slot| slot.subscriptions.contains_key(channel))
    }
    async fn command(&mut self, command: Command) -> Result<(), Error> {
        let fence = self.source.cursor().revision();
        while self.cursor.revision() < fence {
            self.step().await?;
        }
        self.cleanup();
        match command {
            Command::Open {
                id,
                sender,
                failure,
                permit,
                reply,
            } => {
                if reply.is_closed() || sender.is_closed() {
                    return Ok(());
                }
                self.clients.insert(
                    id,
                    Slot {
                        sender,
                        failure,
                        _permit: permit,
                        subscriptions: BTreeMap::new(),
                    },
                );
                let _ = reply.send(());
            }
            Command::Register {
                id,
                channel,
                permit,
                reply,
            } => {
                if reply.is_closed() {
                    return Ok(());
                }
                let Some(slot) = self.clients.get_mut(&id) else {
                    let _ = reply.send(Err(Error::Unavailable));
                    return Ok(());
                };
                if slot.subscriptions.contains_key(&channel) {
                    let _ = reply.send(Err(Error::AlreadyRegistered));
                    return Ok(());
                }
                let active = Active {
                    live: Arc::new(AtomicBool::new(true)),
                    wake: self.wake.clone(),
                };
                slot.subscriptions.insert(
                    channel,
                    Subscription {
                        active: active.live.clone(),
                        _permit: permit,
                        closed: report::CloseInfo {
                            extra: None,
                            fields: None,
                            closed_at: None,
                        },
                    },
                );
                // An unreceived reply drops Active, undoing the registration.
                let _ = reply.send(Ok((fence, active)));
            }
            Command::Barrier { reply } => {
                let _ = reply.send(fence);
            }
        }
        Ok(())
    }
    async fn step(&mut self) -> Result<bool, Error> {
        let batch = self.source.after(&self.cursor, 1).map_err(Error::Source)?;
        for payload in &batch.records {
            self.publication(payload).await?;
        }
        self.cursor = batch.cursor;
        if batch.closed {
            return Err(Error::Unavailable);
        }
        Ok(!batch.records.is_empty())
    }
    async fn publication(&mut self, payload: &Payload) -> Result<(), Error> {
        for effect in payload.effects() {
            match effect {
                Effect::Transaction { block, event, .. } => {
                    if let transactions::Event::Channel {
                        channel,
                        transaction_hash,
                        transaction_type,
                    } = &event.value
                        && self.registered(channel)
                    {
                        self.log
                            .record(
                                block.hash,
                                txlog::Event {
                                    channel: *channel,
                                    transaction: *transaction_hash,
                                    kind: *transaction_type,
                                },
                            )
                            .map_err(|_| Error::Capacity)?;
                    }
                }
                Effect::TopChanged(top) => self.top(top, payload).await?,
                Effect::Reverted(change) => {
                    let hash = change.new_tip;
                    let top = read::job(&self.parent, &self.importer, 1 << 20, move |view| {
                        read::metadata(view, hash)
                    })
                    .await?;
                    self.top(top, payload).await?;
                }
                _ => {}
            }
        }
        Ok(())
    }
    async fn top(&mut self, top: BlockInfo, payload: &Payload) -> Result<(), Error> {
        self.cleanup();
        if self.clients.values().all(|s| s.subscriptions.is_empty()) {
            self.last_top = None;
            return Ok(());
        }
        let fork = self.last_top.is_some_and(|last| last != top.previous);
        let events = if fork {
            vec![]
        } else {
            self.log.for_block(top.hash).unwrap_or(&[]).to_vec()
        };
        let channels: BTreeSet<_> = if fork {
            // Change.ancestor is relative to the actual previous selected tip.
            // When it does not describe our last observed tip, audit all states.
            let ancestor = (self.last_top == payload.change().old_tip)
                .then_some(payload.change().ancestor)
                .flatten();
            if let Some(ancestor) = ancestor {
                let height = read::job(&self.parent, &self.importer, 1 << 20, move |view| {
                    Ok(read::metadata(view, ancestor)?.height)
                })
                .await?;
                let channels: Vec<_> = self
                    .heights
                    .iter()
                    .filter_map(|(ch, at)| (*at >= height).then_some(*ch))
                    .collect();
                self.index.trim_after(&channels, &height.into());
                channels.into_iter().collect()
            } else if self.heights.is_empty() {
                BTreeSet::new()
            } else {
                self.clients
                    .values()
                    .flat_map(|slot| slot.subscriptions.keys().copied())
                    .collect()
            }
        } else {
            events
                .iter()
                .filter(|e| self.registered(&e.channel))
                .map(|e| e.channel)
                .collect()
        };
        for channel in channels {
            if !self.registered(&channel) {
                continue;
            }
            let index = self.index.clone();
            let selected = events
                .iter()
                .filter(|e| e.channel == channel)
                .copied()
                .collect();
            let revision = payload.change().revision;
            let resolved = read::job(&self.parent, &self.importer, 64 << 20, move |view| {
                read::query(view, revision, top, channel, index, selected)
            })
            .await?;
            self.index = resolved.index;
            self.cleanup();
            if !self.registered(&channel) {
                continue;
            }
            if !resolved.notifications.is_empty() {
                self.heights.insert(channel, top.height);
            }
            for (notification, bytes) in resolved.notifications {
                self.deliver(channel, notification, bytes);
            }
        }
        self.last_top = Some(top.hash);
        Ok(())
    }
    fn deliver(&mut self, channel: [u8; 32], notification: Notification, bytes: usize) {
        let mut failed = vec![];
        for (&id, slot) in &mut self.clients {
            let Some(subscription) = slot.subscriptions.get_mut(&channel) else {
                continue;
            };
            if !subscription.active.load(Ordering::Acquire) || slot.sender.is_closed() {
                continue;
            }
            let key = report::Key {
                channel,
                client: id,
            };
            let send = |notification| {
                let permit = self
                    .bytes
                    .clone()
                    .try_acquire_many_owned(bytes as u32)
                    .map_err(|_| Error::Capacity)?;
                slot.sender
                    .try_send(Delivery {
                        notification,
                        _bytes: permit,
                    })
                    .map_err(|_| Error::Capacity)
            };
            let result = match &notification {
                Notification::Change(change) => {
                    self.reports.deliver(key, change.transaction_hash(), || {
                        send(notification.clone())
                    })
                }
                Notification::Closed { report, .. } => self.reports.closed(
                    key,
                    &mut subscription.closed,
                    report.fields.clone(),
                    report.transaction.clone(),
                    |report| send(Notification::Closed { channel, report }),
                ),
            };
            if let Err(error) = result {
                slot.failure.send_replace(Some(error));
                failed.push(id);
            }
        }
        for id in failed {
            if let Some(slot) = self.clients.remove(&id) {
                for channel in slot.subscriptions.keys() {
                    self.index.remove_channel(*channel);
                    self.heights.remove(channel);
                }
            }
        }
    }
}
