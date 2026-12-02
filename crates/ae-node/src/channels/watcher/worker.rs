use super::*;
use ae_chain::{
    channel::{events as txlog, history::index::Index},
    publication::{BlockInfo, Effect, Payload},
};
use ae_execution::transactions;
use ae_sync::chain;
use ae_types::Hash256;
use std::{collections::BTreeSet, sync::Weak, time::Duration};
mod scheduling;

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
    position: Status,
    wake: Arc<Notify>,
    clients: BTreeMap<u64, Slot>,
    log: txlog::Log,
    index: Index,
    reports: report::Log<u64>,
    heights: BTreeMap<[u8; 32], u64>,
    last_top: Option<Hash256>,
    bytes: Arc<Semaphore>,
    requests: schedule::Table,
    locations: schedule::Cache<Option<read::Location>>,
    cached_states: BTreeSet<[u8; 32]>,
}
impl Worker {
    pub fn new(
        parent: runtime::Handle,
        importer: Weak<chain::Importer>,
        source: events::Reader,
        cursor: events::Cursor,
        position: Status,
        wake: Arc<Notify>,
    ) -> Self {
        Self {
            parent,
            importer,
            source,
            cursor,
            position,
            wake,
            clients: BTreeMap::new(),
            log: Default::default(),
            index: Default::default(),
            reports: Default::default(),
            heights: BTreeMap::new(),
            last_top: None,
            bytes: Arc::new(Semaphore::new(CALLBACK_BYTES)),
            requests: Default::default(),
            locations: Default::default(),
            cached_states: Default::default(),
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
        let mut registrations = vec![];
        self.clients.retain(|id, slot| {
            if slot.sender.is_closed() {
                removed.extend(slot.subscriptions.keys().copied());
                registrations.extend(slot.subscriptions.keys().map(|channel| (*id, *channel)));
                return false;
            }
            slot.subscriptions.retain(|channel, subscription| {
                let live = subscription.active.load(Ordering::Acquire);
                if !live {
                    removed.insert(*channel);
                    registrations.push((*id, *channel));
                }
                live
            });
            true
        });
        // Native delete_pid clears shared history/state-height entries even if
        // another registered client watches the same channel.
        for (id, channel) in registrations {
            self.requests.remove_registration(channel, id);
        }
        for channel in removed {
            self.cached_states.remove(&channel);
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
                requests,
                _input,
            } => {
                if reply.is_closed() {
                    return Ok(());
                }
                if self.position.tip.is_none() || self.position.revision != fence {
                    let _ = reply.send(Err(Error::Unavailable));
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
                if let Err(error) = self.requests.store_many(channel, id, requests) {
                    let _ = reply.send(Err(error.into()));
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
                let _ = reply.send(Ok((
                    Position {
                        source: self.cursor.clone(),
                        status: self.position,
                    },
                    active,
                )));
            }
            Command::Request {
                id,
                channel,
                request,
                _input,
                reply,
            } => {
                if reply.is_closed() {
                    return Ok(());
                }
                let Some(slot) = self
                    .clients
                    .get_mut(&id)
                    .filter(|s| s.subscriptions.contains_key(&channel))
                else {
                    let _ = reply.send(Err(Error::UnknownChannel));
                    return Ok(());
                };
                let watch = matches!(request, Request::Watch);
                let result = self
                    .requests
                    .store(channel, id, request)
                    .map(|_| fence)
                    .map_err(Error::from);
                if result.is_ok() && watch {
                    slot.subscriptions
                        .get_mut(&channel)
                        .expect("registered")
                        .closed = report::CloseInfo {
                        extra: None,
                        fields: None,
                        closed_at: None,
                    };
                }
                let _ = reply.send(result);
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
            self.position = Status {
                revision: payload.change().revision,
                tip: Some(payload.change().new_tip),
            };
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
}
