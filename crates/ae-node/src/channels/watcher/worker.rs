use super::*;
use ae_chain::{
    channel::{events as txlog, history::index::Index},
    publication::{BlockInfo, Effect, Payload},
};
use ae_execution::transactions;
use ae_sync::chain;
use ae_types::Hash256;
use futures_util::FutureExt;
use std::{collections::BTreeSet, sync::Weak, time::Duration};
mod progress;
mod scheduling;
use progress::Progress;
#[cfg(test)]
pub(super) mod tests;

struct Subscription {
    active: Arc<AtomicBool>,
    _permit: OwnedSemaphorePermit,
    closed: report::CloseInfo<()>,
}
struct Slot {
    sender: mpsc::Sender<Delivery>,
    failure: signal::Sender<Option<Error>>,
    interruptions: signal::Sender<Option<Arc<Interruption>>>,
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
        // Retained tables, admitted commands and partial publication progress
        // outlive the borrowed execution future which can unwind on a fault.
        let mut progress = Progress::default();
        let result = loop {
            let result = tokio::select! {
                biased;
                _ = async { while !*stop.borrow_and_update() { if stop.changed().await.is_err() { break; } } } => break Err(Error::Unavailable),
                result = std::panic::AssertUnwindSafe(self.work(&mut commands, &mut progress)).catch_unwind() => result,
            };
            match result {
                // The shared executor reports an unwound read job as a typed
                // fault. Importer/write uncertainty is RecoveryRequired and
                // remains terminal, as do missing data and source integrity
                // errors. A pure read can resume the retained request pass.
                Ok(Err(Error::Runtime(error)))
                    if matches!(
                        error.as_ref(),
                        watch::Error::Importer(chain::Error::WorkerPanicked)
                    ) => {}
                Ok(result) => break result,
                Err(_) => {}
            }
            if !self.parent.information.channel_services.restart_worker() {
                break Err(Error::Unavailable);
            }
            // Keep the current pass's observations and delivery cursor
            // until it completes, then reset only volatile OTP caches.
            progress.reset = true;
        };
        let error = result.err().unwrap_or(Error::Unavailable);
        for slot in self.clients.values() {
            slot.failure.send_replace(Some(error.clone()));
        }
    }
    async fn work(
        &mut self,
        commands: &mut mpsc::Receiver<Command>,
        progress: &mut Progress,
    ) -> Result<(), Error> {
        loop {
            watch::live(&self.parent, &self.importer)?;
            self.cleanup();
            if progress.publication.is_some() {
                self.step(progress).await?;
            }
            if progress.reset {
                self.reset_volatile();
                progress.reset = false;
            }
            if let Some((_, fence)) = progress.command.as_ref() {
                let fence = *fence;
                while self.cursor.revision() < fence {
                    self.step(progress).await?;
                }
                self.cleanup();
                // Mutation/reply has no await. Once taken it is never replayed,
                // even if the caller loses its reply after the mutation.
                let (command, fence) = progress.command.take().expect("admitted command");
                self.command(command, fence)?;
                continue;
            }
            // At most one publication between command checks. A command is
            // fenced against the source before changing the subscription set.
            #[cfg(test)]
            self.probe(tests::Point::BeforePoll).await;
            match commands.try_recv() {
                Ok(command) => {
                    progress.command = Some((command, self.source.cursor().revision()));
                    continue;
                }
                Err(mpsc::error::TryRecvError::Disconnected) => return Ok(()),
                Err(mpsc::error::TryRecvError::Empty) => {}
            }
            if self.step(progress).await? {
                tokio::task::yield_now().await;
                continue;
            }
            let wake = self.wake.clone();
            tokio::select! {
                command = commands.recv() => match command { Some(command) => progress.command = Some((command, self.source.cursor().revision())), None => return Ok(()) },
                _ = wake.notified() => (),
                _ = tokio::time::sleep(Duration::from_millis(25)) => (),
            }
        }
    }
    fn reset_volatile(&mut self) {
        self.log = Default::default();
        self.reports = Default::default();
        self.last_top = None;
        self.locations = Default::default();
        self.cached_states.clear();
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
    fn command(&mut self, command: Command, fence: u64) -> Result<(), Error> {
        match command {
            Command::Open {
                id,
                sender,
                failure,
                interruptions,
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
                        interruptions,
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
                        interruptions: slot
                            .interruptions
                            .borrow()
                            .as_ref()
                            .map_or(0, |i| i.failures),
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
            Command::Barrier { id, reply } => {
                let result = self
                    .clients
                    .get(&id)
                    .map(|slot| super::Progress {
                        observed: self.position,
                        interruption: slot.interruptions.borrow().clone(),
                    })
                    .ok_or(Error::Unavailable);
                let _ = reply.send(result);
            }
            #[cfg(test)]
            Command::Probe(probe) => probe(self),
        }
        Ok(())
    }
    async fn publication(&mut self, publication: &mut progress::Publication) -> Result<(), Error> {
        let payload = &publication.payload;
        for (offset, effect) in payload.effects().enumerate().skip(publication.effect) {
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
                Effect::TopChanged(top) => self.top(top, payload, &mut publication.top).await?,
                Effect::Reverted(change) => {
                    let hash = change.new_tip;
                    let top = read::job(&self.parent, &self.importer, 1 << 20, move |view| {
                        read::metadata(view, hash)
                    })
                    .await?;
                    self.top(top, payload, &mut publication.top).await?;
                }
                _ => {}
            }
            publication.effect = offset + 1;
            publication.top = None;
        }
        Ok(())
    }
}
