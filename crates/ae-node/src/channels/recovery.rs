use super::run_limit::RunLimit;
// aesc_fsm:prepare_initial_state / check_chain_before_reestablish, fa2a6d7.
// Copyright (c) Aeternity developers. ISC notice: repository LICENSE.
use super::{authentication, client, execution, restore::Restored, watch};
use crate::runtime;
use ae_chain::{
    channel::{self, execution as ledger, history},
    repository::{self as repo, Read, View, point},
};
use ae_channels::{noise::Role, routing::Initiator};
use ae_execution::channels::{
    recovery as core,
    state::{Signed, State},
};
use ae_storage::Snapshot;
use ae_sync::chain;
use ae_types::{Hash256, work::Control};
use std::{
    collections::VecDeque,
    sync::{Arc, Weak},
};
use tokio::{
    sync::{OwnedSemaphorePermit, watch as signal},
    task::JoinHandle,
    time::{Instant, timeout_at},
};

#[derive(Debug)]
pub enum Error {
    Configuration,
    Capacity,
    Timeout,
    Stopped,
    Completed,
    Task,
    Binding,
    SnapshotChanged,
    NativeException,
    Node(watch::Error),
    Repository(repo::Error),
    Channel(channel::Error),
    History(history::Error),
    State(ae_execution::channels::state::Error),
    Payload(ae_execution::channels::Error),
    Execution(ledger::Error),
    Client(client::Error),
    Cache(super::cache::Error),
}
#[derive(Clone, Copy)]
pub struct Config {
    pub execution: execution::Limits,
    pub page_blocks: usize,
    pub page_transactions: usize,
    pub page_results: usize,
    pub maximum_entries: usize,
    pub maximum_pages: usize,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            execution: Default::default(),
            page_blocks: 128,
            page_transactions: 1024,
            page_results: 256,
            maximum_entries: 32768,
            maximum_pages: 16384,
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Next {
    AwaitingConnect,
    AwaitingReestablish,
}
#[derive(Debug, Clone, Copy)]
pub struct Anchor {
    pub tip: Hash256,
    pub revision: u64,
    source: u64,
}
impl Anchor {
    pub(super) fn check<S: Read>(&self, view: &View<S>) -> Result<(), Error> {
        if self.source != view.source().source_id()
            || !view.is_canonical(self.tip).map_err(Error::Repository)?
        {
            return Err(Error::SnapshotChanged);
        }
        Ok(())
    }
}
struct Prepared {
    anchor: Anchor,
    channel: channel::Channel,
    cursor: history::Cursor,
}
struct Pending {
    signed: Arc<Signed>,
    state: Arc<State>,
    report: &'static str,
    stop: bool,
}
// The stable cache stays unchanged until the later reconnect publication. This
// owner keeps the live replay ledger, history position and undelivered report.
pub struct Session {
    parent: runtime::Handle,
    importer: Weak<chain::Importer>,
    restored: Restored,
    cached_base: Arc<State>,
    config: Config,
    weight: usize,
    prepared: Option<Prepared>,
    entries: VecDeque<history::Entry>,
    pages: usize,
    pending: Option<Pending>,
    replayed: usize,
    done: bool,
    slot: Arc<OwnedSemaphorePermit>,
}
pub struct Recovered {
    pub restored: Restored,
    pub cached_base: Arc<State>,
    pub channel: channel::Channel,
    pub anchor: Anchor,
    pub next: Next,
    pub replayed: usize,
}
pub enum Outcome {
    Recovered(Box<Recovered>),
    Interrupted { session: Box<Session>, error: Error },
}
pub struct Running {
    stop: signal::Sender<bool>,
    task: Option<JoinHandle<Outcome>>,
}
impl Running {
    pub fn stop(&self) {
        self.stop.send_replace(true);
    }
    // Observation timeout does not cancel or restart accepted replay work.
    pub async fn finish(&mut self, deadline: Instant) -> Result<Outcome, Error> {
        timeout_at(deadline, self.join())
            .await
            .map_err(|_| Error::Timeout)?
    }
    pub(super) async fn join(&mut self) -> Result<Outcome, Error> {
        let task = self.task.as_mut().ok_or(Error::Completed)?;
        let result = task.await;
        self.task = None;
        result.map_err(|_| Error::Task)
    }
}
impl Drop for Running {
    fn drop(&mut self) {
        self.stop();
    }
}
struct Cancel(Control);
impl Drop for Cancel {
    fn drop(&mut self) {
        self.0.cancel();
    }
}
impl runtime::Handle {
    pub fn start_channel_recovery(
        &self,
        restored: Restored,
        config: Config,
        deadline: Instant,
    ) -> Result<Running, Box<StartFailure>> {
        let mut owner = Some(restored);
        self.start_channel_recovery_retained(&mut owner, config, deadline)
            .map_err(|error| {
                Box::new(StartFailure {
                    error,
                    restored: owner.expect("rejected recovery retains its owner"),
                })
            })
    }
    pub fn start_channel_recovery_retained(
        &self,
        owner: &mut Option<Restored>,
        config: Config,
        deadline: Instant,
    ) -> Result<Running, Error> {
        self.start_recovery_with_limit(owner, config, RunLimit::Until(deadline))
    }
    pub(super) fn start_recovery_with_limit(
        &self,
        owner: &mut Option<Restored>,
        config: Config,
        limit: RunLimit,
    ) -> Result<Running, Error> {
        let deadline = limit.deadline();
        let restored = owner.as_ref().ok_or(Error::Binding)?;
        if self.information.channel_cache.is_closed() {
            return Err(Error::Cache(super::cache::Error::Closed));
        }
        let executor = tokio::runtime::Handle::try_current().map_err(|_| Error::Stopped)?;
        if deadline <= Instant::now() {
            return Err(Error::Timeout);
        }
        if !restored.owner.belongs_to(self) || !restored.reports.bound_to(&restored.owner) {
            return Err(Error::Binding);
        }
        let weight = execution::weight(config.execution).map_err(|_| Error::Configuration)?;
        if [
            config.page_blocks,
            config.page_transactions,
            config.page_results,
            config.maximum_entries,
            config.maximum_pages,
        ]
        .iter()
        .any(|n| *n == 0 || *n > 65536)
        {
            return Err(Error::Configuration);
        }
        let parent = self.clone().without_http();
        let importer = Arc::downgrade(
            &parent
                .importer()
                .ok_or(Error::Node(watch::Error::Unavailable))?,
        );
        watch::live(&parent, &importer).map_err(Error::Node)?;
        let slot = parent
            .information
            .channel_watches
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| Error::Capacity)?;
        let cached_base = restored.state.clone();
        Ok(Session {
            parent,
            importer,
            restored: owner.take().expect("validated restored owner"),
            cached_base,
            config,
            weight,
            prepared: None,
            entries: VecDeque::new(),
            pages: 0,
            pending: None,
            replayed: 0,
            done: false,
            slot: Arc::new(slot),
        }
        .spawn(executor, limit))
    }
}
impl Session {
    pub(super) async fn terminate(self, reason: client::ExitReason, deadline: Instant) {
        self.restored.terminate(reason, deadline).await;
    }
    pub fn state(&self) -> &Arc<State> {
        &self.restored.state
    }
    pub fn replayed(&self) -> usize {
        self.replayed
    }
    pub fn resume(self, deadline: Instant) -> Result<Running, Box<ResumeFailure>> {
        let mut owner = Some(self);
        Self::resume_retained(&mut owner, deadline).map_err(|error| {
            Box::new(ResumeFailure {
                error,
                session: owner.expect("rejected resume retains its owner"),
            })
        })
    }
    pub fn resume_retained(owner: &mut Option<Self>, deadline: Instant) -> Result<Running, Error> {
        let executor = tokio::runtime::Handle::try_current().map_err(|_| Error::Stopped)?;
        if deadline <= Instant::now() {
            return Err(Error::Timeout);
        }
        owner
            .as_ref()
            .ok_or(Error::Completed)?
            .check_resume(deadline)?;
        Ok(owner
            .take()
            .expect("validated resume")
            .spawn(executor, RunLimit::Until(deadline)))
    }
    fn check_resume(&self, deadline: Instant) -> Result<(), Error> {
        if deadline <= Instant::now() {
            return Err(Error::Timeout);
        }
        watch::live(&self.parent, &self.importer).map_err(Error::Node)?;
        self.restored
            .owner
            .observe()
            .check()
            .map_err(Error::Cache)?;
        Ok(())
    }
    pub(super) fn resume_service(self, duration: std::time::Duration) -> Running {
        self.spawn(
            tokio::runtime::Handle::current(),
            RunLimit::Service(duration),
        )
    }
    fn spawn(mut self, executor: tokio::runtime::Handle, limit: RunLimit) -> Running {
        let (stop, mut stopped) = signal::channel(false);
        let task = executor.spawn(async move {
            let result = tokio::select! {
                biased;
                _ = stopped.changed() => Err(Error::Stopped),
                _ = limit.expired() => Err(Error::Timeout),
                result = self.run(limit) => result,
            };
            match result {
                Ok(()) => {
                    let prepared = self.prepared.take().expect("completed preparation");
                    let next = match self.restored.options.role {
                        Role::Initiator => Next::AwaitingConnect,
                        Role::Responder => Next::AwaitingReestablish,
                    };
                    Outcome::Recovered(Box::new(Recovered {
                        restored: self.restored,
                        cached_base: self.cached_base,
                        channel: prepared.channel,
                        anchor: prepared.anchor,
                        next,
                        replayed: self.replayed,
                    }))
                }
                Err(error) => Outcome::Interrupted {
                    session: Box::new(self),
                    error,
                },
            }
        });
        Running {
            stop,
            task: Some(task),
        }
    }
    async fn query<T, F>(&self, deadline: Instant, f: F) -> Result<T, Error>
    where
        T: Send + 'static,
        F: FnOnce(
                &View<point::Meter<Snapshot<'_>>>,
                &authentication::Bound,
                &repo::Identity,
                &Control,
            ) -> Result<T, Error>
            + Send
            + 'static,
    {
        if deadline <= Instant::now() {
            return Err(Error::Timeout);
        }
        let importer = watch::live(&self.parent, &self.importer).map_err(Error::Node)?;
        let bound = self.parent.information.channel_watches.clone();
        let database = bound
            .database
            .upgrade()
            .ok_or(Error::Node(watch::Error::Unavailable))?;
        let execution = self.parent.information.channel_authentication.clone();
        let work = timeout_at(deadline, importer.service_work_wait(self.weight))
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(|e| Error::Node(watch::Error::Importer(e)))?;
        let cancel = Cancel(Control::new(move || Instant::now() >= deadline));
        let control = cancel.0.clone();
        let reads = self.config.execution.environment.reads;
        let slot = self.slot.clone();
        let job = work
            .submit(move || {
                let _slot = slot;
                control.check().map_err(|_| Error::Timeout)?;
                let raw = database.view().map_err(Error::Repository)?;
                if raw.identity() != &bound.identity {
                    return Err(Error::Binding);
                }
                let view = point::view(&raw, reads).map_err(Error::Repository)?;
                let result = f(&view, &execution, &bound.identity, &control)?;
                control.check().map_err(|_| Error::Timeout)?;
                Ok(result)
            })
            .map_err(|e| Error::Node(watch::Error::Importer(e)))?;
        let result = timeout_at(deadline, job.wait())
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(|e| Error::Node(watch::Error::Importer(e)))??;
        watch::live(&self.parent, &self.importer).map_err(Error::Node)?;
        if deadline <= Instant::now() {
            return Err(Error::Timeout);
        }
        Ok(result)
    }
    async fn run(&mut self, limit: RunLimit) -> Result<(), Error> {
        if let Some(initialization) = &mut self.restored.initialization {
            timeout_at(limit.deadline(), initialization.activated())
                .await
                .map_err(|_| Error::Timeout)?
                .map_err(|_| Error::Stopped)?;
        }
        self.check_cache(limit.deadline()).await?;
        if let Some(prepared) = &self.prepared {
            let anchor = prepared.anchor;
            self.query(limit.deadline(), move |view, _, _, _| anchor.check(view))
                .await?;
        }
        if self.prepared.is_none() {
            let id = self.restored.owner.id();
            let options = self.restored.options.clone();
            let state = self.restored.state.clone();
            let limits = self.config.execution;
            let stop = self
                .restored
                .reports
                .recovery_marker()
                .map_or(history::Stop::Block(None), |h| {
                    history::Stop::Transaction(Hash256(h))
                });
            self.prepared = Some(self.query(limit.deadline(), move |view, _, _, _| {
                state.serialize(limits.state).map_err(Error::State)?;
                state.latest_signed().map_err(Error::State)?;
                let channel = reader(view, limits)?.query(id.channel).map_err(Error::Channel)?;
                if !channel.peers().contains(&id.account)
                    || channel.responder.0 != options.responder
                    || matches!(options.initiator, Initiator::Exact(k) if k != channel.initiator.0)
                { return Err(Error::Binding); }
                let cursor = history::Cursor::committed(view, id.channel, stop, limits.environment.reads).map_err(Error::History)?;
                let anchor = Anchor { tip: cursor.tip(), revision: cursor.revision(), source: view.source().source_id() };
                Ok(Prepared { anchor, channel, cursor })
            }).await?);
        }
        while !self.prepared.as_ref().unwrap().cursor.is_complete() {
            if self.pages == self.config.maximum_pages {
                return Err(Error::Capacity);
            }
            let mut cursor = self.prepared.as_ref().unwrap().cursor.clone();
            let room = self.config.maximum_entries - self.entries.len();
            let limits = history::Limits {
                reads: self.config.execution.environment.reads,
                blocks: self.config.page_blocks,
                transactions: self.config.page_transactions,
                results: self.config.page_results.min(room.max(1)),
            };
            let (next, page) = self
                .query(limit.deadline(), move |view, _, _, _| {
                    let page = cursor.next_page(view, limits).map_err(Error::History)?;
                    if page.entries.len() > room {
                        return Err(Error::Capacity);
                    }
                    Ok((cursor, page))
                })
                .await?;
            for entry in page.entries.into_iter().rev() {
                self.entries.push_front(entry);
            }
            self.prepared.as_mut().unwrap().cursor = next;
            self.pages += 1;
        }
        while !self.done {
            if self.pending.is_none() {
                let Some(entry) = self.entries.front().copied() else {
                    self.done = true;
                    break;
                };
                let prepared = self.prepared.as_ref().unwrap();
                let anchor = prepared.anchor;
                let reserve = prepared.channel.channel_reserve.clone();
                let state = self.restored.state.clone();
                let channel = self.restored.owner.id().channel;
                let limits = self.config.execution;
                let pending = self
                    .query(
                        limit.deadline(),
                        move |view, execution, identity, control| {
                            anchor.check(view)?;
                            if view
                                .location(entry.transaction)
                                .map_err(Error::Repository)?
                                != Some(entry.block)
                            {
                                return Err(Error::SnapshotChanged);
                            }
                            let signed = view
                                .transaction(entry.transaction)
                                .map_err(Error::Repository)?
                                .ok_or(Error::Repository(repo::Error::Missing(
                                    entry.transaction,
                                )))?;
                            if ae_execution::channels::channel_key(&signed)
                                .map_err(Error::Payload)?
                                != channel
                            {
                                return Err(Error::Binding);
                            }
                            let latest = state.latest_signed().map_err(Error::State)?.0;
                            let plan = core::plan(
                                &signed,
                                &latest,
                                ae_execution::channels::unilateral::Limits {
                                    transaction: limits.transaction,
                                    state: limits.state,
                                },
                                |id| {
                                    reader(view, limits)?
                                        .query_at(id, entry.block)
                                        .map(|c| c.round)
                                        .map_err(Error::Channel)
                                },
                            )
                            .map_err(|e| match e {
                                core::Error::NativeException => Error::NativeException,
                                core::Error::Payload(e) => Error::Payload(e),
                                core::Error::Backend(e) => e,
                            })?;
                            let (state, report, stop) = match plan {
                                core::Plan::Keep => (state, "channel_changed", false),
                                core::Plan::Malicious => {
                                    let current = reader(view, limits)?
                                        .query(channel)
                                        .map_err(Error::Channel)?;
                                    (
                                        state,
                                        if current.is_active() {
                                            "can_snapshot"
                                        } else {
                                            "can_slash"
                                        },
                                        true,
                                    )
                                }
                                core::Plan::Force(update) => {
                                    let applied = ledger::Runner {
                                        identity,
                                        execution: &execution.execution,
                                        block_gas_limit: &execution.gas_limit,
                                        limits,
                                        control: Some(control),
                                    }
                                    .apply(
                                        view,
                                        ledger::Transition {
                                            state: &state,
                                            signed: &signed,
                                            updates: std::slice::from_ref(update),
                                            block_hash: entry.block,
                                            reserve: &reserve,
                                        },
                                    )
                                    .map_err(Error::Execution)?;
                                    (Arc::new(applied.state), "channel_changed", false)
                                }
                            };
                            Ok(Pending {
                                signed: Arc::new(signed),
                                state,
                                report,
                                stop,
                            })
                        },
                    )
                    .await?;
                self.restored.state = pending.state.clone();
                self.pending = Some(pending);
            }
            let pending = self.pending.as_ref().unwrap();
            let payload =
                client::onchain_payload(&pending.signed, pending.report).map_err(Error::Client)?;
            self.restored
                .reports
                .transient_report("on_chain_tx", payload, limit.deadline())
                .await
                .map_err(Error::Client)?;
            if !pending.stop {
                // Publish the replay position with the recovered state. Keeping
                // the old marker would replay an earlier close against a newer
                // forced state on the next restart.
                self.restored
                    .reports
                    .last_change(Some(pending.signed.hash().0));
            }
            self.done = self.pending.take().unwrap().stop;
            self.entries.pop_front();
            self.replayed += 1;
        }
        let anchor = self.prepared.as_ref().unwrap().anchor;
        self.query(limit.deadline(), move |view, _, _, _| anchor.check(view))
            .await?;
        self.check_cache(limit.deadline()).await
    }
    async fn check_cache(&self, deadline: Instant) -> Result<(), Error> {
        let fetched = self
            .restored
            .owner
            .fetch(deadline)
            .await
            .map_err(Error::Cache)?;
        if !Arc::ptr_eq(&fetched.state, &self.cached_base)
            || self
                .restored
                .options
                .account()
                .map_err(|_| Error::Binding)?
                != self.restored.owner.id().account
        {
            return Err(Error::Binding);
        }
        Ok(())
    }
}
fn reader<S: Read>(view: &View<S>, limits: execution::Limits) -> Result<channel::Reader<S>, Error> {
    channel::Reader::new(
        view,
        channel::Limits {
            reads: limits.environment.reads,
            ..Default::default()
        },
    )
    .map_err(Error::Channel)
}

pub struct StartFailure {
    pub error: Error,
    pub restored: Restored,
}
impl std::fmt::Debug for StartFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChannelRecoveryStartFailure")
            .field("error", &self.error)
            .finish_non_exhaustive()
    }
}

pub struct ResumeFailure {
    pub error: Error,
    pub session: Session,
}
impl std::fmt::Debug for ResumeFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChannelResumeFailure")
            .field("error", &self.error)
            .finish_non_exhaustive()
    }
}
