use super::run_limit::RunLimit;
// Owned restart reconnect, aesc_fsm awaiting_reestablish/reestablish_init.
// Copyright (c) Aeternity developers. ISC notice: repository LICENSE.
use super::inbox::Input;
use super::{
    cache, client, execution, funding, funding_service::Established, history, recovery,
    reestablish, restore::Restored, update_session, watch, watcher,
};
mod ack;
mod client_commands;
mod ownership;
mod solo;
mod waiting;
use crate::runtime;
use ae_chain::{
    channel::{history::index::Index, report::replay},
    repository::{self as repo, View, point},
};
use ae_channels::{
    admission::Admission,
    codec,
    funding::exchange::Exchange,
    noise::{
        Role,
        session::{Budget, Received},
    },
    opening::{
        self,
        reconnect::{self as transport, Binding, Listener, Transport},
    },
};
use ae_storage::Snapshot;
use ae_sync::chain;
use ae_types::work::Control;
use std::{
    collections::VecDeque,
    future::Future,
    net::SocketAddr,
    pin::Pin,
    sync::{Arc, Weak},
};
use tokio::{
    sync::{OwnedSemaphorePermit, watch as signal},
    task::JoinHandle,
    time::{Instant, timeout_at},
};

#[derive(Debug)]
pub enum Error {
    ClientDisconnected,
    EventTimeout(&'static str),
    Timer(ae_channels::timers::Error),
    Configuration,
    Capacity,
    Timeout,
    Stopped,
    Completed,
    Terminal,
    Task,
    Binding,
    Node(watch::Error),
    Cache(cache::Error),
    Recovery(Box<recovery::Error>),
    Opening(opening::Error),
    Codec(codec::Error),
    Peer(ae_channels::noise::session::Error),
    Validation(Box<reestablish::Error>),
    CloseDelivery {
        validation: Box<reestablish::Error>,
        delivery: Box<client::Error>,
    },
    Client(Box<client::Error>),
    Watcher(watcher::Error),
    History(history::Error),
    Repository(repo::Error),
    Replay(replay::Error),
    Closing(super::closing::Error),
    Funding(Box<funding::Error>),
    Live(Box<update_session::Error>),
    Options(ae_channels::options::Error),
    Registry(super::registry::Error),
}
pub enum Peer {
    ConnectConfigured(Box<Connect>),
    Connect {
        address: SocketAddr,
        admission: Admission,
        budget: Budget,
        config: opening::Config,
    },
    Accept(Listener),
}
pub struct Connect {
    pub transport: transport::Connecting,
    pub host: String,
    pub port: num_bigint::BigInt,
    pub options: ae_channels::options::Connection,
    pub budget: Budget,
}
#[derive(Clone)]
pub struct Config {
    pub updates: update_session::Config,
    pub page_blocks: usize,
    pub page_transactions: usize,
    pub page_results: usize,
    pub maximum_entries: usize,
    pub maximum_pages: usize,
    pub maximum_postponed: usize,
    pub forwarding: bool,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            updates: Default::default(),
            page_blocks: 128,
            page_transactions: 1024,
            page_results: 256,
            maximum_entries: 32768,
            maximum_pages: 16384,
            maximum_postponed: 64,
            forwarding: false,
        }
    }
}
// awaiting_reestablish enters open. Only reestablish_init uses the
// current on-chain lock to choose the initial state after restart.
pub(super) fn restart_closing(role: Role, chain_closing: bool) -> bool {
    role == Role::Initiator && chain_closing
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Stage {
    Initial,
    Up,
    Connect,
    Send,
    Receive,
    Validate,
    Report,
    Register,
    Watch,
    Ack,
    Select,
    History,
    Enter,
    Publish,
    ConfirmAck,
    DrainPeer,
    Build,
    Gap,
    Done,
    Close,
    Failed,
    TimeoutReport,
}
pub(super) type Connecting =
    Pin<Box<dyn Future<Output = Result<(Transport, Option<Received>), opening::Error>> + Send>>;
use super::registry::retirement::Sending;
pub struct Session {
    parent: runtime::Handle,
    importer: Weak<chain::Importer>,
    recovered: Option<Box<recovery::Recovered>>,
    peer: Option<Peer>,
    connecting: Option<Connecting>,
    transport: Option<Transport>,
    frame: Option<Received>,
    sending: Option<Sending>,
    queued_ack: Option<ack::PendingAck>,
    failure: Option<Box<reestablish::Error>>,
    close: Option<client::PeerClose>,
    token: cache::Token,
    config: Config,
    binding: Binding,
    role: Role,
    stage: Stage,
    clock: ae_channels::timers::Clock,
    initial_action: Option<ae_channels::timers::Action>,
    timeout_state: Option<&'static str>,
    timeout_logged: bool,
    command: Option<super::update_service::Command>,
    pending_messages: VecDeque<super::message::Outgoing>,
    inband_notice: Option<ae_channels::inband::Notice>,
    validated: Option<reestablish::Validated>,
    watcher: Option<watcher::Client>,
    checkpoint: Option<watcher::Checkpoint>,
    cursor: Option<history::Cursor>,
    entries: VecDeque<history::Entry>,
    pages: usize,
    chain_closing: bool,
    index: Index,
    notifications: VecDeque<watcher::Notification>,
    handling_chain: bool,
    live: Option<update_session::Session>,
    prepared_live: Option<Established>,
    slot: Arc<OwnedSemaphorePermit>,
}
pub enum Outcome {
    Reconnected(Box<update_session::Session>),
    Stopped(super::update_service::Stopped),
    Interrupted { session: Box<Session>, error: Error },
    Failed(Error),
}
pub struct Running {
    stop: signal::Sender<bool>,
    task: Option<JoinHandle<Outcome>>,
}
impl Running {
    pub fn stop(&self) {
        self.stop.send_replace(true);
    }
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
    pub fn start_channel_reconnect(
        &self,
        recovered: Box<recovery::Recovered>,
        peer: Peer,
        token: cache::Token,
        config: Config,
        deadline: Instant,
    ) -> Result<Running, Box<StartFailure>> {
        let mut owner = Some(Start {
            recovered,
            peer,
            token,
        });
        self.start_channel_reconnect_retained(&mut owner, config, deadline)
            .map_err(|error| {
                Box::new(StartFailure {
                    error,
                    start: owner.expect("rejected reconnect retains its inputs"),
                })
            })
    }
    pub fn start_channel_reconnect_retained(
        &self,
        owner: &mut Option<Start>,
        config: Config,
        deadline: Instant,
    ) -> Result<Running, Error> {
        self.start_reconnect_with_limit(owner, config, RunLimit::Until(deadline))
    }
    pub(super) fn start_reconnect_with_limit(
        &self,
        owner: &mut Option<Start>,
        mut config: Config,
        limit: RunLimit,
    ) -> Result<Running, Error> {
        let deadline = limit.deadline();
        let start = owner.as_ref().ok_or(Error::Binding)?;
        let recovered = &start.recovered;
        let peer = &start.peer;
        let executor = tokio::runtime::Handle::try_current().map_err(|_| Error::Stopped)?;
        if deadline <= Instant::now() {
            return Err(Error::Timeout);
        }
        config = config.normalize()?;
        if self.information.channel_cache.is_closed() {
            return Err(Error::Cache(cache::Error::Closed));
        }
        if recovered.restored.inbox.events.len()
            > config.maximum_postponed.min(super::inbox::MAILBOX)
        {
            return Err(Error::Capacity);
        }
        if !recovered.restored.owner.belongs_to(self)
            || !recovered
                .restored
                .reports
                .bound_to(&recovered.restored.owner)
        {
            return Err(Error::Binding);
        }
        let binding = Binding {
            chain: self.information.channel_watches.identity.genesis.0,
            channel: recovered.restored.owner.id().channel,
        };
        let role = recovered.restored.options.role;
        match (peer, role, recovered.next) {
            (
                Peer::ConnectConfigured(connect),
                Role::Initiator,
                recovery::Next::AwaitingConnect,
            ) if connect.transport.binding() == binding => {}
            (Peer::Connect { config, .. }, Role::Initiator, recovery::Next::AwaitingConnect) => {
                config.validate().map_err(Error::Opening)?
            }
            (Peer::Accept(listener), Role::Responder, recovery::Next::AwaitingReestablish)
                if listener.binding() == binding => {}
            _ => return Err(Error::Binding),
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
        if let Some(registration) = &recovered.restored.reports.registration {
            registration
                .commands(
                    recovered
                        .restored
                        .commands(config.updates.execution.state.max_input_bytes),
                )
                .map_err(Error::Registry)?;
        }
        let Start {
            mut recovered,
            peer,
            token,
        } = owner.take().expect("validated reconnect inputs");
        recovered
            .restored
            .inbox
            .events
            .limit(config.maximum_postponed);
        Ok(Session {
            parent,
            importer,
            recovered: Some(recovered),
            peer: Some(peer),
            connecting: None,
            transport: None,
            frame: None,
            sending: None,
            queued_ack: None,
            failure: None,
            close: None,
            token,
            config,
            binding,
            role,
            stage: Stage::Initial,
            clock: Default::default(),
            initial_action: None,
            timeout_state: None,
            timeout_logged: false,
            command: None,
            pending_messages: VecDeque::new(),
            inband_notice: None,
            validated: None,
            watcher: None,
            checkpoint: None,
            cursor: None,
            entries: VecDeque::new(),
            pages: 0,
            chain_closing: false,
            index: Index::default(),
            notifications: VecDeque::new(),
            handling_chain: false,
            live: None,
            prepared_live: None,
            slot: Arc::new(slot),
        }
        .spawn(executor, limit))
    }
}
impl Session {
    #[cfg(feature = "test-support")]
    pub fn pending_responder_report_peer_running(&self) -> Option<bool> {
        if self.role == Role::Responder && self.stage == Stage::Report {
            self.transport
                .as_ref()
                .map(|peer| peer.sender().is_running())
        } else {
            None
        }
    }
    pub fn reports(&mut self) -> Option<&mut client::Session> {
        if let Some(recovered) = &mut self.recovered {
            Some(&mut recovered.restored.reports)
        } else if let Some(prepared) = &mut self.prepared_live {
            Some(&mut prepared.reports)
        } else {
            self.live.as_mut().map(update_session::Session::reports)
        }
    }
    // Re-read the actual cache through its ordered worker: an earlier timed-out
    // publication may already have committed. Preserve ownership and the client
    // receiver while restarting recovery from that committed state.
    pub async fn into_restored(
        mut self,
        deadline: Instant,
    ) -> Result<Restored, (Box<Self>, Error)> {
        if self.live.is_some() || self.recovered.is_none() || self.failure.is_some() {
            return Err((Box::new(self), Error::Terminal));
        }
        let recovered = self.recovered.as_mut().unwrap();
        let fetched = match recovered.restored.owner.fetch(deadline).await {
            Ok(fetched) => fetched,
            Err(error) => return Err((Box::new(self), Error::Cache(error))),
        };
        let options = match ae_channels::options::Cached::from_cache(&fetched.options) {
            Ok(options) => options,
            Err(error) => return Err((Box::new(self), Error::Options(error))),
        };
        // Reject before resetting reports: the returned Session must retain
        // its history and token if the pending command cannot be requeued.
        if self.command.is_some() && !recovered.restored.inbox.events.has_capacity() {
            return Err((Box::new(self), Error::Capacity));
        }
        if let Err(error) = recovered
            .restored
            .reports
            .restart_from_cache(&recovered.restored.owner, &fetched.options)
        {
            return Err((Box::new(self), Error::Client(Box::new(error))));
        }
        let mut recovered = self.recovered.take().unwrap();
        if let Some(command) = self.command.take() {
            recovered
                .restored
                .inbox
                .events
                .push_front(Input::Command(command))
                .expect("checked command capacity");
        }
        recovered.restored.inbox.retire_peers();
        recovered.restored.state = fetched.state;
        recovered.restored.options = options;
        if self.queued_ack.is_some() {
            // Returning to the cache consumes this owner. Retire the old
            // transport without transferring its casts to the next peer.
            self.retire_waiting(deadline).await;
        }
        Ok(recovered.restored)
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
        if !matches!(self.stage, Stage::Close | Stage::TimeoutReport) {
            self.check(deadline)?;
        }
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
            // Keep the receipt outside the cancellable run future. A stop
            // returns it together with the interrupted local stage.
            let mut queued = self.queued_ack.take();
            let result = tokio::select! {
                biased;
                _ = stopped.changed() => Err(Error::Stopped),
                _ = limit.expired() => Err(Error::Timeout),
                result = self.run(limit, &mut queued) => result,
            };
            self.queued_ack = queued;
            match result {
                Ok(Some(stopped)) => {
                    self.terminate(client::ExitReason::Atom("normal".into()), limit.deadline())
                        .await;
                    Outcome::Stopped(stopped)
                }
                Ok(None) => Outcome::Reconnected(Box::new(
                    self.live.take().expect("completed live channel"),
                )),
                // OTP does not invoke terminate/3 when init itself raises.
                // Timer selection precedes FsmUp and application of actions.
                Err(error @ Error::Timer(_)) if self.stage == Stage::Initial => {
                    Outcome::Failed(error)
                }
                // The timer action was valid, but start_timer itself failed.
                // The waiting transport retires without terminal reports.
                Err(error @ Error::Timer(ae_channels::timers::Error::ClockRange)) => {
                    self.retire_waiting(limit.deadline()).await;
                    Outcome::Failed(error)
                }
                // A disconnect during either side of reestablishment retires
                // the restored owner. Keep setup failures and local timeouts
                // on their own recovery paths.
                Err(error) if stopped_by_peer(self.role, self.stage, &error) => {
                    self.reports()
                        .expect("acknowledgement exchange owns the channel")
                        .observe_peer_down(ae_channels::lifecycle::Disconnect::Stop);
                    self.terminate(
                        client::ExitReason::Atom("disconnect".into()),
                        limit.deadline(),
                    )
                    .await;
                    Outcome::Failed(error)
                }
                // A structured rejection runs close({error, Reason}, D) and
                // then terminate/3. Commit to termination after the resumable
                // error report. The peer cast and exit notices can now progress
                // independently, with the cache lease held through shutdown.
                Err(error @ (Error::Validation(_) | Error::CloseDelivery { .. }))
                    if self.stage == Stage::Close =>
                {
                    let close = self.close.take().expect("rejection in progress");
                    let restored = self.recovered.take().unwrap().restored;
                    let sender = self.transport.as_ref().unwrap().sender();
                    let deadline = limit.deadline();
                    let channel = &self.binding.channel;
                    let earlier = async {
                        drain_deferred(
                            &mut self.pending_messages,
                            &mut self.sending,
                            &sender,
                            channel,
                            deadline,
                        )
                        .await
                        .is_ok()
                    };
                    close
                        .terminate_after(restored.reports, &sender, channel, deadline, earlier)
                        .await;
                    self.retire_waiting(deadline).await;
                    drop((restored.owner, restored.inbox));
                    Outcome::Failed(error)
                }
                // A raised acknowledgement callback never enters close/2.
                // Its owner still runs terminate/3 with the pre-callback log.
                Err(Error::Validation(cause))
                    if self.stage == Stage::Validate
                        && self.role == Role::Initiator
                        && matches!(
                            cause.as_ref(),
                            reestablish::Error::Decode(_)
                                | reestablish::Error::MissingChannel
                                | reestablish::Error::StateException(_)
                                | reestablish::Error::NativeException
                        ) =>
                {
                    let reason = self.acknowledgement_exit(&cause);
                    self.terminate(reason, limit.deadline()).await;
                    Outcome::Failed(Error::Validation(cause))
                }
                Err(error) if Self::fatal_reason(&error).is_some() => {
                    let reason = Self::fatal_reason(&error).unwrap();
                    self.terminate(reason, limit.deadline()).await;
                    Outcome::Failed(error)
                }
                Err(error)
                    if self.live.is_none()
                        && self.recovered.is_none()
                        && self.prepared_live.is_none() =>
                {
                    Outcome::Failed(error)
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
    fn check(&self, deadline: Instant) -> Result<(), Error> {
        if deadline <= Instant::now() {
            return Err(Error::Timeout);
        }
        watch::live(&self.parent, &self.importer).map_err(Error::Node)?;
        if let Some(recovered) = &self.recovered {
            recovered
                .restored
                .owner
                .observe()
                .check()
                .map_err(Error::Cache)?;
        }
        if let Some(checkpoint) = &self.checkpoint {
            checkpoint.check().map_err(Error::Watcher)?;
        }
        Ok(())
    }
    async fn query<T: Send + 'static>(
        &mut self,
        deadline: Instant,
        work: impl FnOnce(&View<point::Meter<Snapshot<'_>>>) -> Result<T, Error> + Send + 'static,
    ) -> Result<T, Error> {
        self.check(deadline)?;
        let importer = watch::live(&self.parent, &self.importer).map_err(Error::Node)?;
        let bound = self.parent.information.channel_watches.clone();
        let database = bound
            .database
            .upgrade()
            .ok_or(Error::Node(watch::Error::Unavailable))?;
        let limits = self.config.updates.execution;
        let weight = execution::weight(limits).map_err(|_| Error::Configuration)?;
        let work_slot = timeout_at(deadline, importer.service_work_wait(weight))
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(|e| Error::Node(watch::Error::Importer(e)))?;
        let cancel = Cancel(Control::new(move || Instant::now() >= deadline));
        let control = cancel.0.clone();
        let slot = self.slot.clone();
        let job = work_slot
            .submit(move || {
                let _slot = slot;
                control.check().map_err(|_| Error::Timeout)?;
                let view = database.view().map_err(Error::Repository)?;
                if view.identity() != &bound.identity {
                    return Err(Error::Binding);
                }
                let view =
                    point::view(&view, limits.environment.reads).map_err(Error::Repository)?;
                let result = work(&view)?;
                control.check().map_err(|_| Error::Timeout)?;
                Ok(result)
            })
            .map_err(|e| Error::Node(watch::Error::Importer(e)))?;
        let result = timeout_at(deadline, job.wait())
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(|e| Error::Node(watch::Error::Importer(e)))??;
        self.check(deadline)?;
        Ok(result)
    }
    async fn run(
        &mut self,
        limit: RunLimit,
        queued: &mut Option<ack::PendingAck>,
    ) -> Result<Option<super::update_service::Stopped>, Error> {
        loop {
            let deadline = limit.deadline();
            if self.command.is_some() {
                self.finish_client_command(deadline).await?;
                if self.stage != Stage::Done {
                    self.arm_waiting()?;
                }
                continue;
            }
            if matches!(self.stage, Stage::Close) {
                // A terminal peer failure must still release the transport if
                // its node/watch registration has since gone away.
                if deadline <= Instant::now() {
                    return Err(Error::Timeout);
                }
            } else {
                self.check(deadline)?;
            }
            match self.stage {
                Stage::Initial => {
                    let recovered = self.recovered.as_ref().unwrap();
                    let fetched = recovered
                        .restored
                        .owner
                        .fetch(deadline)
                        .await
                        .map_err(Error::Cache)?;
                    if !Arc::ptr_eq(&fetched.state, &recovered.cached_base) {
                        return Err(Error::Cache(cache::Error::StateChanged));
                    }
                    let anchor = recovered.anchor;
                    self.query(deadline, move |view| {
                        anchor.check(view).map_err(|e| Error::Recovery(Box::new(e)))
                    })
                    .await?;
                    self.initial_action = Some(
                        self.recovered
                            .as_ref()
                            .unwrap()
                            .restored
                            .options
                            .timeouts
                            .action(self.initial_state())
                            .map_err(Error::Timer)?,
                    );
                    self.stage = Stage::Up;
                }
                Stage::Up => {
                    let recovered = self.recovered.as_mut().unwrap();
                    recovered
                        .restored
                        .reports
                        .up(
                            self.token.clone(),
                            Some(&recovered.restored.owner),
                            deadline,
                        )
                        .await
                        .map_err(|e| Error::Client(Box::new(e)))?;
                    if let Some(initialization) = &mut recovered.restored.initialization {
                        initialization.acknowledge();
                    }
                    self.clock
                        .arm(self.initial_action.take().expect("selected initial timer"))
                        .map_err(Error::Timer)?;
                    self.stage = Stage::Connect;
                }
                Stage::Connect => self.connect(limit).await?,
                Stage::Ack => {
                    // The native responder casts its ACK before entering open.
                    // Keep the receipt through local reports and require it
                    // before handing the channel to the live owner.
                    *queued = Some(self.queue_ack(deadline).await?);
                    self.stage = Stage::Select;
                }
                Stage::Send => {
                    self.send_request(deadline).await?;
                    self.stage = Stage::Receive;
                    self.arm_waiting()?;
                }
                Stage::Receive => self.receive(limit).await?,
                Stage::DrainPeer => {
                    if let Some(stopped) = self.drain_peer(deadline).await? {
                        return Ok(Some(stopped));
                    }
                }
                Stage::Validate => {
                    let recovered = self.recovered.as_ref().unwrap();
                    let options = &recovered.restored.options;
                    let message = self
                        .frame
                        .as_ref()
                        .unwrap()
                        .message()
                        .map_err(Error::Codec)?;
                    let (codec::Message::ChannelReestablish(message)
                    | codec::Message::ChannelReestablishAck(message)) = message
                    else {
                        return Err(Error::Binding);
                    };
                    let input = reestablish::Input {
                        mode: if self.role == Role::Responder {
                            reestablish::Mode::Incoming
                        } else {
                            reestablish::Mode::Acknowledgement {
                                expected_channel: self.binding.channel,
                                minimum_depth: opening::Preference {
                                    value: options.minimum_depth.clone(),
                                    strategy: None,
                                },
                            }
                        },
                        chain: message.chain_hash.try_into().map_err(|_| Error::Binding)?,
                        channel: message.channel_id.try_into().map_err(|_| Error::Binding)?,
                        transaction: Arc::from(message.tx),
                        state: recovered.restored.state.clone(),
                    };
                    let checked = self
                        .parent
                        .check_channel_reestablish(
                            self.binding.chain,
                            input,
                            self.config.updates.execution,
                            deadline,
                        )
                        .await;
                    let checked = match checked {
                        Ok(checked) => checked,
                        Err(reestablish::Error::Native(reason)) => {
                            self.close = Some(client::PeerClose::new(reason));
                            self.failure = Some(Box::new(reestablish::Error::Native(reason)));
                            self.frame = None;
                            self.stage = Stage::Close;
                            continue;
                        }
                        Err(error) => return Err(Error::Validation(Box::new(error))),
                    };
                    if checked.channel.initiator != recovered.channel.initiator
                        || checked.channel.responder != recovered.channel.responder
                    {
                        return Err(Error::Binding);
                    }
                    let logged = recovered
                        .restored
                        .reports
                        .prepare_peer(
                            client::Direction::Received,
                            &self
                                .frame
                                .as_ref()
                                .unwrap()
                                .message()
                                .map_err(Error::Codec)?,
                        )
                        .map_err(|e| Error::Client(Box::new(e)))?;
                    self.recovered
                        .as_mut()
                        .unwrap()
                        .restored
                        .reports
                        .commit_history(logged);
                    self.validated = Some(checked);
                    self.frame = None;
                    self.stage = Stage::Report;
                }
                Stage::Report => {
                    self.recovered
                        .as_mut()
                        .unwrap()
                        .restored
                        .reports
                        .report_reestablished(deadline)
                        .await
                        .map_err(|e| Error::Client(Box::new(e)))?;
                    self.stage = Stage::Register;
                }
                Stage::Register => {
                    let restored = &mut self.recovered.as_mut().unwrap().restored;
                    // aesc_fsm registers the restarted responder only. Both
                    // owners still need a route for a later client replacement.
                    if !restored.registered {
                        let account = restored.owner.id().account.0;
                        let reports = &restored.reports;
                        match self.role {
                            Role::Initiator => {
                                reports.bind_returning_initiator(self.binding.channel, account)
                            }
                            Role::Responder => {
                                reports.register_channel(self.binding.channel, account)
                            }
                        }
                        .map_err(Error::Registry)?;
                        restored.registered = true;
                    }
                    self.stage = Stage::Watch;
                }
                Stage::Watch => {
                    if self.watcher.is_none() {
                        self.watcher = Some(
                            self.parent
                                .watch_channels(deadline)
                                .await
                                .map_err(Error::Watcher)?,
                        );
                    }
                    self.checkpoint = Some(
                        self.watcher
                            .as_mut()
                            .unwrap()
                            .register_checkpoint(
                                self.binding.channel,
                                vec![watcher::Request::Watch],
                                deadline,
                            )
                            .await
                            .map_err(Error::Watcher)?,
                    );
                    self.stage = if self.role == Role::Responder {
                        Stage::Ack
                    } else {
                        Stage::Select
                    };
                }
                Stage::Select | Stage::History | Stage::Enter | Stage::Publish => {
                    if queued.is_none() {
                        self.advance_phase(deadline).await?;
                        continue;
                    }
                    // Progress the FIFO even while a chain query or client
                    // reservation is pending. Preserve the local stage on retry.
                    let mut wire = Stage::Ack;
                    let result =
                        ack::alongside(queued, &mut wire, deadline, self.advance_phase(deadline))
                            .await;
                    if wire == Stage::Failed {
                        self.stage = Stage::Failed;
                    }
                    result?;
                    if self.stage == Stage::Build {
                        self.stage = Stage::ConfirmAck;
                    }
                }
                Stage::ConfirmAck => {
                    match ack::finish(queued, &mut self.stage, deadline).await {
                        // The transport delivered the request before it closed.
                        // Any frames it forwarded next also precede disconnect.
                        Err(Error::Peer(ae_channels::noise::session::Error::Closed)) => {
                            // Use the same update callbacks as an open channel.
                            // The closed transport can never enter Done.
                            self.build()?;
                            self.stage = Stage::DrainPeer;
                            continue;
                        }
                        result => result?,
                    }
                    // A delayed receipt may span a fork. Keep the recovery
                    // anchor until the new owner can safely take the channel.
                    self.check_branch(deadline).await?;
                    self.stage = Stage::Build;
                }
                Stage::Build => {
                    self.build()?;
                    self.stage = Stage::Gap;
                }
                Stage::Gap => {
                    self.catch_up(deadline).await?;
                    self.check_branch(deadline).await?;
                    self.stage = Stage::Done;
                }
                Stage::Done => return Ok(None),
                Stage::Close => {
                    self.transport.as_ref().ok_or(Error::Binding)?;
                    let result = self
                        .close
                        .as_mut()
                        .unwrap()
                        .publish(
                            &mut self.recovered.as_mut().unwrap().restored.reports,
                            deadline,
                        )
                        .await;
                    if matches!(result, Err(client::Error::Timeout)) {
                        return Err(Error::Client(Box::new(client::Error::Timeout)));
                    }
                    let validation = self.failure.take().expect("native rejection");
                    return Err(match result {
                        Ok(()) => Error::Validation(validation),
                        Err(delivery) => Error::CloseDelivery {
                            validation,
                            delivery: Box::new(delivery),
                        },
                    });
                }
                Stage::TimeoutReport => self.timeout_report(deadline).await?,
                Stage::Failed => return Err(Error::Terminal),
            }
        }
    }
    async fn advance_phase(&mut self, deadline: Instant) -> Result<(), Error> {
        match self.stage {
            Stage::Select => {
                // Keep the observed lock separate from the local FSM phase.
                self.chain_closing = self
                    .parent
                    .channel_closing_observation(self.binding.channel, Default::default(), deadline)
                    .await
                    .map_err(Error::Closing)?
                    .channel
                    .ok_or(Error::Binding)?
                    .is_solo_closing();
                self.stage = Stage::History;
            }
            Stage::History => {
                self.collect(deadline).await?;
                self.stage = Stage::Enter;
            }
            Stage::Enter => {
                let reports = &mut self.recovered.as_mut().unwrap().restored.reports;
                reports
                    .restart_phase(self.role, self.chain_closing, deadline)
                    .await
                    .map_err(|e| Error::Client(Box::new(e)))?;
                self.stage = Stage::Publish;
            }
            Stage::Publish => {
                self.check_branch(deadline).await?;
                let recovered = self.recovered.as_mut().unwrap();
                if let Err(error) = recovered
                    .restored
                    .reports
                    .report_live_update(
                        &recovered.restored.owner,
                        recovered.cached_base.clone(),
                        recovered.restored.state.clone(),
                        deadline,
                    )
                    .await
                {
                    if matches!(error, client::Error::Cache(cache::Error::StateChanged)) {
                        self.stage = Stage::Failed;
                    }
                    return Err(Error::Client(Box::new(error)));
                }
                recovered.cached_base = recovered.restored.state.clone();
                self.stage = Stage::Build;
            }
            _ => unreachable!("only the local restart stages advance here"),
        }
        Ok(())
    }

    async fn check_branch(&mut self, deadline: Instant) -> Result<(), Error> {
        let anchor = self.recovered.as_ref().map(|r| r.anchor);
        let checkpoint = self.checkpoint.as_ref().unwrap().clone();
        self.query(deadline, move |view| {
            if let Some(anchor) = anchor {
                anchor
                    .check(view)
                    .map_err(|e| Error::Recovery(Box::new(e)))?;
            }
            if !view
                .is_canonical(checkpoint.tip())
                .map_err(Error::Repository)?
            {
                return Err(Error::History(history::Error::History(
                    ae_chain::channel::history::Error::SnapshotChanged,
                )));
            }
            Ok(())
        })
        .await
    }
    async fn send_request(&mut self, deadline: Instant) -> Result<(), Error> {
        drain_deferred(
            &mut self.pending_messages,
            &mut self.sending,
            &self.transport.as_ref().unwrap().sender(),
            &self.binding.channel,
            deadline,
        )
        .await?;
        if self.sending.is_none() {
            let recovered = self.recovered.as_ref().unwrap();
            let raw = recovered
                .restored
                .state
                .latest_signed()
                .map_err(|_| Error::Binding)?
                .1
                .encode();
            let body = codec::Reestablish {
                chain_hash: &self.binding.chain,
                channel_id: &self.binding.channel,
                tx: &raw,
            };
            let message = codec::Message::ChannelReestablish(body);
            let Some(ticket) = super::message::cast_reestablish(
                &mut self.recovered.as_mut().unwrap().restored.reports,
                &self.transport.as_ref().unwrap().sender(),
                &message,
                deadline,
            )
            .await
            .map_err(admission_error)?
            else {
                return Ok(());
            };
            self.sending = Some(Box::pin(ticket.wait()));
        }
        finish_write(&mut self.stage, &mut self.sending, deadline).await
    }
    // Advance one callback at a time. A suspended receive retains its
    // frame until validation has either staged a signature or rejected it.
    async fn drain_peer(
        &mut self,
        deadline: Instant,
    ) -> Result<Option<super::update_service::Stopped>, Error> {
        use super::update_service::{peer_rejection, proposal_kind, signing_kind};
        use ae_channels::{
            signing,
            updates::flow::{PeerKind, PeerUpdate},
        };
        use update_session::Phase;

        fn failure(error: update_session::Error) -> Error {
            match error {
                e if super::update_service::retryable(&e) => Error::Timeout,
                update_session::Error::Client(e) => Error::Client(e),
                update_session::Error::Cache(e) => Error::Cache(e),
                update_session::Error::Capacity => Error::Capacity,
                e => Error::Live(Box::new(e)),
            }
        }

        let live = self.live.as_mut().ok_or(Error::Binding)?;
        match live.phase() {
            Phase::Stopped => {
                let state = live.state();
                return Ok(Some(super::update_service::Stopped {
                    reason: live.stopped().ok_or(Error::Binding)?,
                    channel: live.channel(),
                    round: state.latest_signed().map_err(|_| Error::Binding)?.0,
                    state_hash: state.hash(),
                }));
            }
            Phase::LeaveWork => {
                live.resume_leave(deadline).await.map_err(failure)?;
                return Ok(None);
            }
            Phase::Recovering => {
                live.resume_recovery(deadline).await.map_err(failure)?;
                return Ok(None);
            }
            Phase::AwaitingSignature => {
                if live.signing_action().is_none() {
                    // The first attempt logged the proposal before waiting
                    // for client space. Resume without logging it again.
                    let kind = signing_kind(live.request().ok_or(Error::Binding)?.tag);
                    match live.resume_preparation(deadline).await {
                        Ok(_) => (),
                        // As on initial receipt, a failed co-sign request
                        // leaves the shutdown info in history and stays open.
                        Err(update_session::Error::Client(e))
                            if kind == PeerKind::Shutdown
                                && matches!(
                                    e.as_ref(),
                                    client::Error::Signing(signing::Error::ClientDisconnected)
                                ) => {}
                        Err(e) if kind != PeerKind::Shutdown && peer_rejection(&e) => {
                            live.stage_recovery(2, true, kind, deadline)
                                .map_err(failure)?;
                        }
                        Err(e) => return Err(failure(e)),
                    }
                    self.frame = None;
                    return Ok(None);
                }
                live.deliver_signature_request(deadline)
                    .await
                    .map_err(failure)?;
            }
            Phase::Open => (),
            _ => return Err(Error::Binding),
        }

        if self.frame.is_none() {
            self.frame = live.forwarded_peer(deadline).await.map_err(failure)?;
        }
        let Some(frame) = &self.frame else {
            self.stage = Stage::Failed;
            return Err(Error::Peer(ae_channels::noise::session::Error::Closed));
        };
        if !live.current_frame(frame) {
            return Err(Error::Binding);
        }
        let message = frame.message().map_err(Error::Codec)?;
        if let Some(kind) = proposal_kind(&message) {
            let conflict = if live.phase() == Phase::AwaitingSignature {
                // Co-signing a shutdown from open does not set ongoing_update.
                // Preserve the request and postpone competing proposals.
                let state = live.flow().ok_or(Error::Binding)?;
                if live.update_policy(state).peer_update() == PeerUpdate::Postpone {
                    live.postpone_forwarded(&mut self.frame).map_err(failure)?;
                    return Ok(None);
                }
                // For a conflict the incoming cast determines the error type.
                true
            } else {
                match live.receive(frame, deadline).await {
                    Ok(_) => false,
                    Err(update_session::Error::AdjustmentOuter)
                        if matches!(&message, codec::Message::DepositCreated(m)
                            if m.channel_id != self.binding.channel) =>
                    {
                        return Err(failure(update_session::Error::AdjustmentException(
                            client::ExitReason::Exception("function_clause".into()),
                        )));
                    }
                    Err(e) if kind == PeerKind::Update && peer_rejection(&e) => true,
                    Err(e)
                        if kind != PeerKind::Update && update_session::adjustment::semantic(&e) =>
                    {
                        true
                    }
                    Err(e) => return Err(failure(e)),
                }
            };
            if conflict {
                live.stage_recovery(2, true, kind, deadline)
                    .map_err(failure)?;
            }
            self.frame = None;
            return Ok(None);
        }
        match &message {
            codec::Message::Inband { .. } => live
                .incoming_message(frame, self.config.forwarding, deadline)
                .await
                .map_err(failure)?,
            codec::Message::UpdateError(m)
            | codec::Message::DepositError(m)
            | codec::Message::WithdrawError(m)
                if m.channel_id == self.binding.channel && m.error_code == 2.into() => {}
            _ if live.phase() == Phase::AwaitingSignature => {
                live.postpone_forwarded(&mut self.frame).map_err(failure)?;
            }
            codec::Message::Shutdown(_) => match live.receive(frame, deadline).await {
                Ok(_) => (),
                Err(e) if update_session::mutual::semantic(&e) => {
                    live.stage_recovery(1, true, PeerKind::Shutdown, deadline)
                        .map_err(failure)?;
                }
                Err(e) => return Err(failure(e)),
            },
            codec::Message::Leave { channel_id } => {
                let keep = live.reports().policy().keep_running == Some(true);
                live.receive_leave(false, channel_id, keep, deadline)
                    .map_err(failure)?;
            }
            _ => live
                .reports()
                .log_dropped_peer(&message)
                .map_err(|e| Error::Client(Box::new(e)))?,
        }
        self.frame = None;
        Ok(None)
    }

    async fn receive(&mut self, limit: RunLimit) -> Result<(), Error> {
        let deadline = limit.deadline();
        if self.frame.is_none() {
            self.receive_event(limit).await?;
            if self.frame.is_none() {
                return Ok(());
            }
        }
        let frame = self.frame.as_ref().unwrap();
        if frame.generation() != self.transport.as_ref().unwrap().sender().generation() {
            return Err(Error::Binding);
        }
        // A queued cast orders the reply on the wire. The local FSM can
        // already validate a reestablishment request and report its result.
        // Both the acknowledgement and rejection drain earlier casts first.
        let message = frame.message().map_err(Error::Codec)?;
        if matches!(
            (&message, self.role),
            (codec::Message::ChannelReestablish(_), Role::Responder)
                | (codec::Message::ChannelReestablishAck(_), Role::Initiator)
        ) {
            self.stage = Stage::Validate;
            return Ok(());
        }
        if self.role == Role::Responder && !self.pending_messages.is_empty() {
            drain_deferred(
                &mut self.pending_messages,
                &mut self.sending,
                &self.transport.as_ref().unwrap().sender(),
                &self.binding.channel,
                deadline,
            )
            .await?;
        }
        // aesc_fsm:handle_common_event_ consumes a straggling conflict before
        // the reconnect state's postpone rule. No operation is waiting for
        // this reply. Keep the normal event timer rearm at the end.
        if matches!(&message,
            codec::Message::UpdateError(m)
            | codec::Message::DepositError(m)
            | codec::Message::WithdrawError(m)
                if m.channel_id == self.binding.channel && m.error_code == 2.into()
        ) {
            self.frame = None;
        } else if let codec::Message::Inband {
            channel_id,
            from,
            to,
            info,
        } = message
        {
            let recovered = self.recovered.as_mut().unwrap();
            let (me, other) = if self.role == Role::Initiator {
                (recovered.channel.initiator, recovered.channel.responder)
            } else {
                (recovered.channel.responder, recovered.channel.initiator)
            };
            let notice = self.inband_notice.or_else(|| {
                ae_channels::inband::incoming(
                    recovered.restored.reports.connected(),
                    &self.binding.channel,
                    channel_id,
                    &me.0,
                    &other.0,
                    from,
                    to,
                    self.config.forwarding,
                )
                .ok()
            });
            if let Some(notice) = notice {
                if self.inband_notice.is_none() {
                    let logged = recovered
                        .restored
                        .reports
                        .prepare_peer(
                            client::Direction::Received,
                            &codec::Message::Inband {
                                channel_id,
                                from,
                                to,
                                info,
                            },
                        )
                        .map_err(|e| Error::Client(Box::new(e)))?;
                    recovered.restored.reports.commit_history(logged);
                    self.inband_notice = Some(notice);
                }
                let payload = client::Payload::Message {
                    from: Arc::from(from),
                    to: Arc::from(to),
                    info: Arc::from(info),
                };
                recovered
                    .restored
                    .reports
                    .report("message", payload, Some(notice.name().into()), deadline)
                    .await
                    .map_err(|e| Error::Client(Box::new(e)))?;
            }
            self.frame = None;
            self.inband_notice = None;
        } else {
            let name = self.waiting_state();
            self.recovered
                .as_mut()
                .unwrap()
                .restored
                .inbox
                .events
                .postpone(name, Input::Peer(self.frame.take().unwrap()))
                .map_err(|_| Error::Capacity)?;
        }
        self.arm_waiting()?;
        Ok(())
    }
    async fn collect(&mut self, deadline: Instant) -> Result<(), Error> {
        if self.cursor.is_none() {
            let anchor = self.recovered.as_ref().unwrap().anchor;
            self.cursor = Some(
                self.watcher
                    .as_ref()
                    .unwrap()
                    .history_since(
                        self.checkpoint.as_ref().unwrap(),
                        repo::Status {
                            tip: Some(anchor.tip),
                            revision: anchor.revision,
                        },
                        self.config.updates.execution.environment.reads,
                        deadline,
                    )
                    .await
                    .map_err(Error::History)?,
            );
        }
        while !self.cursor.as_ref().unwrap().is_complete() {
            if self.pages == self.config.maximum_pages {
                return Err(Error::Capacity);
            }
            let room = self.config.maximum_entries - self.entries.len();
            let limits = history::Limits {
                reads: self.config.updates.execution.environment.reads,
                blocks: self.config.page_blocks,
                transactions: self.config.page_transactions,
                results: self.config.page_results.min(room.max(1)),
            };
            let page = self
                .cursor
                .as_mut()
                .unwrap()
                .next_page(limits, deadline)
                .await
                .map_err(Error::History)?;
            if page.entries.len() > room {
                self.stage = Stage::Failed;
                return Err(Error::Capacity);
            }
            for entry in page.entries.into_iter().rev() {
                self.entries.push_front(entry);
            }
            self.pages += 1;
        }
        Ok(())
    }
    fn build(&mut self) -> Result<(), Error> {
        let recovered = self.recovered.take().unwrap();
        let checked = self.validated.take().unwrap();
        let depth = checked.minimum_depth.or_else(|| {
            opening::Preference {
                value: recovered.restored.options.minimum_depth.clone(),
                strategy: None,
            }
            .normalize(Role::Responder)
        });
        let parameters = opening::Parameters {
            initiator: checked.channel.initiator.0,
            responder: checked.channel.responder.0,
            channel_reserve: checked.channel.channel_reserve.clone(),
            lock_period: recovered.restored.options.lock_period.clone(),
        };
        let accepted = self
            .transport
            .take()
            .unwrap()
            .into_accepted(
                parameters,
                depth,
                recovered.restored.state.clone(),
                VecDeque::new(),
            )
            .map_err(Error::Opening)?;
        let exchange = Exchange::reestablished(accepted).map_err(|_| Error::Binding)?;
        let funding = funding::Funding::reestablished(
            &self.parent,
            funding::Restored {
                exchange,
                cache: recovered.restored.owner,
                cached_base: recovered.restored.state,
                watcher: self.watcher.take().unwrap(),
                timeouts: recovered.restored.options.timeouts,
            },
        )
        .map_err(|e| Error::Funding(Box::new(e)))?;
        let mut live = Established {
            channel: funding.into_live(),
            reports: recovered.restored.reports,
            inbox: recovered.restored.inbox,
            continuation: None,
            // A restored open channel never went through funding here.
            // Keep the closing recovery owner's pending settlement alive
            // while its old frontend retires during client replacement.
            client_may_disconnect: self.chain_closing,
        }
        .updates(&self.parent, self.config.updates.clone())
        .map_err(|e| Error::Live(Box::new(e)))?;
        live.restored_phase(restart_closing(self.role, self.chain_closing));
        self.live = Some(live);
        Ok(())
    }
    async fn catch_up(&mut self, deadline: Instant) -> Result<(), Error> {
        loop {
            if self.handling_chain {
                self.live
                    .as_mut()
                    .unwrap()
                    .resume_chain(deadline)
                    .await
                    .map_err(|e| Error::Live(Box::new(e)))?;
                self.handling_chain = false;
                self.notifications.pop_front();
            }
            if let Some(event) = self.notifications.front() {
                if self
                    .live
                    .as_mut()
                    .unwrap()
                    .begin_chain(event.clone(), deadline)
                    .map_err(|e| Error::Live(Box::new(e)))?
                {
                    self.handling_chain = true;
                } else {
                    self.notifications.pop_front();
                }
                continue;
            }
            let Some(first) = self.entries.front().copied() else {
                return Ok(());
            };
            let entries: Vec<_> = self
                .entries
                .iter()
                .take_while(|e| e.block == first.block)
                .copied()
                .collect();
            let count = entries.len();
            let channel = self.binding.channel;
            let index = self.index.clone();
            let checkpoint = self.checkpoint.as_ref().unwrap().clone();
            let resolved = self
                .query(deadline, move |view| {
                    if !view
                        .is_canonical(checkpoint.tip())
                        .map_err(Error::Repository)?
                    {
                        return Err(Error::History(history::Error::History(
                            ae_chain::channel::history::Error::SnapshotChanged,
                        )));
                    }
                    let top = replay::metadata(view, first.block).map_err(Error::Replay)?;
                    let mut events = Vec::with_capacity(entries.len());
                    for entry in entries {
                        if view
                            .location(entry.transaction)
                            .map_err(Error::Repository)?
                            != Some(entry.block)
                        {
                            return Err(Error::Binding);
                        }
                        let tx = view
                            .transaction(entry.transaction)
                            .map_err(Error::Repository)?
                            .ok_or(Error::Binding)?;
                        if ae_execution::channels::channel_key(&tx).map_err(|_| Error::Binding)?
                            != channel
                        {
                            return Err(Error::Binding);
                        }
                        let mut inner = tx.transaction().view();
                        while matches!(
                            inner.layer().map(|l| l.wrapper()),
                            Some(ae_tx::Wrapper::GaMeta(_))
                        ) {
                            inner = inner.inner().expect("GA inner");
                        }
                        events.push(ae_chain::channel::events::Event {
                            channel,
                            transaction: entry.transaction,
                            kind: inner.kind(),
                        });
                    }
                    replay::query(view, checkpoint.revision(), top, channel, index, events)
                        .map_err(Error::Replay)
                })
                .await?;
            self.index = resolved.index;
            self.notifications = resolved
                .notifications
                .into_iter()
                .map(|(event, _)| event)
                .collect();
            self.entries.drain(..count);
        }
    }
}

pub struct Start {
    pub recovered: Box<recovery::Recovered>,
    pub peer: Peer,
    pub token: cache::Token,
}
pub struct StartFailure {
    pub error: Error,
    pub start: Start,
}
impl std::fmt::Debug for StartFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChannelReconnectStartFailure")
            .field("error", &self.error)
            .finish_non_exhaustive()
    }
}

impl Config {
    pub(super) fn normalize(mut self) -> Result<Self, Error> {
        execution::weight(self.updates.execution).map_err(|_| Error::Configuration)?;
        self.updates
            .authentication
            .weight()
            .map_err(|_| Error::Configuration)?;
        self.updates.pin = self
            .updates
            .pin
            .normalize()
            .map_err(|_| Error::Configuration)?;
        if [
            self.page_blocks,
            self.page_transactions,
            self.page_results,
            self.maximum_entries,
            self.maximum_pages,
            self.maximum_postponed,
        ]
        .iter()
        .any(|n| *n == 0 || *n > 65536)
        {
            return Err(Error::Configuration);
        }
        Ok(self)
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

async fn drain_deferred(
    queue: &mut VecDeque<super::message::Outgoing>,
    sending: &mut Option<Sending>,
    sender: &ae_channels::noise::session::Sender,
    channel: &[u8; 32],
    deadline: Instant,
) -> Result<(), Error> {
    use ae_channels::noise::session;
    // Both roles may already have accepted casts when they acquire
    // the transport. Wait for each receipt so one transport slot suffices.
    // An interrupted wait retains both the ticket and its queue head.
    while !queue.is_empty() {
        if sending.is_none() {
            let Some(ticket) = super::message::start_deferred(queue, sender, channel, deadline)
                .await
                .map_err(|error| admission_error(Error::Peer(error)))?
            else {
                break;
            };
            *sending = Some(Box::pin(ticket.wait()));
        }
        let result = timeout_at(deadline, sending.as_mut().unwrap())
            .await
            .map_err(|_| Error::Timeout)?;
        *sending = None;
        match result {
            Ok(()) => {
                queue.pop_front();
            }
            Err(session::Error::Closed) => {
                // The disconnect is consumed after any buffered peer events.
                queue.clear();
            }
            // The driver explicitly returns Timeout only for an expired
            // command it discarded before starting its write.
            Err(session::Error::Timeout) => return Err(Error::Timeout),
            Err(error) => return Err(Error::Peer(error)),
        }
    }
    Ok(())
}

// A local deadline before admission left no frame or history row to undo.
// Preserve the distinct result of an admitted request or ACK in finish_write.
fn admission_error(error: Error) -> Error {
    match error {
        Error::Peer(ae_channels::noise::session::Error::Timeout) => Error::Timeout,
        other => other,
    }
}

fn stopped_by_peer(role: Role, stage: Stage, error: &Error) -> bool {
    // A responder consumes disconnect after the local restart reports.
    // Neither a closed sender nor a lost receipt permits live promotion.
    matches!(
        (role, stage, error),
        (
            Role::Initiator,
            Stage::Receive,
            Error::Opening(opening::Error::Closed)
        ) | (
            Role::Responder,
            Stage::Ack | Stage::Failed,
            Error::Peer(ae_channels::noise::session::Error::Closed)
        )
    )
}

async fn finish_write(
    stage: &mut Stage,
    sending: &mut Option<Sending>,
    deadline: Instant,
) -> Result<(), Error> {
    let result = timeout_at(deadline, sending.as_mut().unwrap())
        .await
        .map_err(|_| Error::Timeout)?;
    *sending = None;
    // A restart request is a cast. A dropped ticket means the driver
    // exited after admission. As for a closed sender at admission,
    // let Receive drain completed frames before handling disconnect.
    // A responder must still complete its acknowledgement write.
    if *stage == Stage::Send && matches!(result, Err(ae_channels::noise::session::Error::Closed)) {
        return Ok(());
    }
    if let Err(error) = result {
        *stage = Stage::Failed;
        return Err(Error::Peer(error));
    }
    Ok(())
}

#[cfg(test)]
mod receipt_tests;
