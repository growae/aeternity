// Owned opening/funding service. Later channel phases receive every live
// resource in Established; dropping a pending wait does not stop this task.
use super::inbox::{self, Inbox, Input};
use super::{authentication, cache, client, execution, funding, inputs, watch, watcher};
use crate::runtime;
use ae_channels::{
    codec,
    funding::{
        self as core,
        exchange::{AsyncError, Decode, Exchange, Phase, SignTag},
    },
    noise::{Role, session::Received},
    opening::Accepted,
    signing, timers,
};
use ae_execution::channels::state::Signed;
use std::{sync::Arc, time::Duration};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch as status},
    task::JoinHandle,
    time::{Instant, timeout_at},
};

#[cfg(test)]
const MAILBOX: usize = 32;
#[cfg(test)]
const COMMAND_BYTES: usize = 16 << 20;

#[cfg(test)]
mod tests;

mod client_commands;
pub mod opening;
mod ownership;
pub(super) mod signatures;
use ownership::Owned;

#[derive(Debug)]
pub enum Error {
    Registry(super::registry::Error),
    NativeException(&'static str),
    PendingInput,
    Configuration,
    Capacity,
    Closed,
    Stopped,
    Timeout,
    Completed,
    ClientDisconnected,
    PeerClosed,
    Task,
    EventTimeout(String),
    UnexpectedChainChange,
    ClosedConfirmed,
    ZombieChannel,
    Runtime(watch::Error),
    Observation(Box<super::closing::Error>),
    Input(inputs::Error),
    Client(Box<client::Error>),
    Authentication(Box<AsyncError<authentication::Error>>),
    Exchange(core::exchange::Failure),
    Funding(Box<funding::Error>),
    Timer(timers::Error),
    Codec(codec::Error),
    Opening(ae_channels::opening::Error),
}
#[derive(Debug)]
pub enum CommandError {
    Capacity,
    Closed,
    Timeout,
    Completed,
    Protocol,
    Signature(Box<client::Error>),
}

#[derive(Clone)]
pub struct Config {
    pub message_forwarding: bool,
    pub create: core::RawOptions,
    pub pin: core::pin::Policy,
    pub reports: ae_channels::client::Policy,
    pub timeouts: timers::Policy,
    pub operation_timeout: Duration,
    pub inputs: inputs::Limits,
    pub authentication: authentication::Limits,
    pub execution: execution::Limits,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            message_forwarding: false,
            create: Default::default(),
            pin: Default::default(),
            reports: Default::default(),
            timeouts: Default::default(),
            operation_timeout: Duration::from_secs(30),
            inputs: Default::default(),
            authentication: Default::default(),
            execution: Default::default(),
        }
    }
}
pub(super) struct Command {
    pub(super) tag: SignTag,
    pub(super) signed: Box<Signed>,
    pub(super) deadline: Instant,
    pub(super) reply: oneshot::Sender<Result<(), CommandError>>,
    pub(super) _bytes: OwnedSemaphorePermit,
    pub(super) mailbox_slot: Option<OwnedSemaphorePermit>,
}
#[derive(Clone)]
pub struct Handle {
    sender: mpsc::Sender<Input>,
    bytes: Arc<Semaphore>,
    command_slots: Arc<Semaphore>,
}
pub struct Ticket(Option<oneshot::Receiver<Result<(), CommandError>>>);
impl Ticket {
    // Timeout only stops this wait. The accepted command belongs to the
    // service until its own deadline, even if the caller drops this ticket.
    pub async fn wait(&mut self, deadline: Instant) -> Result<(), CommandError> {
        let reply = self.0.as_mut().ok_or(CommandError::Completed)?;
        let result = timeout_at(deadline, reply)
            .await
            .map_err(|_| CommandError::Timeout)?;
        self.0 = None;
        result.map_err(|_| CommandError::Closed)?
    }
}
impl Handle {
    pub(super) fn commands(&self, call_bytes: usize) -> super::update_service::Commands {
        let mut commands = super::update_service::Commands::new(
            self.sender.clone(),
            self.bytes.clone(),
            call_bytes,
        );
        commands.command_slots = Some(self.command_slots.clone());
        commands
    }

    pub fn submit_signature(
        &self,
        tag: SignTag,
        signed: Signed,
        deadline: Instant,
    ) -> Result<Ticket, CommandError> {
        if deadline <= Instant::now() {
            return Err(CommandError::Timeout);
        }
        let weight =
            signing::transaction_weight(&signed).map_err(|_| CommandError::Capacity)? + 512;
        let bytes = self
            .bytes
            .clone()
            .try_acquire_many_owned(weight as u32)
            .map_err(|_| CommandError::Capacity)?;
        let (reply, rx) = oneshot::channel();
        self.sender
            .try_send(Input::FundingSignature(Command {
                tag,
                signed: Box::new(signed),
                deadline,
                reply,
                _bytes: bytes,
                mailbox_slot: Some(
                    self.command_slots
                        .clone()
                        .try_acquire_owned()
                        .map_err(|_| CommandError::Capacity)?,
                ),
            }))
            .map_err(|e| match e {
                mpsc::error::TrySendError::Full(_) => CommandError::Capacity,
                mpsc::error::TrySendError::Closed(_) => CommandError::Closed,
            })?;
        Ok(Ticket(Some(rx)))
    }
}
pub struct Established {
    pub channel: super::live::Channel,
    pub reports: client::Session,
    pub(super) inbox: Inbox,
    pub(super) continuation: Option<super::update_service::Continuation>,
    pub(super) client_may_disconnect: bool,
}
impl Established {
    pub fn pending_inputs(&self) -> usize {
        self.inbox.pending()
    }
    pub fn take_postponed_peer(&mut self) -> Result<Option<Received>, Error> {
        self.inbox.events.enter("open");
        match self.inbox.events.front() {
            Some(Input::Peer(_)) => match self.inbox.events.pop().expect("front") {
                Input::Peer(frame) => Ok(Some(frame)),
                _ => unreachable!(),
            },
            Some(_) => Err(Error::PendingInput),
            None => Ok(None),
        }
    }
    pub(super) async fn terminate(self, reason: client::ExitReason, deadline: Instant) {
        let Self {
            channel,
            reports,
            inbox,
            continuation,
            client_may_disconnect: _,
        } = self;
        // Delivery is bounded. Even a full/dead client must not prevent the
        // owned transport and watches from being retired after the attempt.
        let _ = reports.terminate(reason, deadline).await;
        channel.shutdown().await;
        drop((inbox, continuation));
    }
    pub async fn shutdown(self) {
        self.channel.shutdown().await;
    }
}
pub struct Running {
    pub(super) id: super::registry::Id,
    pub(super) initialization: super::initialization::Receipt,
    pub handle: Handle,
    stop: status::Sender<bool>,
    task: Option<JoinHandle<Result<Established, Error>>>,
}
impl Running {
    pub fn stop(&self) {
        self.stop.send_replace(true);
    }
    pub async fn finish(&mut self, deadline: Instant) -> Result<Established, Error> {
        timeout_at(deadline, self.join())
            .await
            .map_err(|_| Error::Timeout)?
    }
    pub(super) async fn join(&mut self) -> Result<Established, Error> {
        let result = self.task.as_mut().ok_or(Error::Completed)?.await;
        self.task = None;
        result.map_err(|_| Error::Task)?
    }
}
impl Drop for Running {
    fn drop(&mut self) {
        self.stop();
    }
}

impl runtime::Handle {
    pub fn start_channel_funding(
        &self,
        opening: Accepted,
        config: Config,
    ) -> Result<(Running, client::Receiver), Error> {
        self.start_channel(
            opening::Start::Accepted(Box::new(opening)),
            config,
            None,
            None,
        )
    }
    pub fn start_channel_opening(
        &self,
        opening: opening::Request,
        config: Config,
    ) -> Result<(Running, client::Receiver), Error> {
        self.start_channel(opening::Start::Opening(opening), config, None, None)
    }
    pub(super) fn start_channel_opening_with_commands(
        &self,
        opening: opening::Request,
        config: Config,
        call_bytes: usize,
        startup: Option<(oneshot::Receiver<()>, Box<dyn Send>)>,
    ) -> Result<(Running, client::Receiver), Error> {
        self.start_channel(
            opening::Start::Opening(opening),
            config,
            Some(call_bytes),
            startup,
        )
    }
    fn start_channel(
        &self,
        opening: opening::Start,
        mut config: Config,
        call_bytes: Option<usize>,
        startup: Option<(oneshot::Receiver<()>, Box<dyn Send>)>,
    ) -> Result<(Running, client::Receiver), Error> {
        if config.operation_timeout.is_zero()
            || config.operation_timeout > Duration::from_secs(3600)
        {
            return Err(Error::Configuration);
        }
        let parent = self.clone().without_http();
        let expected = Arc::downgrade(&parent.importer().ok_or(Error::Closed)?);
        watch::live(&parent, &expected).map_err(Error::Runtime)?;
        if opening.genesis() != parent.information.channel_watches.identity.genesis.0 {
            return Err(Error::Configuration);
        }
        let role = opening.role();
        let participants = opening.participants();
        config.reports = ae_channels::client::Policy::normalize(
            role,
            config.reports.flags,
            Some(config.reports.log_keep),
            config.reports.keep_running,
        )
        .map_err(|_| Error::Configuration)?;
        let token = cache::Token::generate().map_err(|_| Error::Configuration)?;
        let (mut reports, receiver) =
            client::Session::new_funding(config.reports.clone(), token.clone())
                .map_err(|e| Error::Client(Box::new(e)))?;
        let control = inbox::Control::default();
        let handle = Handle {
            sender: control.sender.clone(),
            bytes: control.bytes.clone(),
            command_slots: control.command_slots.clone(),
        };
        let registration = parent
            .information
            .channel_registry
            .reserve(
                role,
                handle.commands(call_bytes.unwrap_or(config.execution.state.max_input_bytes)),
            )
            .map_err(Error::Registry)?;
        let id = registration.id();
        reports.registration = Some(registration);
        let (stop, mut cancelled) = status::channel(false);
        let mut monitor = parent.clone();
        let (mut initialization, receipt) = super::initialization::Signal::new();
        if let Some((activation, lease)) = startup {
            initialization.hold(activation, lease);
        }
        let mut driver = Driver {
            initialization,
            parent,
            config,
            reports,
            inbox: Inbox {
                control: Some(control),
                events: Default::default(),
            },
            role,
            may_disconnect: false,
            client_down: false,
            opening_ledger: None,
            participants,
            opening_sender: None,
            opening_channel: None,
            unbound_message: false,

            clock: Default::default(),
        };
        let task = tokio::spawn(async move {
            let mut owned = Owned {
                start: Some(opening),
                ..Default::default()
            };
            let result = tokio::select! {
                           biased;
                           _=async {if !*cancelled.borrow(){let _=cancelled.changed().await;}}=>Err(Error::Stopped),
                           error=async {loop {if let Err(e)=watch::live(&monitor,&expected){break e;}
            if monitor.changed().await.is_err(){break watch::Error::Unavailable;}}}=>Err(Error::Runtime(error)),
                           result=driver.run(&mut owned,token)=>result,
                       };
            let result = if result.is_ok()
                && (monitor.information.channel_cache.is_closed()
                    || watch::live(&monitor, &expected).is_err())
            {
                Err(Error::Runtime(watch::Error::Unavailable))
            } else {
                result
            };
            driver.finish(owned, result).await
        });
        Ok((
            Running {
                id,
                initialization: receipt,
                handle,
                stop,
                task: Some(task),
            },
            receiver,
        ))
    }
}

struct Driver {
    initialization: super::initialization::Signal,
    parent: runtime::Handle,
    config: Config,
    reports: client::Session,
    inbox: Inbox,
    role: Role,
    may_disconnect: bool,
    client_down: bool,
    opening_ledger: Option<Arc<ae_execution::channels::state::State>>,
    participants: Option<([u8; 32], [u8; 32])>,
    opening_sender: Option<ae_channels::noise::session::Sender>,
    opening_channel: Option<[u8; 32]>,
    unbound_message: bool,

    clock: timers::Clock,
}

// Only the publication is retryable. The watcher and peer inputs have
// already been consumed, and the enclosing driver still owns cancellation.
enum FundingReport<'a> {
    Info(&'static str),
    PeerDisconnected,
    PeerError(&'a mut client::PeerClose),
    SignatureError(&'static str),
    OnChain(client::Payload),
    SnapshotDepth(ae_types::Hash256),
    AssumedDepth(ae_types::Hash256, &'a str),
    Watched(&'a Signed, &'static str),
    Locked(client::Direction),
    Inband {
        message: client::Payload,
        notice: ae_channels::inband::Notice,
    },
    Open {
        funding: &'a mut funding::Funding,
        temporary: &'a [u8],
        channel: &'a [u8],
        limits: execution::Limits,
    },
}

impl FundingReport<'_> {
    async fn deliver(
        mut self,
        reports: &mut client::Session,
        timeout: Duration,
    ) -> Result<(), Error> {
        loop {
            let deadline = Instant::now() + timeout;
            let result = match &mut self {
                Self::Info(info) => reports
                    .report_transition("info", client::Payload::Info((*info).into()), deadline)
                    .await
                    .map(|_| ()),
                Self::PeerError(close) => close.publish(reports, deadline).await,
                Self::PeerDisconnected => reports
                    .transient_report(
                        "info",
                        client::Payload::Info("peer_disconnected".into()),
                        deadline,
                    )
                    .await
                    .map(|_| ()),
                Self::SignatureError(reason) => {
                    reports.report_signature_rejection(reason, deadline).await
                }
                Self::OnChain(payload) => reports
                    .report("on_chain_tx", payload.clone(), None, deadline)
                    .await
                    .map(|_| ()),
                Self::SnapshotDepth(tx) => reports.report_snapshot_depth(*tx, deadline).await,
                Self::AssumedDepth(tx, tag) => {
                    reports.report_assumed_depth(*tx, tag, deadline).await
                }
                Self::Watched(signed, info) => {
                    reports
                        .report_funding_transaction(signed, info, deadline)
                        .await
                }
                Self::Locked(direction) => reports.report_funding_lock(*direction, deadline).await,
                Self::Inband { message, notice } => reports
                    .report(
                        "message",
                        message.clone(),
                        Some(notice.name().into()),
                        deadline,
                    )
                    .await
                    .map(|_| ()),
                Self::Open {
                    funding,
                    temporary,
                    channel,
                    limits,
                } => {
                    // After initialization complete_funding resumes the open
                    // and update reports. Creation failures are wrapped in
                    // Funding and never retried as cache publication errors.
                    reports
                        .complete_funding(
                            funding,
                            temporary,
                            channel,
                            cache::Options::new(),
                            *limits,
                            deadline,
                        )
                        .await
                }
            };
            match result {
                Ok(()) => return Ok(()),
                Err(client::Error::Timeout | client::Error::Cache(cache::Error::Timeout)) => {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                Err(error) => return Err(Error::Client(Box::new(error))),
            }
        }
    }
}

impl Driver {
    fn local_account(&self, negotiation: &ae_channels::opening::Negotiation) -> [u8; 32] {
        let parameters = negotiation.parameters();
        match self.role {
            Role::Initiator => parameters.initiator,
            Role::Responder => parameters.responder,
        }
    }
    fn register_identity(
        &self,
        channel: [u8; 32],
        negotiation: &ae_channels::opening::Negotiation,
    ) -> Result<(), Error> {
        let account = self.local_account(negotiation);
        self.reports
            .register_channel(channel, account)
            .map_err(Error::Registry)
    }
    // OTP reports can reach the client before the opening callback returns.
    // An exception still terminates with the previous state's debug history.
    fn opening_history(&self) -> Option<client::Prepared> {
        self.reports
            .policy()
            .flags
            .enabled("debug")
            .then(|| self.reports.history_checkpoint())
    }
    fn register_opening(
        &self,
        negotiation: &ae_channels::opening::Negotiation,
    ) -> Result<(), Error> {
        self.register_identity(
            negotiation.temporary_id().ok_or(Error::Configuration)?,
            negotiation,
        )
    }
    fn deadline(&self) -> Instant {
        Instant::now() + self.config.operation_timeout
    }
    fn keep_running(&self) -> bool {
        self.role == Role::Responder && self.config.reports.keep_running == Some(true)
    }
    async fn peer_disconnected(&mut self) -> Result<(), Error> {
        let action = ae_channels::lifecycle::disconnected(
            false,
            self.role,
            self.keep_running(),
            self.may_disconnect,
        );
        Self::report_peer_loss(&mut self.reports, action, self.config.operation_timeout).await
    }

    async fn report_peer_loss(
        reports: &mut client::Session,
        action: ae_channels::lifecycle::Disconnect,
        timeout: Duration,
    ) -> Result<(), Error> {
        if action == ae_channels::lifecycle::Disconnect::Reestablish {
            // OTP delivers the notice before fallback fails without a stable
            // state. Its final debug log still belongs to the previous state.
            reports.release_exit_slots();
            FundingReport::PeerDisconnected
                .deliver(reports, timeout)
                .await?;
            return Err(Error::NativeException("function_clause"));
        }
        reports.observe_peer_down(action);
        Ok(())
    }
    async fn report_closed_watch(
        reports: &mut client::Session,
        reason: ae_channels::lifecycle::Stop,
        timeout: Duration,
    ) -> Result<(), Error> {
        // Confirmation records close before the notice. A rollback only
        // reserves space here and records the change and close afterwards.
        reports
            .begin_closed_stop(reason)
            .map_err(|e| Error::Client(Box::new(e)))?;
        reports.release_exit_slots();
        FundingReport::Info(reason.report())
            .deliver(reports, timeout)
            .await
    }

    async fn funding_timeout(&mut self, phase: Phase, state: &str) -> Result<(), Error> {
        // Sending funding_signed marks the responder's update ongoing. OTP
        // tries the same unavailable fallback before checking keep_running.
        if self.role == Role::Responder && matches!(phase, Phase::AwaitingLocked | Phase::Signed) {
            return Err(Error::NativeException("function_clause"));
        }
        self.reports
            .log_closed_timeout(Some(state))
            .map_err(|e| Error::Client(Box::new(e)))?;
        self.reports.release_exit_slots();
        FundingReport::Info("timeout")
            .deliver(&mut self.reports, self.config.operation_timeout)
            .await
    }
    async fn info(&mut self, info: &str) -> Result<(), Error> {
        self.reports
            .report_transition("info", client::Payload::Info(info.into()), self.deadline())
            .await
            .map_err(|e| Error::Client(Box::new(e)))?;
        Ok(())
    }
    fn phase_name(phase: Phase) -> &'static str {
        match phase {
            Phase::AwaitingCreated => "accepted",
            Phase::AwaitingSignature(_) => "awaiting_signature",
            Phase::HalfSigned => "half_signed",
            Phase::AwaitingLocked => "awaiting_locked",
            Phase::Signed => "signed",
            Phase::Closed => "channel_closed",
            Phase::Open => "open",
            Phase::AwaitingBroadcast | Phase::AwaitingWatch => "half_signed",
        }
    }
    // These casts reached the common handler after matching confirmations,
    // snapshots and previously assumed transactions were handled.
    fn unmatched_watch(
        phase: Phase,
        event: watcher::Notification,
        inbox: &mut Inbox,
        reports: &mut client::Session,
    ) -> Result<(), Error> {
        match phase {
            Phase::AwaitingLocked => {
                let _ = reports.log_protocol_error();
                Err(Error::Opening(ae_channels::opening::Error::Protocol))
            }
            // signed/3 postpones until a state change. Use the shared inbox
            // so commands and peer frames retain their order on handoff.
            Phase::Signed => inbox
                .events
                .postpone(
                    Self::phase_name(phase),
                    Input::Event(funding::Event::Chain(event)),
                )
                .map_err(|_| Error::Capacity),
            Phase::Closed => match event {
                watcher::Notification::MinimumDepth {
                    channel,
                    transaction,
                    tag,
                } => reports.log_dropped_depth(channel, transaction, tag),
                watcher::Notification::Unlocked(unlocked) => reports.log_dropped_unlock(&unlocked),
                _ => return Err(Error::Configuration),
            }
            .map_err(|e| Error::Client(Box::new(e))),
            _ => Err(Error::Configuration),
        }
    }
    fn matching_conflict(exchange: &Exchange, error: &codec::Rejected<'_>) -> bool {
        error.error_code == 2.into() && exchange.channel().is_some_and(|id| error.channel_id == id)
    }
    fn postpone(&mut self, phase: Phase, input: Input) -> Result<(), Error> {
        self.inbox
            .events
            .postpone(Self::phase_name(phase), input)
            .map_err(|_| Error::Capacity)
    }
    fn record_change(&mut self, change: &ae_chain::channel::report::Change) -> Result<(), Error> {
        self.reports
            .log_channel_change(change)
            .map_err(|e| Error::Client(Box::new(e)))?;
        self.reports.last_change(Some(change.transaction_hash().0));
        Ok(())
    }
    async fn disconnect(&mut self) -> Result<(), Error> {
        self.reports.observe_client_down(self.may_disconnect);
        if !self.may_disconnect {
            return Err(Error::ClientDisconnected);
        }
        self.client_down = true;
        Ok(())
    }
    async fn request(&mut self, exchange: &mut Exchange) -> Result<(), Error> {
        if exchange.sign_request().is_none() || self.reports.signing_request().is_some() {
            return Ok(());
        }
        let action = self
            .reports
            .request_funding_signature(&self.parent, exchange, signing::Mode::Send, self.deadline())
            .await
            .map_err(|e| Error::Client(Box::new(e)))?;
        if action == signing::Action::Automatic {
            let (tag, pending) = exchange.sign_request().expect("prepared request");
            let signed = pending.signed().clone();
            self.reports
                .accept_funding_signature(
                    &self.parent,
                    exchange,
                    tag,
                    signed,
                    self.config.authentication,
                    self.deadline(),
                )
                .await
                .map_err(|e| Error::Client(Box::new(e)))?;
            self.may_disconnect = true;
        }
        Ok(())
    }
    async fn command(&mut self, exchange: &mut Exchange, command: Command) -> Result<(), Error> {
        if command.deadline > Instant::now() && exchange.phase() == Phase::Closed {
            self.reports
                .log_dropped_signature("unknown", signatures::tag(command.tag), &command.signed)
                .map_err(|e| Error::Client(Box::new(e)))?;
            let _ = command.reply.send(Ok(()));
            return Ok(());
        }
        if command.deadline > Instant::now()
            && signatures::funding_action(exchange.phase(), command.tag)
                == signatures::Action::Protocol
        {
            let _ = command.reply.send(Err(CommandError::Protocol));
            self.reports
                .log_close_atom("protocol_error")
                .map_err(|e| Error::Client(Box::new(e)))?;
            return Err(Error::Opening(ae_channels::opening::Error::Protocol));
        }
        if command.deadline > Instant::now()
            && signatures::funding_action(exchange.phase(), command.tag)
                == signatures::Action::Postpone
        {
            return self.postpone(exchange.phase(), Input::FundingSignature(command));
        }
        let result = if command.deadline <= Instant::now() {
            Err(CommandError::Timeout)
        } else {
            self.accept_signature(exchange, command.tag, *command.signed, command.deadline)
                .await?
        };
        let _ = command.reply.send(result);
        Ok(())
    }
    async fn accept_signature(
        &mut self,
        exchange: &mut Exchange,
        tag: SignTag,
        signed: Signed,
        deadline: Instant,
    ) -> Result<Result<(), CommandError>, Error> {
        let result = self
            .reports
            .accept_funding_signature(
                &self.parent,
                exchange,
                tag,
                signed,
                self.config.authentication,
                deadline.min(self.deadline()),
            )
            .await;
        // Native authentication reads execute in the FSM callback: an
        // operational exception terminates that actor, rather than becoming
        // a rejected signature or disappearing with a cast's unused receipt.
        if matches!(&result, Err(client::Error::Signature(error))
            if matches!(error.as_ref(), AsyncError::Authentication(error) if error.terminates_fsm()))
        {
            return Err(Error::Client(Box::new(result.unwrap_err())));
        }
        let result = result.map_err(|e| CommandError::Signature(Box::new(e)));
        if result.is_ok() {
            self.may_disconnect = true;
        }
        if let Err(CommandError::Signature(error)) = &result
            && let Some(reason) = signature_rejection(error)
        {
            // Native keep_state preserves the pending request. Retry only its
            // error notice while the client is slow to drain earlier reports.
            FundingReport::SignatureError(reason)
                .deliver(&mut self.reports, self.config.operation_timeout)
                .await?;
        }
        Ok(result)
    }
    async fn run(&mut self, owned: &mut Owned, token: cache::Token) -> Result<(), Error> {
        self.initialization
            .activated()
            .await
            .map_err(|_| Error::Stopped)?;
        let initial = owned
            .start
            .as_ref()
            .expect("initial phase")
            .initial_state()
            .map(|state| self.config.timeouts.action(state))
            .transpose()
            .map_err(Error::Timer)?;
        self.reports
            .up(token, None, self.deadline())
            .await
            .map_err(|e| Error::Client(Box::new(e)))?;
        self.initialization.acknowledge();
        if let Some(action) = initial {
            self.clock.arm(action).map_err(Error::Timer)?;
        }
        match owned.start.take().expect("initial phase") {
            opening::Start::Accepted(opening) => {
                self.register_opening(opening.negotiation())?;
                owned.accepted = Some(*opening);
                if self.role == Role::Initiator {
                    owned.opening_history = self.opening_history();
                    self.info("channel_accept").await?;
                }
            }
            opening::Start::Opening(request) => {
                self.open_channel(owned, request).await?;
            }
        }
        owned.exchange = Some(match self.role {
            Role::Initiator => {
                let request = self
                    .parent
                    .prepare_channel_create_raw(
                        owned.accepted.as_ref().expect("accepted opening"),
                        &self.config.create,
                        &self.config.pin,
                        self.config.inputs,
                        self.deadline(),
                    )
                    .await
                    .map_err(Error::Input)?;
                Exchange::initiator_retained(&mut owned.accepted, request)
                    .map_err(Error::Exchange)?
            }
            Role::Responder => {
                Exchange::responder_retained(&mut owned.accepted).map_err(Error::Exchange)?
            }
        });
        owned.opening_history = None;
        self.opening_ledger = None;
        let exchange = owned.exchange.as_mut().expect("funding exchange");
        loop {
            if !self.client_down && !self.reports.connected() {
                self.disconnect().await?;
            }
            self.request(exchange).await?;
            if let Some(channel) = exchange.channel() {
                self.reports
                    .set_channel(channel)
                    .map_err(|e| Error::Client(Box::new(e)))?;
            }
            if matches!(
                exchange.phase(),
                Phase::AwaitingBroadcast | Phase::AwaitingWatch
            ) {
                break;
            }
            let phase = exchange.phase();
            let state = match phase {
                Phase::AwaitingCreated => "accepted",
                Phase::AwaitingSignature(_) => "awaiting_signature",
                Phase::HalfSigned => "half_signed",
                _ => return Err(Error::Configuration),
            };
            self.clock
                .arm(self.config.timeouts.action(state).map_err(Error::Timer)?)
                .map_err(Error::Timer)?;
            let input = if let Some(input) = self.inbox.events.replay(Self::phase_name(phase)) {
                input
            } else if let Some(frame) = exchange.take_postponed() {
                Input::Peer(frame)
            } else if let Some(state) = self.clock.zero() {
                Input::Timeout(state.into())
            } else {
                tokio::select! {
                    command=self.inbox.control.as_mut().expect("command owner").receive(None)=>command.ok_or(Error::Closed)?,
                    _=self.reports.client_closed(),if !self.client_down=>Input::Down,
                    peer=exchange.receive()=>match peer {
                        Some(frame)=>Input::Peer(frame),
                        None=>{
                            self.peer_disconnected().await?;
                            return Err(Error::PeerClosed);
                        }
                    },
                    state=self.clock.wait()=>Input::Timeout(state.into()),
                }
            };
            self.clock.on_event();
            match input {
                Input::FundingSignature(command) => self.command(exchange, command).await?,
                Input::Command(command) => {
                    self.client_command(Self::phase_name(phase), Some(exchange), command)
                        .await?
                }
                Input::Down => self.disconnect().await?,
                Input::Timeout(state) => {
                    if !self.keep_running() {
                        self.funding_timeout(phase, &state).await?;
                        return Err(Error::EventTimeout(state));
                    }
                    tokio::task::yield_now().await;
                }
                Input::Peer(frame) => match (phase, frame.message().map_err(Error::Codec)?) {
                    (Phase::AwaitingCreated, codec::Message::FundingCreated(message)) => {
                        self.parent
                            .receive_channel_funding_created(
                                exchange,
                                &message,
                                &self.config.pin,
                                Decode::default(),
                                self.config.authentication,
                                self.deadline(),
                            )
                            .await
                            .map_err(|e| {
                                if let AsyncError::Protocol(core::exchange::Failure::Update(
                                    error,
                                )) = &e
                                {
                                    let limits =
                                        self.config.authentication.decode(Decode::default());
                                    owned.update_exit = client::ExitReason::update_frame_exit(
                                        error,
                                        &message.updates,
                                        limits.transaction.rlp,
                                    );
                                }
                                Error::Authentication(Box::new(e))
                            })?;
                        self.reports
                            .set_channel(exchange.channel().ok_or(Error::Configuration)?)
                            .map_err(|e| Error::Client(Box::new(e)))?;
                        let logged = self
                            .reports
                            .prepare_peer(
                                client::Direction::Received,
                                &codec::Message::FundingCreated(message),
                            )
                            .map_err(|e| Error::Client(Box::new(e)))?;
                        self.reports.commit_history(logged);
                        FundingReport::Info("funding_created")
                            .deliver(&mut self.reports, self.config.operation_timeout)
                            .await?;
                    }
                    (Phase::HalfSigned, codec::Message::FundingSigned(message)) => {
                        self.parent
                            .receive_channel_funding_signed(
                                exchange,
                                &message,
                                Decode::default(),
                                self.config.authentication,
                                self.deadline(),
                            )
                            .await
                            .map_err(|e| Error::Authentication(Box::new(e)))?;
                        let logged = self
                            .reports
                            .prepare_peer(
                                client::Direction::Received,
                                &codec::Message::FundingSigned(message),
                            )
                            .map_err(|e| Error::Client(Box::new(e)))?;
                        // half_signed/3 only returns the new log after pool admission.
                        owned.opening_history = self.opening_history();
                        self.reports.commit_history(logged);
                    }
                    (
                        _,
                        codec::Message::UpdateError(m)
                        | codec::Message::DepositError(m)
                        | codec::Message::WithdrawError(m),
                    ) if Self::matching_conflict(exchange, &m) => {}
                    (_, codec::Message::Inband { .. }) => {
                        // The initiator knows the ID after signing create. The
                        // responder knows it before requesting the second signature.
                        if exchange.channel().is_some() {
                            self.incoming_message(exchange, &frame).await?;
                        }
                    }
                    _ => self.postpone(phase, Input::Peer(frame))?,
                },
                Input::Event(_) => unreachable!("funding input"),
            }
        }
        owned.funding = Some(
            self.parent
                .fund_channel_retained(&mut owned.exchange, self.config.timeouts.clone())
                .map_err(|e| Error::Funding(Box::new(e)))?,
        );
        let funding = owned.funding.as_mut().expect("watched funding");
        if self.role == Role::Initiator {
            funding
                .broadcast(self.deadline())
                .await
                .map_err(|e| Error::Funding(Box::new(e)))?;
            owned.opening_history = None;
            // Admission succeeded. Retry the notice alone before starting
            // the watch, without consuming another frame or resubmitting.
            FundingReport::Info("funding_signed")
                .deliver(&mut self.reports, self.config.operation_timeout)
                .await?;
        }
        let watch_deadline = self.deadline();
        funding
            .prepare_watch(watch_deadline)
            .await
            .map_err(|e| Error::Funding(Box::new(e)))?;
        let logged = if self.role == Role::Responder {
            let exchange = funding.exchange();
            let pending = exchange.pending().ok_or(Error::Configuration)?;
            let temporary = exchange
                .opening()
                .negotiation()
                .temporary_id()
                .ok_or(Error::Configuration)?;
            let raw = pending.signed().encode();
            let logged = self
                .reports
                .prepare_signature(signing::Tag::FundingCreated, pending.signed())
                .map_err(|e| Error::Client(Box::new(e)))?;
            Some(
                self.reports
                    .prepare_peer_after(
                        Some(logged),
                        client::Direction::Sent,
                        &codec::Message::FundingSigned(codec::Signed {
                            channel_id: &temporary,
                            block_hash: pending.block_hash(),
                            tx: &raw,
                        }),
                    )
                    .map_err(|e| Error::Client(Box::new(e)))?,
            )
        } else {
            None
        };
        funding
            .complete_watch(watch_deadline)
            .map_err(|e| Error::Funding(Box::new(e)))?;
        if let Some(logged) = logged {
            self.reports.commit_history(logged);
        }
        funding.delegate_locks_to_service();
        let report = if self.role == Role::Initiator {
            "funding_signed"
        } else {
            "funding_created"
        };
        let signed = funding
            .exchange()
            .pending()
            .ok_or(Error::Configuration)?
            .signed();
        FundingReport::Watched(signed, report)
            .deliver(&mut self.reports, self.config.operation_timeout)
            .await?;
        let exchange = funding.exchange();
        self.register_identity(
            exchange.channel().ok_or(Error::Configuration)?,
            exchange.opening().negotiation(),
        )?;
        // The native callback reports the watched transaction before selecting
        // the next state's timer, including when that timer is invalid or zero.
        funding
            .arm_timer()
            .map_err(|e| Error::Funding(Box::new(e)))?;
        loop {
            if !self.client_down && !self.reports.connected() {
                self.disconnect().await?;
            }
            let phase = funding.exchange().phase();
            let deadline = self.deadline();
            let input = if funding.has_assumed_depth() {
                Input::Event(
                    funding
                        .next(deadline)
                        .await
                        .map_err(|e| Error::Funding(Box::new(e)))?,
                )
            } else if let Some(input) = self.inbox.events.replay(Self::phase_name(phase)) {
                input
            } else {
                tokio::select! {
                    biased;
                    event=funding.next(deadline)=>match event {
                        Ok(event)=>Input::Event(event),
                        Err(funding::Error::Watcher(watcher::Error::Timeout))|Err(funding::Error::Timeout)=>continue,
                        Err(funding::Error::EventTimeout{..}) if phase==Phase::Closed && self.keep_running()=>{
                            funding.resume_closed_timeout().map_err(|e| Error::Funding(Box::new(e)))?;
                            tokio::task::yield_now().await;
                            continue;
                        },
                        Err(funding::Error::EventTimeout{state})=>{
                            self.funding_timeout(phase, &state).await?;
                            return Err(Error::Funding(Box::new(funding::Error::EventTimeout{state})));
                        },
                        Err(error @ funding::Error::Closed)=>{
                            self.peer_disconnected().await?;
                            return Err(Error::Funding(Box::new(error)));
                        },
                        Err(error)=>return Err(Error::Funding(Box::new(error))),
                    },
                    command=self.inbox.control.as_mut().expect("command owner").receive(None)=>command.ok_or(Error::Closed)?,
                    _=self.reports.client_closed(),if !self.client_down=>Input::Down,
                }
            };
            match input {
                Input::FundingSignature(command) => {
                    self.command(funding.exchange_mut(), command).await?;
                    funding
                        .client_event()
                        .map_err(|e| Error::Funding(Box::new(e)))?;
                }
                Input::Command(command) => {
                    if let super::update_service::Kind::AssumeDepth(hash) = &command.kind {
                        use super::update_service::{CommandError as E, Reply};
                        use ae_channels::assume_depth::Action;
                        if command.limit.deadline() <= Instant::now() {
                            command.answer(Err(E::Timeout));
                        } else {
                            match funding
                                .assume_minimum_depth(*hash)
                                .map_err(|e| Error::Funding(Box::new(e)))?
                            {
                                Action::Inject(_) => command.answer(Ok(Reply::Done)),
                                Action::Postpone => {
                                    self.postpone(phase, Input::Command(command))?
                                }
                                Action::NotReady => command.answer(Err(E::NotReady)),
                                Action::UnknownRequest => command.answer(Err(E::UnknownRequest)),
                                Action::BadAction => {
                                    command.answer(Err(E::NativeException(
                                        "bad_action_from_state_function",
                                    )));
                                    return Err(Error::NativeException(
                                        "bad_action_from_state_function",
                                    ));
                                }
                            }
                        }
                    } else {
                        self.client_command(
                            Self::phase_name(phase),
                            Some(funding.exchange_mut()),
                            command,
                        )
                        .await?;
                    }
                    funding
                        .client_event()
                        .map_err(|e| Error::Funding(Box::new(e)))?;
                }
                Input::Down => {
                    self.disconnect().await?;
                    funding
                        .client_event()
                        .map_err(|e| Error::Funding(Box::new(e)))?;
                }
                Input::Event(funding::Event::OwnLocked { channel, .. }) => {
                    FundingReport::Locked(client::Direction::Sent)
                        .deliver(&mut self.reports, self.config.operation_timeout)
                        .await?;
                    let temporary = funding
                        .exchange()
                        .opening()
                        .negotiation()
                        .temporary_id()
                        .ok_or(Error::Configuration)?;
                    let logged = self
                        .reports
                        .prepare_peer(
                            client::Direction::Sent,
                            &codec::Message::FundingLocked {
                                temporary_channel_id: &temporary,
                                channel_id: &channel,
                            },
                        )
                        .map_err(|e| Error::Client(Box::new(e)))?;
                    funding
                        .complete_own_locked(self.deadline())
                        .map_err(|e| Error::Funding(Box::new(e)))?;
                    self.reports.commit_history(logged);
                }
                Input::Event(funding::Event::Chain(watcher::Notification::Closed {
                    channel,
                    report,
                })) => {
                    if funding.exchange().channel() != Some(channel) {
                        return Err(Error::Configuration);
                    }
                    // Install the replacement watch before publishing the close.
                    // The inbox replays queued inputs under channel_closed next.
                    funding
                        .watch_closed(&report.transaction, self.deadline())
                        .await
                        .map_err(|e| Error::Funding(Box::new(e)))?;
                    self.reports
                        .last_change(Some(report.fields.transaction_hash.0));
                    self.reports
                        .log_channel_closed(&report)
                        .map_err(|e| Error::Client(Box::new(e)))?;
                    let payload = client::onchain_payload(&report.transaction, "channel_closed")
                        .map_err(|e| Error::Client(Box::new(e)))?;
                    FundingReport::OnChain(payload)
                        .deliver(&mut self.reports, self.config.operation_timeout)
                        .await?;
                    funding
                        .client_event()
                        .map_err(|e| Error::Funding(Box::new(e)))?;
                }
                Input::Event(funding::Event::Chain(watcher::Notification::Change(change))) => {
                    use ae_chain::channel::report::ChangeKind;
                    use ae_channels::{lifecycle, unilateral::flow::inner};
                    use ae_tx::TransactionKind;

                    if phase == Phase::Closed && change.kind == ChangeKind::Changed {
                        let expected = funding.closed_hash().ok_or(Error::Configuration)?;
                        let hash = change.transaction_hash();
                        self.reports.last_change(Some(hash.0));
                        if let lifecycle::ClosedEvent::Stop(reason) = lifecycle::closed_change(
                            expected,
                            hash,
                            funding.exchange().channel() == Some(change.channel_id),
                        ) {
                            Self::report_closed_watch(
                                &mut self.reports,
                                reason,
                                self.config.operation_timeout,
                            )
                            .await?;
                            self.reports
                                .log_zombie_channel(&change)
                                .map_err(|e| Error::Client(Box::new(e)))?;
                            return Err(Error::ZombieChannel);
                        }
                        continue;
                    }
                    let signed = &change.latest.transaction;
                    let kind = inner(signed).kind();
                    if kind == TransactionKind::ChannelForceProgress {
                        // Both changed and closing casts log before dispatch.
                        // An earlier postponed peer lock can move the replay
                        // into open, where the established owner handles it.
                        self.record_change(&change)?;
                        match phase {
                            Phase::AwaitingLocked | Phase::Closed => self.postpone(
                                phase,
                                Input::Event(funding::Event::Chain(watcher::Notification::Change(
                                    change,
                                ))),
                            )?,
                            Phase::Signed => {
                                let observed = self
                                    .parent
                                    .channel_closing_observation(
                                        change.channel_id,
                                        Default::default(),
                                        self.deadline(),
                                    )
                                    .await
                                    .map_err(|e| Error::Observation(Box::new(e)))?;
                                if observed.channel.is_none() {
                                    return Err(Error::NativeException("badmatch"));
                                }
                                // The create is still pending until the peer lock.
                                // The original callback catches no_tx here and
                                // keeps the logged event without a client report.
                                debug_assert!(
                                    funding
                                        .exchange()
                                        .opening()
                                        .negotiation()
                                        .ledger()
                                        .latest_signed()
                                        .is_err()
                                );
                            }
                            _ => return Err(Error::Configuration),
                        }
                        funding
                            .client_event()
                            .map_err(|e| Error::Funding(Box::new(e)))?;
                        continue;
                    }
                    if change.kind == ChangeKind::Closing {
                        if change.channel.is_solo_closing() {
                            // Only the peer lock installs the signed create.
                            // Unlike force progress, the native closing check
                            // rethrows no_tx. Terminate with the prior history,
                            // before committing the tentative receive row.
                            return Err(Error::NativeException("no_tx"));
                        }
                        // A stale closing notification can describe an active
                        // channel. Keep its hash without disturbing funding.
                        self.record_change(&change)?;
                        continue;
                    }
                    // The local lock clears chain_op before the peer's lock.
                    // The pending create still exists then, but it no longer
                    // constrains subsequent ordinary channel changes.
                    let expected = funding.depth_state.watch().map(|w| w.transaction);
                    if let Some(stop) =
                        lifecycle::ordinary_change(expected, change.transaction_hash())
                    {
                        let exchange = funding.exchange();
                        let channel = exchange.channel().ok_or(Error::Configuration)?;
                        let sender = exchange.opening().sender();
                        let mut close = client::PeerClose::new(stop.report());
                        self.reports.release_exit_slots();
                        FundingReport::PeerError(&mut close)
                            .deliver(&mut self.reports, self.config.operation_timeout)
                            .await?;
                        let deadline = self.deadline();
                        let _ = close
                            .resume(&mut self.reports, &sender, &channel, deadline)
                            .await;
                        return Err(Error::UnexpectedChainChange);
                    }
                    // Reserve the receipt and report together. Only publication
                    // may repeat while waiting for the client to catch up.
                    self.reports
                        .log_reported_change(&change, signed, "channel_changed", None)
                        .map_err(|e| Error::Client(Box::new(e)))?;
                    self.reports.last_change(Some(change.transaction_hash().0));
                    let payload = client::onchain_payload(signed, "channel_changed")
                        .map_err(|e| Error::Client(Box::new(e)))?;
                    FundingReport::OnChain(payload)
                        .deliver(&mut self.reports, self.config.operation_timeout)
                        .await?;
                    if kind == TransactionKind::ChannelSnapshotSolo
                        && inner(signed).origin().is_ok_and(|origin| {
                            origin.0
                                == self.local_account(funding.exchange().opening().negotiation())
                        })
                    {
                        funding
                            .watch_snapshot(signed, self.deadline())
                            .await
                            .map_err(|e| Error::Funding(Box::new(e)))?;
                    }
                }
                Input::Event(funding::Event::Chain(watcher::Notification::MinimumDepth {
                    channel,
                    transaction,
                    tag,
                })) if funding.confirms_close(channel, transaction, &tag) => {
                    let reason = ae_channels::lifecycle::Stop::ClosedConfirmed;
                    Self::report_closed_watch(
                        &mut self.reports,
                        reason,
                        self.config.operation_timeout,
                    )
                    .await?;
                    return Err(Error::ClosedConfirmed);
                }
                Input::Event(funding::Event::Chain(watcher::Notification::MinimumDepth {
                    transaction: Some(transaction),
                    tag,
                    ..
                })) if tag == "snapshot_solo" => {
                    FundingReport::SnapshotDepth(transaction)
                        .deliver(&mut self.reports, self.config.operation_timeout)
                        .await?;
                }
                Input::Event(funding::Event::Chain(watcher::Notification::MinimumDepth {
                    transaction: Some(transaction),
                    tag,
                    ..
                })) if funding.depth_state.was_assumed(transaction) => {
                    FundingReport::AssumedDepth(transaction, &tag)
                        .deliver(&mut self.reports, self.config.operation_timeout)
                        .await?;
                    funding.depth_state.take_assumed(transaction);
                }
                Input::Event(funding::Event::Chain(event)) => {
                    Self::unmatched_watch(phase, event, &mut self.inbox, &mut self.reports)?;
                }
                Input::Peer(frame) | Input::Event(funding::Event::Peer(frame)) => {
                    let message = frame.message().map_err(Error::Codec)?;
                    if matches!(message, codec::Message::Inband { .. }) {
                        self.incoming_message(funding.exchange(), &frame).await?;
                        funding
                            .client_event()
                            .map_err(|e| Error::Funding(Box::new(e)))?;
                        continue;
                    }
                    if phase == Phase::Closed {
                        match &message {
                            codec::Message::UpdateError(m)
                            | codec::Message::DepositError(m)
                            | codec::Message::WithdrawError(m)
                                if Self::matching_conflict(funding.exchange(), m) => {}
                            _ => self
                                .reports
                                .log_dropped_peer(&message)
                                .map_err(|e| Error::Client(Box::new(e)))?,
                        }
                        funding
                            .client_event()
                            .map_err(|e| Error::Funding(Box::new(e)))?;
                        continue;
                    }
                    if let codec::Message::FundingLocked {
                        temporary_channel_id,
                        channel_id,
                    } = message
                    {
                        if phase == Phase::AwaitingLocked {
                            self.postpone(phase, Input::Peer(frame))?;
                            funding
                                .client_event()
                                .map_err(|e| Error::Funding(Box::new(e)))?;
                            continue;
                        }
                        funding
                            .exchange()
                            .check_locked(temporary_channel_id, channel_id)
                            .map_err(Error::Exchange)?;
                        let logged = self
                            .reports
                            .prepare_peer(
                                client::Direction::Received,
                                &codec::Message::FundingLocked {
                                    temporary_channel_id,
                                    channel_id,
                                },
                            )
                            .map_err(|e| Error::Client(Box::new(e)))?;
                        self.reports.commit_history(logged);
                        FundingReport::Locked(client::Direction::Received)
                            .deliver(&mut self.reports, self.config.operation_timeout)
                            .await?;
                        FundingReport::Open {
                            funding,
                            temporary: temporary_channel_id,
                            channel: channel_id,
                            limits: self.config.execution,
                        }
                        .deliver(&mut self.reports, self.config.operation_timeout)
                        .await?;
                        return Ok(());
                    }
                    match &message {
                        codec::Message::Shutdown(_) if phase == Phase::Signed => {
                            // A different channel ID fails at native dispatch. With
                            // the final ID, validation has no round until peer lock
                            // and recovery fails. Neither path logs or replies.
                            return Err(Error::NativeException("function_clause"));
                        }
                        // awaiting_locked handles these before common conflict handling.
                        codec::Message::DepositError(_) | codec::Message::WithdrawError(_)
                            if phase == Phase::AwaitingLocked =>
                        {
                            self.reports
                                .log_dropped_peer(&message)
                                .map_err(|e| Error::Client(Box::new(e)))?;
                        }
                        // The watch already has the on-chain ID. Consume a
                        // matching straggler before applying the phase fallback.
                        codec::Message::UpdateError(m)
                        | codec::Message::DepositError(m)
                        | codec::Message::WithdrawError(m)
                            if Self::matching_conflict(funding.exchange(), m) => {}
                        // Like an early funding lock, adjustment locks wait
                        // for a phase change. Other unexpected casts close in
                        // awaiting_locked and are postponed in signed.
                        codec::Message::DepositLocked(_) | codec::Message::WithdrawLocked(_) => {
                            self.postpone(phase, Input::Peer(frame))?;
                        }
                        _ if phase == Phase::AwaitingLocked => {
                            let _ = self.reports.log_protocol_error();
                            return Err(Error::Opening(ae_channels::opening::Error::Protocol));
                        }
                        _ => self.postpone(phase, Input::Peer(frame))?,
                    }
                    funding
                        .client_event()
                        .map_err(|e| Error::Funding(Box::new(e)))?;
                }
                Input::Timeout(_) | Input::Event(funding::Event::PendingPeer(_)) => {
                    unreachable!("funding input")
                }
            }
        }
    }
}

// Native create verification collapses authentication rejections to
// bad_signature. Operational failures and native exceptions retain their
// structured error; they are never reclassified as a bad signature.
fn signature_rejection(error: &client::Error) -> Option<&'static str> {
    let client::Error::Signature(error) = error else {
        return None;
    };
    match error.as_ref() {
        AsyncError::Authentication(authentication::Error::Verification(
            ae_chain::channel::authentication::Error::Rejected(_),
        )) => Some("bad_signature"),
        AsyncError::Authentication(authentication::Error::Verification(
            ae_chain::channel::authentication::Error::NotCreateTransaction,
        )) => Some("not_create_tx"),
        AsyncError::Protocol(core::exchange::Failure::State(
            ae_execution::channels::state::Error::Rejected(reason),
        )) => Some(reason),
        _ => None,
    }
}
