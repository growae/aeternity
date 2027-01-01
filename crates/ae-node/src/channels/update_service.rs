// Owned updates, unilateral commands and closing lifecycle. Other client protocols
// leave with their exact live session and postponed inputs.
use super::inbox::{Inbox, Input};
use super::run_limit::RunLimit;
use super::{
    client, execution, funding,
    funding_service::Established,
    update_session::{self as round, Phase, Session},
    updates, watch,
};
use crate::runtime;
use ae_channels::{
    codec,
    noise::{Role, session::Received},
    signing, timers,
    updates::flow::{self, PeerKind, State},
};
use ae_execution::channels::state::Signed;
use ae_tx::channels::Update;
use ae_types::Unsigned;
use std::{sync::Arc, time::Duration};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch as signal},
    task::JoinHandle,
    time::{Instant, timeout_at},
};

#[cfg(test)]
pub(in crate::channels) mod inspection;

#[cfg(test)]
const MAILBOX: usize = 32;
#[cfg(test)]
const BYTES: usize = 16 << 20;
#[derive(Clone)]
pub struct Config {
    pub updates: round::Config,
    pub operation_timeout: Duration,
    pub message_forwarding: bool,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            updates: Default::default(),
            operation_timeout: Duration::from_secs(30),
            message_forwarding: false,
        }
    }
}
#[derive(Debug)]
pub enum Error {
    ClientDisconnected,
    Configuration,
    Capacity,
    Closed,
    Stopped,
    Timeout,
    Completed,
    Task,
    PeerClosed,
    EventTimeout(String),
    ProtocolError,
    NativeException(&'static str),
    Timer(timers::Error),
    Node(watch::Error),
    Round(Box<round::Error>),
}
#[derive(Debug)]
pub enum CommandError {
    NotReady,
    NotAllowedNow,
    Capacity,
    Closed,
    Timeout,
    Completed,
    UnknownRequest,
    NativeException(&'static str),
    Query(ae_channels::query::Error),
    Client(Box<client::Error>),
    Round(Box<round::Error>),
}
#[derive(Debug)]
pub enum Reply {
    Query(ae_channels::query::Reply),
    Done,
    History(client::HistorySnapshot),
    Prepared(round::Prepared),
    DryRun(Box<ae_state::calls::Call>),
    Conflict,
}
struct Receipt {
    reply: Result<Reply, CommandError>,
    _bytes: OwnedSemaphorePermit,
}
pub struct Ticket(Option<oneshot::Receiver<Receipt>>);
impl Ticket {
    pub async fn wait(&mut self, deadline: Instant) -> Result<Reply, CommandError> {
        let receiver = self.0.as_mut().ok_or(CommandError::Completed)?;
        let receipt = timeout_at(deadline, receiver)
            .await
            .map_err(|_| CommandError::Timeout)?;
        self.0 = None;
        receipt.map_err(|_| CommandError::Closed)?.reply
    }
}
pub(super) enum Kind {
    #[cfg(test)]
    Inspection(Option<oneshot::Sender<Result<inspection::Snapshot, CommandError>>>),
    AssumeDepth(ae_types::Hash256),
    Reattach {
        attachment: client::Attachment,
        token: super::cache::Token,
    },
    Query {
        request: ae_channels::query::Request,
        maximum: usize,
    },
    LogKeep(usize),
    PruneCalls,
    History(client::HistoryQuery),
    Attach(Option<Box<(ae_channels::opening::reconnect::Transport, Received)>>),
    Leave,
    Adjustment(Box<super::adjustment::Command<ae_channels::unilateral::RawOptions>>),
    Mutual {
        options: ae_channels::mutual::RawOptions,
        block: updates::Block,
    },
    ForceProgress {
        update: super::force_progress::Call,
        options: super::force_progress::RawOptions,
        block: updates::Block,
    },
    Unilateral {
        kind: ae_channels::unilateral::Kind,
        options: ae_channels::unilateral::RawOptions,
        block: updates::Block,
    },
    Contract {
        request: Arc<updates::Contract>,
        metadata: Arc<[Update]>,
        block: updates::Block,
        dry_run: bool,
    },
    Update {
        updates: Arc<[Update]>,
        block: updates::Block,
    },
    Signature {
        tag: signing::Tag,
        signed: Box<Signed>,
    },
    Rejection {
        tag: signing::Tag,
        code: u16,
    },
    Abort {
        tag: Option<signing::Tag>,
        code: signing::abort::Code,
    },
    Message {
        from: Option<Arc<[u8]>>,
        to: Arc<[u8]>,
        info: Arc<[u8]>,
    },
    Handoff,
}
pub(super) struct Command {
    pub(super) kind: Kind,
    pub(super) limit: RunLimit,
    pub(super) mailbox_slot: Option<OwnedSemaphorePermit>,
    reply: oneshot::Sender<Receipt>,
    bytes: OwnedSemaphorePermit,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Status {
    pub phase: Phase,
    pub round: Unsigned,
    pub connected: bool,
    pub peer_connected: bool,
}
#[derive(Clone)]
pub struct Commands {
    sender: mpsc::Sender<Input>,
    bytes: Arc<Semaphore>,
    call_bytes: usize,
    pub(super) command_slots: Option<Arc<Semaphore>>,
}
impl Commands {
    pub fn assume_minimum_depth(
        &self,
        hash: ae_types::Hash256,
        deadline: Instant,
    ) -> Result<Ticket, CommandError> {
        self.command(Kind::AssumeDepth(hash), 256, deadline)
    }
    pub(super) fn new(
        sender: mpsc::Sender<Input>,
        bytes: Arc<Semaphore>,
        call_bytes: usize,
    ) -> Self {
        Self {
            sender,
            bytes,
            call_bytes,
            command_slots: None,
        }
    }
    pub(super) fn for_control(control: &super::inbox::Control, call_bytes: usize) -> Self {
        Self {
            sender: control.sender.clone(),
            bytes: control.bytes.clone(),
            call_bytes,
            command_slots: Some(control.command_slots.clone()),
        }
    }
    pub fn message(
        &self,
        from: Option<Arc<[u8]>>,
        to: Arc<[u8]>,
        info: Arc<[u8]>,
        deadline: Instant,
    ) -> Result<Ticket, CommandError> {
        if info.len() > codec::MAX_INBAND_MESSAGE
            || to.len() > 255
            || from.as_ref().is_some_and(|x| x.len() > 255)
        {
            return Err(CommandError::Capacity);
        }
        let weight = 512 + 2 * (info.len() + to.len() + from.as_ref().map_or(0, |x| x.len()));
        self.command(Kind::Message { from, to, info }, weight, deadline)
    }
    pub fn reconnect_client(
        &self,
        attachment: client::Attachment,
        token: super::cache::Token,
        deadline: Instant,
    ) -> Result<Ticket, CommandError> {
        self.command(Kind::Reattach { attachment, token }, 1024, deadline)
    }
    pub fn query(
        &self,
        request: ae_channels::query::Request,
        maximum: usize,
        deadline: Instant,
    ) -> Result<Ticket, CommandError> {
        let input = request.input_bytes().map_err(CommandError::Query)?;
        if maximum == 0 || maximum > 16 << 20 {
            return Err(CommandError::Capacity);
        }
        self.command(Kind::Query { request, maximum }, input + maximum, deadline)
    }
    pub fn change_log_keep(&self, keep: usize, deadline: Instant) -> Result<Ticket, CommandError> {
        if keep > ae_channels::client::MAXIMUM_KEEP {
            return Err(CommandError::Capacity);
        }
        self.command(Kind::LogKeep(keep), 512, deadline)
    }
    pub fn prune_local_calls(&self, deadline: Instant) -> Result<Ticket, CommandError> {
        self.command(Kind::PruneCalls, 512, deadline)
    }
    pub fn history(
        &self,
        query: client::HistoryQuery,
        deadline: Instant,
    ) -> Result<Ticket, CommandError> {
        self.command(Kind::History(query), 16_384, deadline)
    }
    pub fn leave(&self, deadline: Instant) -> Result<Ticket, CommandError> {
        self.command(Kind::Leave, 512, deadline)
    }
    pub fn adjustment(
        &self,
        command: super::adjustment::Command,
        deadline: Instant,
    ) -> Result<Ticket, CommandError> {
        let options = (&command.options).into();
        self.adjustment_raw(command.with_options(options), deadline)
    }
    pub fn adjustment_raw(
        &self,
        command: super::adjustment::Command<ae_channels::unilateral::RawOptions>,
        deadline: Instant,
    ) -> Result<Ticket, CommandError> {
        if !command.options.bounded()
            || command.amount.as_bytes().len() > 4096
            || command.metadata.len() > 1023
        {
            return Err(CommandError::Capacity);
        }
        let weight = command
            .metadata
            .iter()
            .fold(command.amount.as_bytes().len(), |n, data| {
                n.saturating_add(data.len())
                    .saturating_add(std::mem::size_of::<Update>())
            });
        if weight > (1 << 20) {
            return Err(CommandError::Capacity);
        }
        if let updates::Block::Policy(policy) = &command.block {
            policy.normalize().map_err(|_| CommandError::Capacity)?;
        }
        self.command(
            Kind::Adjustment(Box::new(command)),
            (2 << 20) + 32768,
            deadline,
        )
    }
    pub fn mutual_close(
        &self,
        options: ae_channels::mutual::Options,
        block: updates::Block,
        deadline: Instant,
    ) -> Result<Ticket, CommandError> {
        self.mutual_close_raw((&options).into(), block, deadline)
    }
    pub fn mutual_close_raw(
        &self,
        options: ae_channels::mutual::RawOptions,
        block: updates::Block,
        deadline: Instant,
    ) -> Result<Ticket, CommandError> {
        if !options.bounded() {
            return Err(CommandError::Capacity);
        }
        if let updates::Block::Policy(policy) = &block {
            policy.normalize().map_err(|_| CommandError::Capacity)?;
        }
        self.command(Kind::Mutual { options, block }, (2 << 20) + 32768, deadline)
    }
    pub fn unilateral(
        &self,
        kind: ae_channels::unilateral::Kind,
        options: ae_channels::unilateral::Options,
        block: updates::Block,
        deadline: Instant,
    ) -> Result<Ticket, CommandError> {
        self.unilateral_raw(kind, (&options).into(), block, deadline)
    }
    pub fn unilateral_raw(
        &self,
        kind: ae_channels::unilateral::Kind,
        options: ae_channels::unilateral::RawOptions,
        block: updates::Block,
        deadline: Instant,
    ) -> Result<Ticket, CommandError> {
        if !options.bounded() {
            return Err(CommandError::Capacity);
        }
        if let updates::Block::Policy(policy) = &block {
            policy.normalize().map_err(|_| CommandError::Capacity)?;
        }
        self.command(
            Kind::Unilateral {
                kind,
                options,
                block,
            },
            (2 << 20) + 32768,
            deadline,
        )
    }
    pub fn force_progress(
        &self,
        update: Update,
        options: super::force_progress::Options,
        block: updates::Block,
        deadline: Instant,
    ) -> Result<Ticket, CommandError> {
        self.force_progress_raw(
            super::force_progress::Call::Update(Box::new(update)),
            (&options).into(),
            block,
            deadline,
        )
    }
    pub fn force_progress_raw(
        &self,
        update: super::force_progress::Call,
        options: super::force_progress::RawOptions,
        block: updates::Block,
        deadline: Instant,
    ) -> Result<Ticket, CommandError> {
        if !options.bounded() || !update.bounded(&0.into(), self.call_bytes) {
            return Err(CommandError::Capacity);
        }
        if let updates::Block::Policy(policy) = &block {
            policy.normalize().map_err(|_| CommandError::Capacity)?;
        }
        self.command(
            Kind::ForceProgress {
                update,
                options,
                block,
            },
            self.call_bytes.saturating_add(32768),
            deadline,
        )
    }
    fn command(
        &self,
        kind: Kind,
        weight: usize,
        deadline: Instant,
    ) -> Result<Ticket, CommandError> {
        self.enqueue(kind, weight, RunLimit::Until(deadline))
    }
    fn enqueue(&self, kind: Kind, weight: usize, limit: RunLimit) -> Result<Ticket, CommandError> {
        if limit.deadline() <= Instant::now() {
            return Err(CommandError::Timeout);
        }
        let bytes = self
            .bytes
            .clone()
            .try_acquire_many_owned(u32::try_from(weight).map_err(|_| CommandError::Capacity)?)
            .map_err(|_| CommandError::Capacity)?;
        let mailbox_slot = self
            .command_slots
            .as_ref()
            .map(|slots| slots.clone().try_acquire_owned())
            .transpose()
            .map_err(|_| CommandError::Capacity)?;
        let (reply, rx) = oneshot::channel();
        self.sender
            .try_send(Input::Command(Command {
                mailbox_slot,
                kind,
                limit,
                reply,
                bytes,
            }))
            .map_err(|e| match e {
                mpsc::error::TrySendError::Full(_) => CommandError::Capacity,
                mpsc::error::TrySendError::Closed(_) => CommandError::Closed,
            })?;
        Ok(Ticket(Some(rx)))
    }
    pub fn contract(
        &self,
        request: Arc<updates::Contract>,
        metadata: Arc<[Update]>,
        block: updates::Block,
        dry_run: bool,
        deadline: Instant,
    ) -> Result<Ticket, CommandError> {
        let bytes = request.input_bytes().ok_or(CommandError::Capacity)?;
        if bytes > 1 << 20
            || metadata.len() >= 1024
            || !metadata.iter().all(|u| matches!(u, Update::Meta { .. }))
            || !execution::bounded_updates(&metadata, &0.into(), (1 << 20) - bytes)
            || (dry_run && !matches!(request.as_ref(), updates::Contract::Call { .. }))
        {
            return Err(CommandError::Capacity);
        }
        if let updates::Block::Policy(policy) = &block {
            policy.normalize().map_err(|_| CommandError::Capacity)?;
        }
        self.command(
            Kind::Contract {
                request,
                metadata,
                block,
                dry_run,
            },
            (2 << 20) + 32768 + self.call_bytes,
            deadline,
        )
    }
    pub fn update(
        &self,
        updates: Arc<[Update]>,
        block: updates::Block,
        deadline: Instant,
    ) -> Result<Ticket, CommandError> {
        if !execution::bounded_updates(&updates, &0.into(), 1 << 20) {
            return Err(CommandError::Capacity);
        }
        if let updates::Block::Policy(policy) = &block {
            policy.normalize().map_err(|_| CommandError::Capacity)?;
        }
        // Input plus bounded request and call-result output, including a queued
        // result whose caller has not consumed its receipt yet.
        let calls = updates.iter().any(|u| {
            matches!(
                u,
                Update::CreateContract { .. } | Update::CallContract { .. }
            )
        });
        let weight = (2 << 20)
            + updates.len() * std::mem::size_of::<Option<ae_state::calls::Call>>()
            + if calls { self.call_bytes } else { 0 };
        self.command(Kind::Update { updates, block }, weight, deadline)
    }
    pub fn submit_signature(
        &self,
        tag: signing::Tag,
        signed: Signed,
        deadline: Instant,
    ) -> Result<Ticket, CommandError> {
        self.signature(tag, signed, RunLimit::Until(deadline))
    }
    // aesc_fsm:signing_response/3 casts signed transactions. The FSM can
    // postpone one across several states before starting the bounded callback.
    pub(super) fn cast_signature(
        &self,
        tag: signing::Tag,
        signed: Signed,
        timeout: Duration,
    ) -> Result<(), CommandError> {
        self.signature(tag, signed, RunLimit::Service(timeout))
            .map(drop)
    }
    fn signature(
        &self,
        tag: signing::Tag,
        signed: Signed,
        limit: RunLimit,
    ) -> Result<Ticket, CommandError> {
        let weight =
            signing::transaction_weight(&signed).map_err(|_| CommandError::Capacity)? * 2 + 512;
        self.enqueue(
            Kind::Signature {
                tag,
                signed: Box::new(signed),
            },
            weight,
            limit,
        )
    }
    pub fn reject_signature(
        &self,
        tag: signing::Tag,
        code: u16,
        deadline: Instant,
    ) -> Result<Ticket, CommandError> {
        self.command(Kind::Rejection { tag, code }, 512, deadline)
    }
    pub fn abort_signature(
        &self,
        tag: Option<signing::Tag>,
        code: signing::abort::Code,
        deadline: Instant,
    ) -> Result<Ticket, CommandError> {
        let weight = code
            .bytes()
            .checked_add(512)
            .filter(|n| *n <= signing::MAX_BYTES)
            .ok_or(CommandError::Capacity)?;
        self.command(Kind::Abort { tag, code }, weight, deadline)
    }
}
#[derive(Clone)]
pub struct Handle {
    commands: Commands,
    status: signal::Receiver<Status>,
}
impl std::ops::Deref for Handle {
    type Target = Commands;
    fn deref(&self) -> &Commands {
        &self.commands
    }
}
impl Handle {
    pub fn attach_responder(
        &self,
        transport: ae_channels::opening::reconnect::Transport,
        first: Received,
        deadline: Instant,
    ) -> Result<Ticket, CommandError> {
        self.command(
            Kind::Attach(Some(Box::new((transport, first)))),
            1024,
            deadline,
        )
    }
    pub fn status(&self) -> Status {
        self.status.borrow().clone()
    }
    pub fn handoff(&self, deadline: Instant) -> Result<Ticket, CommandError> {
        self.command(Kind::Handoff, 512, deadline)
    }
}
impl Command {
    pub(super) fn is_signing_response(&self) -> bool {
        matches!(self.kind, Kind::Signature { .. } | Kind::Rejection { .. })
    }

    pub(super) fn drop_signing_response(
        self,
        reports: &mut client::Session,
        history_tag: &str,
    ) -> Result<(), round::Error> {
        match &self.kind {
            Kind::Signature { tag, signed } => {
                reports.log_dropped_signature(history_tag, *tag, signed)
            }
            Kind::Rejection { tag, code } => {
                reports.log_dropped_signature_error(history_tag, *tag, *code)
            }
            _ => return Err(round::Error::Phase),
        }
        .map_err(|e| round::Error::Client(Box::new(e)))?;
        self.answer(Ok(Reply::Done));
        Ok(())
    }

    pub(super) fn answer(self, reply: Result<Reply, CommandError>) {
        let _ = self.reply.send(Receipt {
            reply,
            _bytes: self.bytes,
        });
    }
}

pub enum Reason {
    Requested,
    Event(funding::Event),
    Operational {
        error: round::Error,
        event: Option<funding::Event>,
    },
    PeerDisconnected,
}
pub struct Handoff {
    pub session: Session,
    pub reason: Reason,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stopped {
    pub reason: round::Stop,
    pub channel: [u8; 32],
    pub round: Unsigned,
    pub state_hash: ae_types::Hash256,
}
pub enum Outcome {
    Handoff(Box<Handoff>),
    Stopped(Stopped),
}
impl Outcome {
    pub fn into_handoff(self) -> Option<Handoff> {
        match self {
            Self::Handoff(handoff) => Some(*handoff),
            _ => None,
        }
    }
}
pub struct Running {
    pub handle: Handle,
    stop: signal::Sender<bool>,
    task: Option<JoinHandle<Result<Outcome, Error>>>,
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
    pub fn start_channel_updates(
        &self,
        established: Established,
        config: Config,
    ) -> Result<Running, Error> {
        if config.operation_timeout.is_zero()
            || config.operation_timeout > Duration::from_secs(3600)
        {
            return Err(Error::Configuration);
        }
        let session = established
            .updates(self, config.updates.clone())
            .map_err(|e| Error::Round(Box::new(e)))?;
        self.start_update_session(session, config)
    }
    fn start_update_session(&self, session: Session, config: Config) -> Result<Running, Error> {
        self.start_update_session_retained(&mut Some(session), config, InbandDelivery::Standalone)
    }
    pub(super) fn start_update_session_retained(
        &self,
        owner: &mut Option<Session>,
        config: Config,
        inband_delivery: InbandDelivery,
    ) -> Result<Running, Error> {
        let session = owner.as_mut().ok_or(Error::Configuration)?;
        if self.information.channel_cache.is_closed() {
            return Err(Error::Closed);
        }
        let executor = tokio::runtime::Handle::try_current().map_err(|_| Error::Closed)?;
        if config.operation_timeout.is_zero()
            || config.operation_timeout > Duration::from_secs(3600)
        {
            return Err(Error::Configuration);
        }
        session
            .check_parent(self)
            .map_err(|e| Error::Round(Box::new(e)))?;
        let role = session.role();
        let keep_running = session.reports().policy().keep_running == Some(true);
        let monitor = session.reports().monitor();
        let timeouts = session.timeouts().clone();
        let initial_status = status_of(session)?;
        let mut parent = self.clone().without_http();
        let importer = Arc::downgrade(&parent.importer().ok_or(Error::Closed)?);
        // No fallible work remains after moving the dispatcher or phase owner.
        let (mut inbox, continuation) = session.take_dispatcher();
        let Continuation {
            status,
            clock,
            client_down,
            transfer_settlement,
            rejection,
        } = match continuation {
            Some(continuation) => continuation,
            None => {
                let (status, _) = signal::channel(initial_status.clone());
                Continuation {
                    status,
                    clock: Default::default(),
                    client_down: false,
                    transfer_settlement: false,
                    rejection: None,
                }
            }
        };
        // Explicit handoff can outlive the retiring frontend. Preserve a
        // signed unlock watch only if it was already detached on resume.
        // Preserve the exception at resume, but process it at its ordered
        // DOWN. A call already ahead of that event still sees the old client.
        let retain_settlement =
            transfer_settlement && !client_down && !session.reports().connected();
        status.send_replace(initial_status);
        let control = inbox.control.get_or_insert_with(Default::default);
        // A standalone owner can resume a validated peer proposal after
        // losing its signer, before this dispatcher ever monitored it. Let
        // settle_internal detach that client before retrying preparation.
        // An existing ordered monitor survives handoff unchanged.
        if session.reports().connected() {
            control.monitor(session.reports());
        }
        let handle = Handle {
            commands: Commands::for_control(
                control,
                config.updates.execution.state.max_input_bytes,
            ),
            status: status.subscribe(),
        };
        let (stop, mut cancelled) = signal::channel(false);
        let mut driver = Driver {
            inband_delivery,
            inbox,
            session: owner.take().expect("validated session owner"),
            config,
            status,
            monitor,
            client_down,
            retain_settlement,
            role,
            keep_running,
            timeouts,
            clock,
            rejection,
        };
        let task = executor.spawn(async move {
            let result = tokio::select! {
                biased;
                error = interrupted(&mut cancelled, &mut parent, &importer) => Err(error),
                result=driver.run()=>result,
            };
            // The selected future only borrows Driver. Stop, runtime loss and
            // ordinary exits retain the session until final reporting finishes.
            // Closing the node's watcher/cache can wake the driver before the
            // runtime status subscription. Such a session cannot be resumed.
            let result = if matches!(result, Ok(Exit::Handoff(_)))
                && (parent.information.channel_cache.is_closed()
                    || watch::live(&parent, &importer).is_err())
            {
                Err(Error::Node(watch::Error::Unavailable))
            } else {
                result
            };
            driver
                .finish(result, interrupted(&mut cancelled, &mut parent, &importer))
                .await
        });
        Ok(Running {
            handle,
            stop,
            task: Some(task),
        })
    }
}
mod resume;
pub use resume::Failure as ResumeFailure;

pub(super) async fn interrupted(
    cancelled: &mut signal::Receiver<bool>,
    parent: &mut runtime::Handle,
    importer: &std::sync::Weak<ae_sync::chain::Importer>,
) -> Error {
    tokio::select! {
        biased;
        _ = async {
            if !*cancelled.borrow() {
                let _ = cancelled.changed().await;
            }
        } => Error::Stopped,
        error = async {
            loop {
                if let Err(e) = watch::live(parent, importer) {
                    break e;
                }
                if parent.changed().await.is_err() {
                    break watch::Error::Unavailable;
                }
            }
        } => Error::Node(error),
    }
}

fn status_of(session: &mut Session) -> Result<Status, Error> {
    Ok(Status {
        phase: session.phase(),
        round: session
            .state()
            .latest_signed()
            .map_err(|_| Error::Configuration)?
            .0,
        connected: session.reports().connected(),
        peer_connected: session.peer_connected(),
    })
}
struct Rejected {
    reason: &'static str,
    tag: signing::Tag,
    reported: bool,
}
enum Exit {
    Handoff(Reason),
    Stopped(Stopped),
}
pub(super) struct Continuation {
    transfer_settlement: bool,
    status: signal::Sender<Status>,
    clock: timers::Clock,
    client_down: bool,
    rejection: Option<Rejected>,
}
// The standalone API gives undelivered frames back to its caller. The
// composed service owns the client mailbox. Parking that owner would need
// an external resume even after the client has drained the queue.
#[derive(Clone, Copy)]
pub(super) enum InbandDelivery {
    Standalone,
    Managed,
}
impl InbandDelivery {
    fn retry(self, error: &round::Error) -> bool {
        matches!(self, Self::Managed)
            && match error {
                round::Error::Timeout => true,
                round::Error::Client(e) => matches!(e.as_ref(), client::Error::Timeout),
                _ => false,
            }
    }
}

struct Driver {
    inband_delivery: InbandDelivery,
    inbox: Inbox,
    session: Session,
    config: Config,
    status: signal::Sender<Status>,
    monitor: client::Monitor,
    retain_settlement: bool,
    client_down: bool,
    role: Role,
    keep_running: bool,
    timeouts: timers::Policy,
    clock: timers::Clock,
    rejection: Option<Rejected>,
}
// aesc_fsm reports peer loss before clearing the pending operation and
// attempting a new accept. Only a retained responder needs that attempt.
async fn prepare_peer_down(
    reports: &mut client::Session,
    action: ae_channels::lifecycle::Disconnect,
    operation_timeout: Duration,
) -> Result<bool, Error> {
    use ae_channels::lifecycle::Disconnect;
    reports.observe_peer_down(action);
    match action {
        Disconnect::Keep => Ok(false),
        Disconnect::Stop => Err(Error::PeerClosed),
        Disconnect::Reestablish => {
            deliver_notice(reports, "info", "peer_disconnected", operation_timeout).await?;
            Ok(true)
        }
    }
}

// Both events are already logged. A full mailbox must not change the
// native outcome. A timed-out reservation commits neither the report
// nor its history row, so retry just the send under the driver's guards.
async fn deliver_notice(
    reports: &mut client::Session,
    tag: &'static str,
    info: &'static str,
    operation_timeout: Duration,
) -> Result<(), Error> {
    loop {
        match reports
            .report(
                tag,
                client::Payload::Info(info.into()),
                None,
                Instant::now() + operation_timeout.max(Duration::from_millis(1)),
            )
            .await
        {
            Ok(_) => return Ok(()),
            Err(client::Error::Timeout) => tokio::time::sleep(Duration::from_millis(1)).await,
            Err(e) => return Err(Error::Round(Box::new(round::Error::Client(Box::new(e))))),
        }
    }
}

// A restored peer can finish while its first queued messages are being
// drained, before the regular update driver takes ownership.
pub(super) fn terminate_live(
    session: Session,
    timeout: Duration,
    reason: client::ExitReason,
    timeout_notice: bool,
    interrupted: impl Future<Output = Error>,
) -> impl Future<Output = Result<(), Error>> {
    session.retire_with(timeout, move |mut reports, error_report| async move {
        tokio::pin!(interrupted);
        let notice = error_report
            .map(|reason| ("error", reason))
            .or_else(|| timeout_notice.then_some(("info", "timeout")));
        if let Some((tag, info)) = notice {
            // Keep the notice ahead of died and the snapshot, even if
            // the owner releases the peer while awaiting client space.
            let result = tokio::select! {
                biased;
                error = &mut interrupted => Err(error),
                delivery = deliver_notice(&mut reports, tag, info, timeout) => delivery,
            };
            if let Err(error) = result {
                let local = match error {
                    Error::Stopped => "stopped",
                    Error::Node(_) => "runtime_unavailable",
                    _ => "service_failure",
                };
                let _ = reports
                    .terminate(
                        client::ExitReason::Local(local.into()),
                        Instant::now() + timeout,
                    )
                    .await;
                return Err(error);
            }
        }
        let limit = super::run_limit::RunLimit::Service(timeout);
        tokio::select! {
            biased;
            _ = reports.terminate_with_limit(reason, limit) => (),
            _ = interrupted => (),
        }
        Ok(())
    })
}

impl Driver {
    fn deadline(&self) -> Instant {
        Instant::now() + self.config.operation_timeout
    }
    async fn receive_inband_frame(&mut self, frame: &Received) -> Result<(), round::Error> {
        loop {
            match self
                .session
                .incoming_message(frame, self.config.message_forwarding, self.deadline())
                .await
            {
                Err(error) if self.inband_delivery.retry(&error) => {
                    // The session remembers the receive row and notice. Keep
                    // the same frame and its byte credits through this retry.
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                result => return result,
            }
        }
    }
    async fn receive_update_frame(&mut self, frame: &Received) -> Result<(), round::Error> {
        loop {
            match self.session.receive(frame, self.deadline()).await {
                Err(error) if retryable(&error) => match update_retry(self.session.phase()) {
                    // Keep the exact frame, including its byte credits, until
                    // the session owns the operation. The next peer message
                    // must not overtake this reply.
                    UpdateRetry::ReceiveAgain => tokio::time::sleep(Duration::from_millis(1)).await,
                    UpdateRetry::ResumeSession => return Ok(()),
                    UpdateRetry::Handoff => return Err(error),
                },
                result => return result.map(|_| ()),
            }
        }
    }
    fn publish(&mut self) -> Result<(), Error> {
        self.status.send_replace(status_of(&mut self.session)?);
        Ok(())
    }
    fn answer(command: Command, result: Result<Reply, CommandError>) {
        command.answer(result);
    }
    fn postpone(&mut self, state: State, input: Input) -> Result<(), Error> {
        self.inbox
            .events
            .postpone(state.name(), input)
            .map_err(|_| Error::Capacity)
    }
    fn replay(&mut self, state: State) -> Option<Input> {
        self.inbox.events.replay(state.name())
    }
    async fn finish(
        mut self,
        result: Result<Exit, Error>,
        interrupted: impl Future<Output = Error>,
    ) -> Result<Outcome, Error> {
        match result {
            Ok(Exit::Handoff(reason)) => Ok(self.handoff(reason)),
            Ok(Exit::Stopped(stopped)) => {
                let reason = match stopped.reason {
                    round::Stop::Leave | round::Stop::ClosedConfirmed => {
                        client::ExitReason::Atom("normal".into())
                    }
                    round::Stop::ZombieChannel => client::ExitReason::Atom("zombie_channel".into()),
                    round::Stop::UnexpectedTransaction => {
                        client::ExitReason::Error("unexpected_tx_on_chain".into())
                    }
                    round::Stop::ChannelUnavailable => {
                        client::ExitReason::Error("not_found".into())
                    }
                };
                self.terminate_active(reason, false, interrupted).await?;
                Ok(Outcome::Stopped(stopped))
            }
            // An out-of-range start_timer exits OTP outside terminate/3.
            Err(error @ Error::Timer(timers::Error::ClockRange)) => {
                self.session.shutdown().await;
                Err(error)
            }
            Err(error) => {
                let reason = match &error {
                    Error::ClientDisconnected => {
                        client::ExitReason::Atom("client_disconnected".into())
                    }
                    Error::EventTimeout(state) => client::ExitReason::Atom(
                        if state == "mutual_closed" {
                            "timeout"
                        } else {
                            "normal"
                        }
                        .into(),
                    ),
                    Error::PeerClosed => client::ExitReason::Atom("disconnect".into()),
                    Error::ProtocolError => match self
                        .session
                        .failed_reconnect_reason()
                        .or_else(|| self.session.update_close_reason())
                        .or_else(|| self.session.terminal_close_reason())
                    {
                        Some(reason) => client::ExitReason::Error(reason.into()),
                        None => {
                            if matches!(
                                self.session.phase(),
                                Phase::MutualClosing
                                    | Phase::AdjustmentHalf
                                    | Phase::AdjustmentDepth
                                    | Phase::AdjustmentLocked
                            ) {
                                // These callbacks close with a bare protocol_error.
                                // The close event precedes termination even when
                                // client reports are disabled. No peer reply is sent.
                                let _ = self.session.reports().log_protocol_error();
                            }
                            client::ExitReason::Atom("protocol_error".into())
                        }
                    },
                    Error::Round(error) => match error.as_ref() {
                        round::Error::AdjustmentException(reason) => reason.clone(),
                        _ => client::ExitReason::Local("service_failure".into()),
                    },
                    Error::Stopped => client::ExitReason::Local("stopped".into()),
                    Error::NativeException(reason) => {
                        client::ExitReason::Exception((*reason).into())
                    }
                    Error::Node(_) => client::ExitReason::Local("runtime_unavailable".into()),
                    _ => client::ExitReason::Local("service_failure".into()),
                };
                if matches!(reason, client::ExitReason::Local(_)) {
                    // Stop, runtime loss and local failures retain one bounded attempt.
                    let deadline = self.deadline();
                    self.session.terminate(reason, deadline).await;
                } else {
                    let timeout_notice =
                        matches!(&error, Error::EventTimeout(state) if state != "mutual_closed");
                    self.terminate_active(reason, timeout_notice, interrupted)
                        .await?;
                }
                Err(error)
            }
        }
    }
    async fn terminate_active(
        self,
        reason: client::ExitReason,
        timeout_notice: bool,
        interrupted: impl Future<Output = Error>,
    ) -> Result<(), Error> {
        drop(self.inbox);
        let timeout = self.config.operation_timeout;
        terminate_live(self.session, timeout, reason, timeout_notice, interrupted).await
    }
    fn handoff(mut self, reason: Reason) -> Outcome {
        self.session.restore_dispatcher(
            self.inbox,
            Continuation {
                status: self.status,
                clock: self.clock,
                transfer_settlement: matches!(reason, Reason::Requested)
                    && self.session.client_may_disconnect()
                    && self.session.waiting_for_settlement_unlock(),
                client_down: self.client_down,
                rejection: self.rejection,
            },
        );
        Outcome::Handoff(Box::new(Handoff {
            session: self.session,
            reason,
        }))
    }
    async fn signature(
        &mut self,
        tag: signing::Tag,
        signed: Signed,
        deadline: Instant,
    ) -> Result<Result<(), round::Error>, Error> {
        match self.session.submit_signature(tag, signed, deadline).await {
            Ok(()) => Ok(Ok(())),
            Err(error) if matches!(&error, round::Error::Authentication(auth) if auth.terminates_fsm()) => {
                Err(Error::Round(Box::new(error)))
            }
            Err(error) => {
                if let Some(reason) = signature_rejection(&error) {
                    self.rejection = Some(Rejected {
                        reason,
                        tag,
                        reported: false,
                    });
                }
                Ok(Err(error))
            }
        }
    }
    fn client_disconnected(&mut self) -> Result<(), Error> {
        let may_disconnect =
            std::mem::take(&mut self.retain_settlement) || self.session.retain_after_client_loss();
        self.session.reports().observe_client_down(may_disconnect);
        if !may_disconnect {
            return Err(Error::ClientDisconnected);
        }
        self.client_down = true;
        Ok(())
    }
    async fn settle_internal(&mut self) -> Result<Option<round::Error>, Error> {
        loop {
            if !self.client_down && !self.session.reports().connected() {
                let id = self.session.reports().client_id();
                let control = self.inbox.control.as_mut().expect("command owner");
                // A retained peer proposal may need a fresh signing request
                // before the event loop polls again. Honor an already queued
                // signer exit without jumping ahead of older client calls.
                if !control.orders_down(id)
                    || (self.session.phase() == Phase::AwaitingSignature
                        && self.session.signing_action().is_none()
                        && control.take_leading_down(id))
                {
                    self.client_disconnected()?;
                }
            }
            if let Some(rejected) = &self.rejection {
                if !rejected.reported {
                    let reason = rejected.reason;
                    let deadline = self.deadline();
                    if let Err(e) = self
                        .session
                        .reports()
                        .report_signature_rejection(reason, deadline)
                        .await
                    {
                        let e = round::Error::Client(Box::new(e));
                        if retryable(&e) {
                            tokio::time::sleep(Duration::from_millis(1)).await;
                            continue;
                        }
                        return Ok(Some(e));
                    }
                    self.rejection.as_mut().unwrap().reported = true;
                }
                let tag = self.rejection.as_ref().unwrap().tag;
                if let Err(e) = self
                    .session
                    .recover_kind(
                        1,
                        flow::signing_error_respond(tag, 1),
                        signing_kind(tag),
                        self.deadline(),
                    )
                    .await
                {
                    if retryable(&e) {
                        tokio::time::sleep(Duration::from_millis(1)).await;
                        continue;
                    }
                    return Ok(Some(e));
                }
                self.rejection = None;
                continue;
            }
            let aborting = self.session.phase() == Phase::Aborting;
            let result = match self.session.phase() {
                Phase::Aborting => self.session.resume_abort(self.deadline()).await,
                Phase::HandlingChain => self.session.resume_chain(self.deadline()).await,
                Phase::Submitting => self.session.resume_solo(self.deadline()).await,
                Phase::LeaveWork => self.session.resume_leave(self.deadline()).await,
                Phase::Reconnecting => self.session.resume_reconnect(self.deadline()).await,
                Phase::MutualWork => self.session.resume_mutual(self.deadline()).await,
                Phase::AdjustmentWork => self.session.resume_adjustment(self.deadline()).await,
                Phase::Committing => self.session.resume_commit(self.deadline()).await,
                Phase::Recovering => self.session.resume_recovery(self.deadline()).await,
                Phase::AwaitingSignature => {
                    let action = if let Some(action) = self.session.signing_action() {
                        action
                    } else {
                        let pending_tag = self.session.request().map(|r| r.tag);
                        match self.session.resume_preparation(self.deadline()).await {
                            Ok(p) => p.action,
                            Err(e) if retryable(&e) => {
                                tokio::time::sleep(Duration::from_millis(1)).await;
                                continue;
                            }
                            Err(round::Error::Client(e))
                                if matches!(
                                    e.as_ref(),
                                    client::Error::Signing(signing::Error::ClientDisconnected)
                                ) =>
                            {
                                use signing::Tag;
                                match pending_tag {
                                    // The peer proposal was already received. If the client
                                    // left while its info report was waiting for space,
                                    // respond exactly as on the first preparation attempt.
                                    Some(
                                        tag @ (Tag::UpdateAck
                                        | Tag::DepositCreated
                                        | Tag::WithdrawCreated),
                                    ) => {
                                        self.session
                                            .stage_recovery(
                                                2,
                                                true,
                                                signing_kind(tag),
                                                self.deadline(),
                                            )
                                            .map_err(|e| Error::Round(Box::new(e)))?;
                                    }
                                    // A shutdown acknowledgement or a local request
                                    // may already have rolled back during preparation.
                                    Some(Tag::ShutdownAck) => (),
                                    _ if self.session.phase() == Phase::Open => (),
                                    _ => return Ok(Some(round::Error::Client(e))),
                                }
                                continue;
                            }
                            Err(e) => return Ok(Some(e)),
                        }
                    };
                    if action == signing::Action::Automatic {
                        let request = self.session.request().unwrap().clone();
                        let outcome = self
                            .signature(
                                request.tag,
                                request.signed().as_ref().clone(),
                                self.deadline(),
                            )
                            .await?;
                        if let Err(e) = outcome
                            && self.rejection.is_none()
                        {
                            if retryable(&e) {
                                tokio::time::sleep(Duration::from_millis(1)).await;
                            } else {
                                return Ok(Some(e));
                            }
                        }
                        continue;
                    }
                    self.session
                        .deliver_signature_request(self.deadline())
                        .await
                        .map(|_| ())
                }
                Phase::Open
                | Phase::AwaitingLeaveAck
                | Phase::AwaitingAck
                | Phase::Closing
                | Phase::Closed
                | Phase::Stopped => return Ok(None),
                Phase::MutualClosing
                | Phase::MutualClosed
                | Phase::AdjustmentHalf
                | Phase::AdjustmentDepth
                | Phase::AdjustmentLocked => return Ok(None),
            };
            match result {
                Ok(()) => {
                    if matches!(
                        self.session.phase(),
                        Phase::Committing
                            | Phase::Recovering
                            | Phase::Submitting
                            | Phase::MutualWork
                            | Phase::AdjustmentWork
                            | Phase::LeaveWork
                            | Phase::Reconnecting
                            | Phase::Aborting
                    ) {
                        continue;
                    }
                    return Ok(None);
                }
                Err(e)
                    if self.session.phase() == Phase::Submitting
                        && signature_rejection(&e).is_some() =>
                {
                    self.rejection = Some(Rejected {
                        reason: signature_rejection(&e).unwrap(),
                        tag: self.session.request().ok_or(Error::Configuration)?.tag,
                        reported: false,
                    });
                }
                Err(e) if retryable(&e) => {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                Err(round::Error::ChannelId) if self.session.update_close_reason().is_some() => {
                    return Err(Error::ProtocolError);
                }
                Err(_) if aborting && self.session.phase() != Phase::Aborting => {
                    // A retained call failed after its caller's deadline. The
                    // native catch keeps the original FSM data and operation.
                    continue;
                }
                Err(e) => return Ok(Some(e)),
            }
        }
    }
    async fn run(&mut self) -> Result<Exit, Error> {
        loop {
            if let Some(error) = self.settle_internal().await? {
                if matches!(
                    error,
                    round::Error::AdjustmentOuter
                        | round::Error::AdjustmentFatal
                        | round::Error::LeaveChannel
                        | round::Error::ReestablishChannel
                ) {
                    return Err(Error::ProtocolError);
                }
                return Ok(Exit::Handoff(Reason::Operational { error, event: None }));
            }
            if let Some(reason) = self.session.stopped() {
                self.publish()?;
                let state = self.session.state();
                let stopped = Stopped {
                    reason,
                    channel: self.session.channel(),
                    round: state.latest_signed().map_err(|_| Error::Configuration)?.0,
                    state_hash: state.hash(),
                };
                return Ok(Exit::Stopped(stopped));
            }
            let session = &self.session;
            self.inbox.events.retain(|input| match input {
                Input::Peer(frame) | Input::Event(funding::Event::Peer(frame)) => {
                    session.current_frame(frame)
                }
                _ => true,
            });
            self.publish()?;
            let state = self.session.flow().ok_or(Error::Configuration)?;
            let update_policy = self.session.update_policy(state);
            if self.clock.state() != Some(state.name()) {
                self.clock
                    .arm(self.timeouts.action(state.name()).map_err(Error::Timer)?)
                    .map_err(Error::Timer)?;
            }
            let input = if let Some(input) = self.replay(state) {
                input
            } else if let Some(state) = self.clock.zero() {
                Input::Timeout(state.into())
            } else {
                let deadline = self.deadline();
                let id = self.session.reports().client_id();
                let control = self.inbox.control.as_mut().expect("command owner");
                let monitor_directly = !self.client_down && !control.orders_down(id);
                tokio::select! {
                    command=control.receive(id)=>command.ok_or(Error::Closed)?,
                    _=self.monitor.closed(),if monitor_directly=>Input::Down,
                    event=self.session.next_event(deadline)=>match event{
                        Ok(funding::Event::Peer(frame))=>Input::Peer(frame),
                        Ok(event)=>Input::Event(event),
                        Err(e) if polling_timeout(&e)=>continue,
                        Err(round::Error::Funding(e)) if matches!(e.as_ref(),funding::Error::Closed)=>{
                            // This cast rearms the native event timer even when the
                            // closing owner keeps the same state.
                            self.clock.on_event();
                            let action = self.session.peer_disconnected(self.keep_running);
                            let timeout = self.config.operation_timeout;
                            if prepare_peer_down(self.session.reports(), action, timeout).await? {
                                self.session.disconnected_recovery().map_err(|e|Error::Round(Box::new(e)))?;
                            }
                            continue;
                        },
                        Err(error)=>return Ok(Exit::Handoff(Reason::Operational{error,event:None})),
                    },
                    state=self.clock.wait()=>Input::Timeout(state.into()),
                }
            };
            // Handoff is out-of-band ownership transfer, not a native FSM
            // event. Preserve its absolute event timer through the pause.
            let resets_clock = !matches!(
                &input,
                Input::Command(Command {
                    kind: Kind::Handoff,
                    ..
                })
            );
            #[cfg(test)]
            let resets_clock = resets_clock
                && !matches!(
                    &input,
                    Input::Command(Command {
                        kind: Kind::Inspection(_),
                        ..
                    })
                );
            if resets_clock {
                self.clock.on_event();
            }
            match input {
                Input::Down => self.client_disconnected()?,
                Input::Timeout(name) => match self
                    .session
                    .timeout_policy(update_policy, self.keep_running)
                {
                    flow::Timeout::ReturnClosing { clear } => self
                        .session
                        .mutual_timeout_closing(clear, self.deadline())
                        .await
                        .map_err(|e| Error::Round(Box::new(e)))?,
                    flow::Timeout::CloseSilent => {
                        // mutual_closed closes with the bare timeout atom.
                        // There is no info/timeout report before termination.
                        self.session
                            .reports()
                            .log_closed_timeout(None)
                            .map_err(|e| {
                                Error::Round(Box::new(round::Error::Client(Box::new(e))))
                            })?;
                        return Err(Error::EventTimeout(name));
                    }
                    flow::Timeout::Recover { respond } => self
                        .session
                        .timeout_recovery(3, respond, PeerKind::Update, self.deadline())
                        .map_err(|e| Error::Round(Box::new(e)))?,
                    flow::Timeout::Keep => tokio::task::yield_now().await,
                    flow::Timeout::Close => {
                        // close({timeout, State}, D) records the event before
                        // the optional info report, including in open.
                        self.session
                            .reports()
                            .log_closed_timeout(Some(&name))
                            .map_err(|e| {
                                Error::Round(Box::new(round::Error::Client(Box::new(e))))
                            })?;
                        // Send the notice during retirement so the first full
                        // mailbox cannot pin the channel indefinitely.
                        return Err(Error::EventTimeout(name));
                    }
                },
                Input::FundingSignature(command) => {
                    use super::funding_service::{CommandError as FundingCommandError, signatures};
                    if command.deadline <= Instant::now() {
                        let _ = command.reply.send(Err(FundingCommandError::Timeout));
                    } else if rejects_unhandled_cast(state) {
                        let _ = command.reply.send(Err(FundingCommandError::Protocol));
                        return Err(Error::ProtocolError);
                    } else if let Some(history_tag) = dropped_signature_tag(state) {
                        self.session
                            .reports()
                            .log_dropped_signature(
                                history_tag,
                                signatures::tag(command.tag),
                                &command.signed,
                            )
                            .map_err(|e| {
                                Error::Round(Box::new(round::Error::Client(Box::new(e))))
                            })?;
                        let _ = command.reply.send(Ok(()));
                    } else {
                        self.postpone(state, Input::FundingSignature(command))?;
                    }
                }
                Input::Command(mut command) => {
                    let deadline = command.limit.deadline();
                    if deadline <= Instant::now() {
                        Self::answer(command, Err(CommandError::Timeout));
                        continue;
                    }
                    let deadline = deadline.min(self.deadline());
                    #[cfg(test)]
                    if let Kind::Inspection(reply) = &mut command.kind {
                        let reply = reply.take().expect("inspection reply");
                        let _ = reply.send(self.inspect_pending(deadline).await);
                        Self::answer(command, Ok(Reply::Done));
                        continue;
                    }
                    if let Kind::Reattach { attachment, token } = &command.kind {
                        let result = self
                            .session
                            .reattach_client(
                                state.name(),
                                attachment.clone(),
                                token.clone(),
                                deadline,
                            )
                            .await
                            .map(|()| Reply::Done)
                            .map_err(|e| CommandError::Client(Box::new(e)));
                        if result.is_ok() {
                            self.inbox
                                .control
                                .as_mut()
                                .expect("command owner")
                                .monitor(self.session.reports());
                            self.monitor = self.session.reports().monitor();
                            self.client_down = false;
                        }
                        Self::answer(command, result);
                        continue;
                    }
                    if let Kind::Query { request, maximum } = &command.kind {
                        use ae_channels::query::{self, Admission};
                        match query::admission(state.name(), request) {
                            Admission::Postpone => self.postpone(state, Input::Command(command))?,
                            Admission::NotReady => {
                                Self::answer(command, Err(CommandError::NotReady))
                            }
                            Admission::UnknownRequest => {
                                Self::answer(command, Err(CommandError::UnknownRequest))
                            }
                            Admission::Ready => {
                                let result =
                                    query::read(&self.session.client_state(), request, *maximum)
                                        .map(Reply::Query)
                                        .map_err(CommandError::Query);
                                Self::answer(command, result);
                            }
                        }
                        continue;
                    }
                    if let Kind::PruneCalls = command.kind {
                        self.session.prune_local_calls();
                        Self::answer(command, Ok(Reply::Done));
                        continue;
                    }
                    if let Kind::LogKeep(keep) = command.kind {
                        let result = self
                            .session
                            .reports()
                            .change_log_keep(keep)
                            .map(|()| Reply::Done)
                            .map_err(|e| {
                                CommandError::Round(Box::new(round::Error::Client(Box::new(e))))
                            });
                        Self::answer(command, result);
                        continue;
                    }
                    if let Kind::History(query) = &command.kind {
                        let result = self
                            .session
                            .reports()
                            .history_snapshot(query)
                            .map(Reply::History)
                            .map_err(|e| {
                                CommandError::Round(Box::new(round::Error::Client(Box::new(e))))
                            });
                        Self::answer(command, result);
                        continue;
                    }
                    if let Kind::Attach(peer) = &mut command.kind {
                        // Re-evaluate the call after every transition. Only a
                        // state that accepts it should attempt transport binding.
                        match peer_attachment(state, self.role, self.session.peer_connected()) {
                            PeerAttachment::Postpone => {
                                self.postpone(state, Input::Command(command))?;
                                continue;
                            }
                            PeerAttachment::Reject => {
                                Self::answer(command, Err(CommandError::UnknownRequest));
                                continue;
                            }
                            PeerAttachment::Accept => (),
                        }
                        let (transport, first) = *peer.take().expect("owned attachment");
                        let result = self
                            .session
                            .attach_responder(transport, first, deadline)
                            .map(|_| Reply::Done)
                            .map_err(|e| CommandError::Round(Box::new(e)));
                        Self::answer(command, result);
                        continue;
                    }
                    if command.is_signing_response()
                        && let Some(tag) = dropped_signature_tag(state)
                    {
                        command
                            .drop_signing_response(self.session.reports(), tag)
                            .map_err(|e| Error::Round(Box::new(e)))?;
                        continue;
                    }
                    match &command.kind {
                        Kind::AssumeDepth(hash) => {
                            use ae_channels::assume_depth::Action;
                            let result = self.session.assume_minimum_depth(*hash, deadline);
                            match result {
                                Ok(Action::Inject(_)) => Self::answer(command, Ok(Reply::Done)),
                                Ok(Action::Postpone) => {
                                    self.postpone(state, Input::Command(command))?
                                }
                                Ok(Action::NotReady) => {
                                    Self::answer(command, Err(CommandError::NotReady))
                                }
                                Ok(Action::UnknownRequest) => {
                                    Self::answer(command, Err(CommandError::UnknownRequest))
                                }
                                Ok(Action::BadAction) => {
                                    Self::answer(
                                        command,
                                        Err(CommandError::NativeException(
                                            "bad_action_from_state_function",
                                        )),
                                    );
                                    return Err(Error::NativeException(
                                        "bad_action_from_state_function",
                                    ));
                                }
                                Err(error) => {
                                    Self::answer(command, Err(CommandError::Round(Box::new(error))))
                                }
                            }
                        }
                        Kind::Attach(_) => {
                            unreachable!("attachment handled before borrowed commands")
                        }
                        Kind::Leave => match ae_channels::leave::command(state) {
                            flow::LocalUpdate::Begin => {
                                let result = self
                                    .session
                                    .begin_leave(deadline)
                                    .map(|_| Reply::Done)
                                    .map_err(|e| CommandError::Round(Box::new(e)));
                                Self::answer(command, result);
                            }
                            flow::LocalUpdate::Postpone => {
                                self.postpone(state, Input::Command(command))?
                            }
                            _ => Self::answer(command, Err(CommandError::UnknownRequest)),
                        },
                        Kind::Adjustment(input) => match update_policy.local_update() {
                            flow::LocalUpdate::Begin => {
                                let result = self
                                    .session
                                    .prepare_adjustment_raw(input.as_ref().clone(), deadline)
                                    .await
                                    .map(Reply::Prepared)
                                    .map_err(|e| match &e {
                                        round::Error::Adjustment(e)
                                            if matches!(
                                                e.as_ref(),
                                                super::adjustment::Error::UnknownRequest
                                            ) =>
                                        {
                                            CommandError::UnknownRequest
                                        }
                                        _ => CommandError::Round(Box::new(e)),
                                    });
                                Self::answer(command, result);
                            }
                            flow::LocalUpdate::Conflict => {
                                Self::answer(command, Ok(Reply::Conflict));
                                self.session
                                    .stage_recovery(
                                        2,
                                        true,
                                        state.signing_tag().map_or(PeerKind::Update, signing_kind),
                                        self.deadline(),
                                    )
                                    .map_err(|e| Error::Round(Box::new(e)))?;
                            }
                            flow::LocalUpdate::Postpone => {
                                self.postpone(state, Input::Command(command))?
                            }
                            flow::LocalUpdate::UnknownRequest => {
                                Self::answer(command, Err(CommandError::UnknownRequest))
                            }
                        },
                        // Retain the caller of a local shutdown through each
                        // transition until the FSM can answer the request.
                        Kind::Mutual { .. } if state.postpones_unhandled_call() => {
                            self.postpone(state, Input::Command(command))?
                        }
                        Kind::Mutual { .. } if !matches!(state, State::Open | State::Closing) => {
                            Self::answer(command, Err(CommandError::UnknownRequest))
                        }
                        Kind::Mutual { options, block } => {
                            let result = self
                                .session
                                .prepare_mutual_close_raw(options.clone(), block.clone(), deadline)
                                .await
                                .map(Reply::Prepared)
                                .map_err(|e| CommandError::Round(Box::new(e)));
                            Self::answer(command, result);
                        }
                        Kind::ForceProgress {
                            update,
                            options,
                            block,
                        } => {
                            match ae_channels::force_progress::command(state) {
                                flow::LocalUpdate::Postpone => {
                                    self.postpone(state, Input::Command(command))?;
                                    continue;
                                }
                                flow::LocalUpdate::UnknownRequest => {
                                    Self::answer(command, Err(CommandError::UnknownRequest));
                                    continue;
                                }
                                flow::LocalUpdate::Begin => (),
                                flow::LocalUpdate::Conflict => unreachable!(),
                            }
                            let result = self
                                .session
                                .prepare_force_progress_raw(
                                    update.clone(),
                                    options.clone(),
                                    block.clone(),
                                    deadline,
                                )
                                .await
                                .map(Reply::Prepared)
                                .map_err(|e| CommandError::Round(Box::new(e)));
                            Self::answer(command, result);
                        }
                        Kind::Unilateral {
                            kind,
                            options,
                            block,
                        } => {
                            use ae_channels::unilateral::Kind::{Settle, Slash};
                            let result = match self
                                .session
                                .prepare_unilateral_raw(
                                    *kind,
                                    options.clone(),
                                    block.clone(),
                                    deadline,
                                )
                                .await
                            {
                                Ok(prepared) => Ok(Reply::Prepared(prepared)),
                                // aesc_fsm acknowledges slash and settle after building
                                // the transaction, before requesting a local signature.
                                // A missing signer leaves the closing state unchanged.
                                Err(round::Error::Client(error))
                                    if matches!(kind, Slash | Settle)
                                        && matches!(
                                            error.as_ref(),
                                            client::Error::Signing(
                                                signing::Error::ClientDisconnected
                                            )
                                        ) =>
                                {
                                    Ok(Reply::Done)
                                }
                                Err(error) => Err(CommandError::Round(Box::new(error))),
                            };
                            Self::answer(command, result);
                        }
                        Kind::Update { .. } | Kind::Contract { .. } => match update_policy
                            .local_update()
                        {
                            flow::LocalUpdate::Begin => {
                                let result = match &command.kind {
                                    Kind::Update { updates, block } => self
                                        .session
                                        .prepare(updates.clone(), block.clone(), deadline)
                                        .await
                                        .map(Reply::Prepared),
                                    Kind::Contract {
                                        request,
                                        metadata,
                                        block,
                                        dry_run,
                                    } => {
                                        self.session
                                            .contract(
                                                request.clone(),
                                                metadata.clone(),
                                                block.clone(),
                                                *dry_run,
                                                deadline,
                                            )
                                            .await
                                    }
                                    _ => unreachable!(),
                                }
                                .map_err(|e| CommandError::Round(Box::new(e)));
                                // Reply acceptance precedes the retained signing send.
                                Self::answer(command, result);
                            }
                            flow::LocalUpdate::Conflict => {
                                Self::answer(command, Ok(Reply::Conflict));
                                self.session
                                    .stage_recovery(
                                        2,
                                        true,
                                        state.signing_tag().map_or(PeerKind::Update, signing_kind),
                                        self.deadline(),
                                    )
                                    .map_err(|e| Error::Round(Box::new(e)))?;
                            }
                            flow::LocalUpdate::Postpone => {
                                self.postpone(state, Input::Command(command))?
                            }
                            flow::LocalUpdate::UnknownRequest => {
                                Self::answer(command, Err(CommandError::UnknownRequest))
                            }
                        },
                        Kind::Signature { tag, signed } => {
                            if rejects_unhandled_cast(state) {
                                Self::answer(command, Ok(Reply::Done));
                                return Err(Error::ProtocolError);
                            }
                            if state.signing_tag() != Some(*tag) {
                                self.postpone(state, Input::Command(command))?;
                            } else {
                                let result = self
                                    .signature(*tag, signed.as_ref().clone(), deadline)
                                    .await?
                                    .map(|_| Reply::Done)
                                    .map_err(|e| CommandError::Round(Box::new(e)));
                                Self::answer(command, result);
                            }
                        }
                        Kind::Abort { tag, code } => {
                            let result = self
                                .session
                                .abort_signature(*tag, code.clone(), deadline)
                                .await
                                .map(|()| Reply::Done)
                                .map_err(|error| match error {
                                    round::Error::AbortNotAllowed => CommandError::NotAllowedNow,
                                    error => CommandError::Round(Box::new(error)),
                                });
                            Self::answer(command, result);
                        }
                        Kind::Rejection { tag, code } => {
                            if rejects_unhandled_cast(state) {
                                Self::answer(command, Ok(Reply::Done));
                                return Err(Error::ProtocolError);
                            }
                            if state.signing_tag() != Some(*tag) {
                                self.postpone(state, Input::Command(command))?;
                            } else {
                                let result = self
                                    .session
                                    .reject_signature(*tag, *code, signing_kind(*tag), deadline)
                                    .map(|_| Reply::Done)
                                    .map_err(|e| CommandError::Round(Box::new(e)));
                                Self::answer(command, result);
                            }
                        }
                        Kind::Message { from, to, info } => {
                            let result = self
                                .session
                                .message(
                                    from.as_deref(),
                                    to,
                                    info,
                                    self.config.message_forwarding,
                                    deadline,
                                )
                                .map(|_| Reply::Done)
                                .map_err(|e| CommandError::Round(Box::new(e)));
                            Self::answer(command, result);
                        }
                        Kind::Handoff => {
                            Self::answer(command, Ok(Reply::Done));
                            return Ok(Exit::Handoff(Reason::Requested));
                        }
                        #[cfg(test)]
                        Kind::Inspection(_) => unreachable!("inspection handled before commands"),
                        Kind::Reattach { .. }
                        | Kind::Query { .. }
                        | Kind::PruneCalls
                        | Kind::LogKeep(_)
                        | Kind::History(_) => {
                            unreachable!("history handled before state-specific commands")
                        }
                    }
                }
                Input::Event(funding::Event::PendingPeer(event)) => {
                    use super::live::PeerEvent;
                    match event {
                        // A restored initiator can sign before the connection
                        // completes. The notice is a cast in the current state.
                        PeerEvent::NoiseConnected if rejects_unhandled_cast(state) => {
                            return Err(Error::ProtocolError);
                        }
                        PeerEvent::NoiseConnected if state == State::Open || state.passive() => {
                            self.session
                                .reports()
                                .log_dropped_noise_connected()
                                .map_err(|e| {
                                    Error::Round(Box::new(round::Error::Client(Box::new(e))))
                                })?;
                        }
                        PeerEvent::Attach(request) => {
                            match peer_attachment(state, self.role, self.session.peer_connected()) {
                                PeerAttachment::Accept => self
                                    .session
                                    .begin_peer_attachment(*request, self.deadline())
                                    .map_err(|e| Error::Round(Box::new(e)))?,
                                PeerAttachment::Reject => {
                                    request.reject(ae_channels::routing::Rejection::InvalidAttach)
                                }
                                PeerAttachment::Postpone => self.postpone(
                                    state,
                                    Input::Event(funding::Event::PendingPeer(PeerEvent::Attach(
                                        request,
                                    ))),
                                )?,
                            }
                        }
                        event => {
                            self.postpone(state, Input::Event(funding::Event::PendingPeer(event)))?
                        }
                    }
                }
                Input::Event(funding::Event::Chain(event)) => {
                    // Before the acknowledgement these casts are errors.
                    // Afterwards OTP replays them on the next state change.
                    if matches!(state, State::MutualClosing | State::MutualClosed)
                        && self.session.unmatched_watch(&event)
                    {
                        if state == State::MutualClosing {
                            return Err(Error::ProtocolError);
                        }
                        self.postpone(state, Input::Event(funding::Event::Chain(event)))?;
                        continue;
                    }
                    let started = match self.session.postpone_chain(&event) {
                        Ok(true) => {
                            self.postpone(state, Input::Event(funding::Event::Chain(event)))?;
                            continue;
                        }
                        Ok(false) => self.session.begin_chain(event.clone(), self.deadline()),
                        Err(error) => Err(error),
                    };
                    match started {
                        Ok(true) => (),
                        Ok(false) => {
                            return Ok(Exit::Handoff(Reason::Event(funding::Event::Chain(event))));
                        }
                        Err(error) => {
                            if matches!(
                                error,
                                round::Error::AdjustmentOuter
                                    | round::Error::AdjustmentFatal
                                    | round::Error::LeaveChannel
                            ) {
                                return Err(Error::ProtocolError);
                            }
                            return Ok(Exit::Handoff(Reason::Operational {
                                error,
                                event: Some(funding::Event::Chain(event)),
                            }));
                        }
                    }
                }
                Input::Event(event) => return Ok(Exit::Handoff(Reason::Event(event))),
                Input::Peer(frame) => {
                    if !self.session.current_frame(&frame) {
                        continue;
                    }
                    let message = frame
                        .message()
                        .map_err(|e| Error::Round(Box::new(round::Error::Codec(e))))?;
                    if matches!(message, codec::Message::Inband { .. }) {
                        if let Err(error) = self.receive_inband_frame(&frame).await {
                            return Ok(Exit::Handoff(Reason::Operational {
                                error,
                                event: Some(funding::Event::Peer(frame)),
                            }));
                        }
                        continue;
                    }
                    if matches!(state, State::Open | State::AwaitingLeaveAck) {
                        let leave = match &message {
                            codec::Message::Leave { channel_id } => Some((false, *channel_id)),
                            // Open has no leave_ack clause. Its discard path retains
                            // the original acknowledgement even for another ID.
                            codec::Message::LeaveAck { channel_id }
                                if state == State::AwaitingLeaveAck =>
                            {
                                Some((true, *channel_id))
                            }
                            _ => None,
                        };
                        if let Some((ack, channel)) = leave {
                            self.session
                                .receive_leave(ack, channel, self.keep_running, self.deadline())
                                .map_err(|e| Error::Round(Box::new(e)))?;
                            continue;
                        }
                    }
                    let kind = proposal_kind(&message);
                    if let Some(kind) = kind {
                        match update_policy.peer_update() {
                            flow::PeerUpdate::ProtocolError => return Err(Error::ProtocolError),
                            flow::PeerUpdate::Postpone => {
                                self.postpone(state, Input::Peer(frame))?;
                                continue;
                            }
                            flow::PeerUpdate::Conflict => {
                                self.session
                                    .stage_recovery(2, true, kind, self.deadline())
                                    .map_err(|e| Error::Round(Box::new(e)))?;
                                continue;
                            }
                            // Passive channels keep the discarded peer message
                            // in history via the common callback below.
                            flow::PeerUpdate::Accept | flow::PeerUpdate::Discard => (),
                        }
                    }
                    let shutdown = matches!(message, codec::Message::Shutdown(_));
                    let mutual_ack = matches!(message, codec::Message::ShutdownAck(_));
                    let mutual_error = matches!(message, codec::Message::ShutdownError(_));
                    if shutdown
                        && matches!(
                            state,
                            State::Open | State::Closing | State::AdjustmentLocked(_)
                        )
                        || mutual_ack && state == State::MutualClosing
                        || mutual_error
                            && matches!(state, State::MutualClosing | State::MutualClosed)
                    {
                        if let Err(error) = self.session.receive(&frame, self.deadline()).await {
                            if retryable(&error) {
                                // Retain the frame unless the session owns its
                                // accepted operation and can resume internally.
                                if !matches!(
                                    self.session.phase(),
                                    Phase::MutualWork | Phase::AwaitingSignature
                                ) {
                                    self.inbox
                                        .events
                                        .push_front(Input::Peer(frame))
                                        .map_err(|_| Error::Capacity)?;
                                    tokio::time::sleep(Duration::from_millis(1)).await;
                                }
                                continue;
                            }
                            if shutdown
                                && matches!(&error, round::Error::Mutual(e) if matches!(e.as_ref(), super::mutual::Error::OuterChannel))
                            {
                                // check_shutdown_msg/2 matches the channel in its
                                // function head, before logging or recovery.
                                return Err(Error::NativeException("function_clause"));
                            }
                            if round::mutual::semantic(&error) {
                                if shutdown && state == State::Closing {
                                    continue;
                                }
                                if !mutual_error {
                                    self.session
                                        .stage_recovery(
                                            1,
                                            true,
                                            PeerKind::Shutdown,
                                            self.deadline(),
                                        )
                                        .map_err(|e| Error::Round(Box::new(e)))?;
                                    continue;
                                }
                            }
                            return Ok(Exit::Handoff(Reason::Operational {
                                error,
                                event: Some(funding::Event::Peer(frame)),
                            }));
                        }
                        continue;
                    }
                    let adjustment = match message {
                        codec::Message::DepositCreated(_)
                        | codec::Message::DepositSigned(_)
                        | codec::Message::DepositLocked(_)
                        | codec::Message::DepositError(_) => {
                            Some(ae_channels::adjustment::Kind::Deposit)
                        }
                        codec::Message::WithdrawCreated(_)
                        | codec::Message::WithdrawSigned(_)
                        | codec::Message::WithdrawLocked(_)
                        | codec::Message::WithdrawError(_) => {
                            Some(ae_channels::adjustment::Kind::Withdraw)
                        }
                        _ => None,
                    };
                    // awaiting_locked postpones all three lock messages until
                    // the depth watch completes or the adjustment rolls back.
                    if matches!(state, State::AdjustmentDepth(_))
                        && matches!(
                            message,
                            codec::Message::FundingLocked { .. }
                                | codec::Message::DepositLocked(_)
                                | codec::Message::WithdrawLocked(_)
                        )
                    {
                        self.postpone(state, Input::Peer(frame))?;
                        continue;
                    }
                    if let Some(adjustment) = adjustment {
                        let signed = matches!(
                            message,
                            codec::Message::DepositSigned(_) | codec::Message::WithdrawSigned(_)
                        );
                        let rejection = matches!(
                            message,
                            codec::Message::DepositError(_) | codec::Message::WithdrawError(_)
                        );
                        let locked = matches!(
                            message,
                            codec::Message::DepositLocked(_) | codec::Message::WithdrawLocked(_)
                        );
                        let eligible = state == State::Open && kind.is_some()
                            || state == State::AdjustmentHalf(adjustment) && (signed || rejection)
                            || matches!(state, State::AdjustmentDepth(_)) && rejection
                            || state == State::AdjustmentLocked(adjustment) && locked;
                        if eligible {
                            if let Err(error) = self.session.receive(&frame, self.deadline()).await
                            {
                                if retryable(&error) {
                                    if !matches!(
                                        self.session.phase(),
                                        Phase::AdjustmentWork
                                            | Phase::AwaitingSignature
                                            | Phase::Recovering
                                    ) {
                                        self.inbox
                                            .events
                                            .push_front(Input::Peer(frame))
                                            .map_err(|_| Error::Capacity)?;
                                        tokio::time::sleep(Duration::from_millis(1)).await;
                                    }
                                    continue;
                                }
                                if matches!(error, round::Error::AdjustmentException(_)) {
                                    return Err(Error::Round(Box::new(error)));
                                }
                                if matches!(error, round::Error::AdjustmentOuter) {
                                    // Both deposit checks match the channel in the
                                    // function head, before decoding or logging.
                                    let outer = match &message {
                                        codec::Message::DepositCreated(m) => Some(m.channel_id),
                                        codec::Message::DepositSigned(m) => Some(m.channel_id),
                                        _ => None,
                                    };
                                    if outer.is_some_and(|id| id != self.session.channel()) {
                                        return Err(Error::NativeException("function_clause"));
                                    }
                                    return Err(Error::ProtocolError);
                                }
                                if matches!(
                                    error,
                                    round::Error::AdjustmentFatal | round::Error::LeaveChannel
                                ) {
                                    return Err(Error::ProtocolError);
                                }
                                if !rejection && !locked && round::adjustment::semantic(&error) {
                                    self.session
                                        .stage_recovery(
                                            2,
                                            true,
                                            adjustment.peer_kind(),
                                            self.deadline(),
                                        )
                                        .map_err(|e| Error::Round(Box::new(e)))?;
                                    continue;
                                }
                                return Ok(Exit::Handoff(Reason::Operational {
                                    error,
                                    event: Some(funding::Event::Peer(frame)),
                                }));
                            }
                            continue;
                        }
                    }
                    let update = state == State::Open && kind == Some(PeerKind::Update);
                    let ack = matches!(message, codec::Message::UpdateAck(_));
                    let rejection = matches!(message, codec::Message::UpdateError(_));
                    if update || state == State::AwaitingAck && (ack || rejection) {
                        if let Err(error) = self.receive_update_frame(&frame).await {
                            // aesc_fsm:awaiting_update_ack closes a mismatched update_error
                            // before logging the frame or falling back to the stable state.
                            if rejection && matches!(error, round::Error::ChannelId) {
                                self.session.stage_update_close();
                                continue;
                            }
                            if !rejection && peer_rejection(&error) {
                                self.session
                                    .stage_recovery(2, true, PeerKind::Update, self.deadline())
                                    .map_err(|e| Error::Round(Box::new(e)))?;
                            } else {
                                return Ok(Exit::Handoff(Reason::Operational {
                                    error,
                                    event: Some(funding::Event::Peer(frame)),
                                }));
                            }
                        }
                        continue;
                    }
                    if matches!(message,codec::Message::UpdateError(ref m)|codec::Message::DepositError(ref m)|codec::Message::WithdrawError(ref m) if m.channel_id==self.session.channel() && m.error_code==2.into())
                    {
                        continue;
                    }
                    if rejects_unhandled_cast(state) {
                        return Err(Error::ProtocolError);
                    }
                    // Only the closing responder handles a reestablishment request.
                    if state == State::Closing
                        && self.role == Role::Responder
                        && matches!(message, codec::Message::ChannelReestablish(_))
                    {
                        self.session
                            .reestablish_current(frame)
                            .map_err(|e| Error::Round(Box::new(e)))?;
                        continue;
                    }
                    // aesc_fsm routes every remaining cast in open, channel_closing
                    // and channel_closed to discard. A late generic error must not
                    // park the owner or replay indefinitely after a handoff.
                    if state == State::Open || state.passive() {
                        if let Err(error) = self.session.reports().log_dropped_peer(&message) {
                            // No history entry was committed. Retain the exact
                            // frame so the owner can retry after releasing space.
                            return Ok(Exit::Handoff(Reason::Operational {
                                error: round::Error::Client(Box::new(error)),
                                event: Some(funding::Event::Peer(frame)),
                            }));
                        }
                    } else {
                        self.postpone(state, Input::Peer(frame))?;
                    }
                }
            }
        }
    }
}
// A timeout alone does not tell us who owns a received frame. An update
// request can be returned to the caller before validation. A reply that
// still has no accepted commit or recovery belongs to this driver.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UpdateRetry {
    ReceiveAgain,
    ResumeSession,
    Handoff,
}

fn update_retry(phase: Phase) -> UpdateRetry {
    match phase {
        Phase::AwaitingAck => UpdateRetry::ReceiveAgain,
        Phase::AwaitingSignature | Phase::Committing | Phase::Recovering => {
            UpdateRetry::ResumeSession
        }
        _ => UpdateRetry::Handoff,
    }
}

fn polling_timeout(error: &round::Error) -> bool {
    matches!(error, round::Error::Timeout)
        || matches!(error,round::Error::Funding(e) if matches!(e.as_ref(),funding::Error::Timeout|funding::Error::Watcher(super::watcher::Error::Timeout)))
}
pub(super) fn retryable(error: &round::Error) -> bool {
    match error {
        round::Error::Timeout => true,
        round::Error::Reestablish(e) => matches!(e.as_ref(), super::reestablish::Error::Timeout),
        round::Error::Adjustment(e) => match e.as_ref() {
            super::adjustment::Error::Timeout
            | super::adjustment::Error::Inputs(super::inputs::Error::Timeout) => true,
            super::adjustment::Error::Execution(e) => matches!(e.as_ref(), updates::Error::Timeout),
            _ => false,
        },
        round::Error::Mutual(e) => matches!(
            e.as_ref(),
            super::mutual::Error::Timeout
                | super::mutual::Error::Inputs(super::inputs::Error::Timeout)
        ),
        // Client update delivery can time out after the mailbox accepted
        // the report. The retained publication retries only the cache write.
        round::Error::Client(e) => matches!(
            e.as_ref(),
            client::Error::Timeout | client::Error::Cache(super::cache::Error::Timeout)
        ),
        round::Error::Cache(super::cache::Error::Timeout) => true,
        round::Error::Funding(e) => matches!(
            e.as_ref(),
            funding::Error::Timeout | funding::Error::Watcher(super::watcher::Error::Timeout)
        ),
        round::Error::Observation(e) => matches!(
            e.as_ref(),
            super::closing::Error::Runtime(watch::Error::Timeout)
        ),
        round::Error::Peer(
            ae_channels::noise::session::Error::Timeout
            | ae_channels::noise::session::Error::Capacity,
        ) => true,
        round::Error::Execution(e) => matches!(e.as_ref(), updates::Error::Timeout),
        round::Error::Authentication(e) => {
            matches!(e.as_ref(), super::authentication::Error::Timeout)
        }
        _ => false,
    }
}
// A routed attachment is an attach_responder call. A retained listener can
// outlive the transition from open to channel_closing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PeerAttachment {
    Accept,
    Reject,
    Postpone,
}
fn peer_attachment(state: State, role: Role, peer_connected: bool) -> PeerAttachment {
    match state {
        State::Open if !peer_connected => PeerAttachment::Accept,
        State::Closing if role == Role::Responder => PeerAttachment::Accept,
        _ if state.postpones_unhandled_call() => PeerAttachment::Postpone,
        _ => PeerAttachment::Reject,
    }
}

// These states use handle_common_event(..., error, ...) in aesc_fsm.
fn rejects_unhandled_cast(state: State) -> bool {
    matches!(
        state,
        State::MutualClosing
            | State::AdjustmentHalf(_)
            | State::AdjustmentDepth(_)
            | State::AdjustmentLocked(_)
    )
}
// open/3 logs signed casts explicitly. The passive states use msg_type/1,
// which classifies the same cast as unknown regardless of its payload.
fn dropped_signature_tag(state: State) -> Option<&'static str> {
    match state {
        State::Open => Some("signed"),
        State::Closing | State::Closed => Some("unknown"),
        _ => None,
    }
}
pub(super) fn proposal_kind(message: &codec::Message<'_>) -> Option<PeerKind> {
    match message {
        codec::Message::Update(_) => Some(PeerKind::Update),
        codec::Message::DepositCreated(_) => Some(PeerKind::Deposit),
        codec::Message::WithdrawCreated(_) => Some(PeerKind::Withdraw),
        _ => None,
    }
}
pub(super) fn signing_kind(tag: signing::Tag) -> PeerKind {
    match tag {
        signing::Tag::Shutdown | signing::Tag::ShutdownAck => PeerKind::Shutdown,
        signing::Tag::Deposit | signing::Tag::DepositCreated => PeerKind::Deposit,
        signing::Tag::Withdraw | signing::Tag::WithdrawCreated => PeerKind::Withdraw,
        _ => PeerKind::Update,
    }
}
fn signature_rejection(error: &round::Error) -> Option<&'static str> {
    match error {
        round::Error::Validation(e) if *e != ae_channels::updates::Error::UndefinedCallback => {
            Some(e.native())
        }
        round::Error::Authentication(e)
            if matches!(
                e.as_ref(),
                super::authentication::Error::Verification(
                    ae_chain::channel::authentication::Error::Rejected(_)
                )
            ) =>
        {
            Some("bad_signature")
        }
        _ => None,
    }
}
pub(super) fn peer_rejection(error: &round::Error) -> bool {
    match error {
        round::Error::ChannelId
        | round::Error::BlockHash
        | round::Error::Validation(_)
        | round::Error::Transaction(_)
        | round::Error::Codec(_) => true,
        round::Error::Authentication(e) => {
            matches!(e.as_ref(),super::authentication::Error::Verification(e) if !e.is_operational())
        }
        round::Error::Execution(e) => match e.as_ref() {
            updates::Error::Pin(e) => !e.is_operational(),
            updates::Error::Validation(_) => true,
            updates::Error::Execution(execution::Error::Execution(e)) => matches!(
                e,
                ae_chain::channel::execution::Error::State(_)
                    | ae_chain::channel::execution::Error::Rejected(_)
                    | ae_chain::channel::execution::Error::NativeException
            ),
            _ => false,
        },
        round::Error::Client(e) => matches!(
            e.as_ref(),
            client::Error::Signing(signing::Error::ClientDisconnected)
        ),
        _ => false,
    }
}

#[cfg(test)]
mod tests;
