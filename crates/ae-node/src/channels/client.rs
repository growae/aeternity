// Owned local client-report delivery. The transport handler owns Receiver;
// queue acceptance corresponds to the native process send, not a network ACK.
use super::{cache, execution, funding};
use ae_channels::{
    client::{self as core, Entry, Policy, Report, window::Window},
    funding::exchange::{AsyncError, Phase},
    signing,
};
use ae_execution::channels::state::State;
use ae_tx::{SignedTransaction, Transaction};
use ae_types::Unsigned;
use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, mpsc},
    time::{Instant, timeout_at},
};

const MAILBOX: usize = 32;
const BYTES: usize = 16 << 20;
const MESSAGE: usize = 1 << 20;
const LOG_HEADER: usize = 64;
mod reattach;
pub use reattach::{Attachment, ClientId, Reattachment};
mod termination;
pub use termination::{ExitReason, IllegalFieldTerm};
#[derive(Debug, Clone)]
pub enum Payload {
    Info(String),
    Died(ExitReason),
    Log(Arc<[Logged]>),
    FsmUp(cache::Token),
    Signed(Arc<[u8]>),
    Message {
        from: Arc<[u8]>,
        to: Arc<[u8]>,
        info: Arc<[u8]>,
    },
    MinimumDepth {
        event: String,
        transaction_type: String,
        transaction: ae_types::Hash256,
    },
    Conflict {
        channel: [u8; 32],
        round: num_bigint::BigInt,
        code: u16,
    },
    Sign(Arc<signing::Request>),
    OnChain {
        transaction: Arc<[u8]>,
        transaction_type: String,
        info: String,
    },
}
impl PartialEq for Payload {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Info(a), Self::Info(b)) => a == b,
            (Self::Died(a), Self::Died(b)) => a == b,
            (Self::Log(a), Self::Log(b)) => a == b,
            (Self::FsmUp(a), Self::FsmUp(b)) => a.matches(b),
            (Self::Signed(a), Self::Signed(b)) => a == b,
            (
                Self::Message {
                    from: af,
                    to: at,
                    info: ai,
                },
                Self::Message {
                    from: bf,
                    to: bt,
                    info: bi,
                },
            ) => af == bf && at == bt && ai == bi,
            (
                Self::Conflict {
                    channel: a,
                    round: ar,
                    code: ac,
                },
                Self::Conflict {
                    channel: b,
                    round: br,
                    code: bc,
                },
            ) => a == b && ar == br && ac == bc,
            (Self::Sign(a), Self::Sign(b)) => a == b,
            (
                Self::MinimumDepth {
                    event: a,
                    transaction_type: at,
                    transaction: ah,
                },
                Self::MinimumDepth {
                    event: b,
                    transaction_type: bt,
                    transaction: bh,
                },
            ) => a == b && at == bt && ah == bh,
            (
                Self::OnChain {
                    transaction: a,
                    transaction_type: at,
                    info: ai,
                },
                Self::OnChain {
                    transaction: b,
                    transaction_type: bt,
                    info: bi,
                },
            ) => a == b && at == bt && ai == bi,
            _ => false,
        }
    }
}
impl Eq for Payload {}
impl Payload {
    fn conflict_bytes(round: &num_bigint::BigInt) -> usize {
        64 + round.bits().div_ceil(8).max(1) as usize
    }
    fn bytes(&self) -> usize {
        match self {
            Self::Info(s) => s.len(),
            Self::Died(reason) => reason.bytes(),
            Self::Log(entries) => entries
                .iter()
                .fold(LOG_HEADER, |n, e| n.saturating_add(e.bytes)),
            Self::FsmUp(_) => 32,
            Self::Signed(raw) => raw.len(),
            Self::Message { from, to, info } => from.len() + to.len() + info.len(),
            Self::Conflict { round, .. } => Self::conflict_bytes(round),
            Self::Sign(request) => request.weight(),
            Self::MinimumDepth {
                event,
                transaction_type,
                ..
            } => event.len() + transaction_type.len() + 32,
            Self::OnChain {
                transaction,
                transaction_type,
                info,
            } => transaction.len() + transaction_type.len() + info.len(),
        }
    }
    fn funding_notice(&self) -> bool {
        matches!(self,Self::Info(s) if s=="funding_created" || s=="funding_signed")
    }
}
#[derive(Debug)]
pub enum Error {
    Timeout,
    Capacity,
    Closed,
    Pending,
    Binding,
    ExistingClient(ClientId),
    NotReady,
    Authentication,
    Policy(core::Error),
    Cache(cache::Error),
    State(Box<ae_execution::channels::state::Error>),
    Funding(Box<AsyncError<funding::CompletionError>>),
    Signing(signing::Error),
    Presence(super::signing::Error),
    Codec(ae_channels::codec::Error),
    Signature(Box<AsyncError<super::authentication::Error>>),
}
impl From<core::Error> for Error {
    fn from(e: core::Error) -> Self {
        Self::Policy(e)
    }
}
impl From<cache::Error> for Error {
    fn from(e: cache::Error) -> Self {
        Self::Cache(e)
    }
}
pub struct Received {
    pub message: Arc<Report<Payload>>,
    _bytes: OwnedSemaphorePermit,
}
// A single frontend can monitor multiple owners. Keep only weak references
// here so an abandoned owner releases its mailbox and its reserved slot.
type LossSlot = mpsc::OwnedPermit<super::inbox::Input>;
pub(super) struct Down(std::sync::Mutex<Option<LossSlot>>);
impl Down {
    fn send(&self) {
        let permit = self.0.lock().expect("client monitor").take();
        if let Some(permit) = permit {
            permit.send(super::inbox::Input::Down);
        }
    }
}
#[derive(Clone)]
struct Monitors(Arc<std::sync::Mutex<Option<Vec<std::sync::Weak<Down>>>>>);
impl Monitors {
    fn new() -> Self {
        Self(Arc::new(std::sync::Mutex::new(Some(vec![]))))
    }
    fn register(&self, slot: LossSlot) -> Arc<Down> {
        let down = Arc::new(Down(std::sync::Mutex::new(Some(slot))));
        let mut listeners = self.0.lock().expect("client monitors");
        if let Some(active) = listeners.as_mut() {
            active.retain(|entry| entry.strong_count() != 0);
            active.push(Arc::downgrade(&down));
        } else {
            // Monitoring a client that has already exited still produces DOWN.
            down.send();
        }
        down
    }
}
pub struct Receiver(mpsc::Receiver<Received>, ClientId, Monitors);
impl Drop for Receiver {
    fn drop(&mut self) {
        let listeners = self.2.0.lock().expect("client monitors").take();
        for listener in listeners
            .into_iter()
            .flatten()
            .filter_map(|entry| entry.upgrade())
        {
            listener.send();
        }
    }
}
#[derive(Clone)]
pub(super) struct Monitor(mpsc::Sender<Received>);
impl Monitor {
    pub(super) async fn closed(&self) {
        self.0.closed().await;
    }
}
// A dropped mailbox is observable even if consumers retain previously
// delivered envelopes and all their byte credits. Watch the actual target,
// which can differ from the current client during a handoff.
async fn reserve_delivery(
    credits: &Arc<Semaphore>,
    target: &mpsc::Sender<Received>,
    weight: usize,
    deadline: Instant,
) -> Result<Option<(mpsc::OwnedPermit<Received>, OwnedSemaphorePermit)>, Error> {
    let bytes = tokio::select! {
        biased;
        _=target.closed()=>return Ok(None),
        result=timeout_at(deadline,credits.clone().acquire_many_owned(weight as u32))=>
            result.map_err(|_|Error::Timeout)?.map_err(|_|Error::Closed)?,
    };
    let slot = timeout_at(deadline, target.clone().reserve_owned())
        .await
        .map_err(|_| Error::Timeout)?;
    Ok(slot.ok().map(|slot| (slot, bytes)))
}
impl Receiver {
    pub(super) fn order_down(&self, permit: LossSlot) -> Arc<Down> {
        self.2.register(permit)
    }

    pub fn id(&self) -> ClientId {
        self.1
    }
    pub async fn recv(&mut self, deadline: Instant) -> Result<Received, Error> {
        timeout_at(deadline, self.0.recv())
            .await
            .map_err(|_| Error::Timeout)?
            .ok_or(Error::Closed)
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Logged {
    pub entry: Entry<Arc<HistoryValue>>,
    bytes: usize,
}
struct Up {
    token: cache::Token,
    cache: Option<cache::Id>,
    attempted: bool,
}
struct Update {
    round: Unsigned,
    previous: Option<Arc<State>>,
    state: Arc<State>,
    payload: Payload,
    attempted: bool,
}
struct Signing {
    request: Arc<signing::Request>,
    source: signing::Source,
    genesis: [u8; 32],
    account: ae_types::AccountPublicKey,
    action: signing::Action,
    sender: Option<mpsc::Sender<Received>>,
    envelope: Arc<Report<Payload>>,
    dispatched: bool,
    interrupted_by_close: bool,
}
enum ReportHistory {
    Ordinary,
    Transition,
    Transient,
    TerminalLog,
}
pub struct Session {
    pub(super) registration: Option<super::registry::Registration>,
    policy: Policy,
    sender: mpsc::Sender<Received>,
    // Unavailable to ordinary reports, even after a successful handoff.
    exit_slots: Box<[mpsc::OwnedPermit<Received>]>,
    connected: bool,
    client_id: ClientId,
    monitors: Monitors,
    bytes: Arc<Semaphore>,
    history_bytes: Arc<Semaphore>,
    log: Window<Logged>,
    channel: Option<[u8; 32]>,
    owner: Option<cache::Id>,
    observer: Option<cache::Observer>,
    token: Option<cache::Token>,
    up: Option<Up>,
    update: Option<Update>,
    last_round: Option<Unsigned>,
    last_change: Option<[u8; 32]>,
    // The restored responder enters open even if settlement is already
    // available. Track the client phase separately from the chain status.
    reported_closing: Option<bool>,
    funding_ids: Option<([u8; 32], [u8; 32])>,
    signing: Option<Signing>,
}
impl Session {
    pub(super) fn bound_to(&self, owner: &cache::Lease) -> bool {
        self.owner == Some(owner.id())
            && self
                .observer
                .as_ref()
                .is_some_and(|observer| observer.matches(owner))
    }
    pub(super) fn force_progress_reported(&mut self, round: Unsigned) -> Result<(), Error> {
        if self.update.is_some() {
            return Err(Error::Pending);
        }
        self.last_round = Some(round);
        Ok(())
    }
    pub(super) async fn report_consumed_force(
        &mut self,
        signed: &SignedTransaction<Transaction>,
        deadline: Instant,
    ) -> Result<(), Error> {
        // Execution succeeded and the ledger already advanced. Only now
        // can this report displace older diagnostics. A rejected execution
        // or a blocked mailbox must leave the watcher's receipt intact.
        let payload = onchain_payload(signed, "consumed_forced_progress")?;
        self.report_transition("on_chain_tx", payload, deadline)
            .await?;
        Ok(())
    }
    pub(super) async fn transient_report(
        &mut self,
        tag: &str,
        info: Payload,
        deadline: Instant,
    ) -> Result<bool, Error> {
        // Funding fallback can throw after the send. Force-progress disputes
        // and recovery also discard the returned FSM data. None of these
        // reports needs space in the retained diagnostic window.
        self.report_inner(tag, info, None, deadline, ReportHistory::Transient)
            .await
    }
    pub(super) fn order_down(&self, permit: LossSlot) -> Arc<Down> {
        self.monitors.register(permit)
    }
    pub(super) fn monitor(&self) -> Monitor {
        Monitor(self.sender.clone())
    }
    pub(super) async fn report_funding_transaction(
        &mut self,
        signed: &SignedTransaction<Transaction>,
        info: &str,
        deadline: Instant,
    ) -> Result<(), Error> {
        let Payload::Signed(transaction) = signed_payload(signed)? else {
            unreachable!()
        };
        self.report_transition(
            "on_chain_tx",
            Payload::OnChain {
                transaction,
                transaction_type: "channel_create_tx".into(),
                info: info.into(),
            },
            deadline,
        )
        .await?;
        Ok(())
    }
    // Funding admission cannot wait for the diagnostic window to clear.
    // The owner has already accepted the local or peer lock event.
    pub(super) async fn report_funding_lock(
        &mut self,
        direction: Direction,
        deadline: Instant,
    ) -> Result<(), Error> {
        let event = match direction {
            Direction::Sent => "own_funding_locked",
            Direction::Received => "funding_locked",
        };
        self.report_transition("info", Payload::Info(event.into()), deadline)
            .await?;
        Ok(())
    }
    pub(super) async fn report_assumed_depth(
        &mut self,
        transaction: ae_types::Hash256,
        tag: &str,
        deadline: Instant,
    ) -> Result<(), Error> {
        self.report_transition_with_notice(
            "info",
            Payload::MinimumDepth {
                event: "minimum_depth_achieved".into(),
                transaction_type: ae_channels::assume_depth::transaction_type(tag).into(),
                transaction,
            },
            Some("already_assumed".into()),
            deadline,
        )
        .await?;
        Ok(())
    }
    pub(super) async fn report_snapshot_depth(
        &mut self,
        transaction: ae_types::Hash256,
        deadline: Instant,
    ) -> Result<(), Error> {
        self.report_transition(
            "info",
            Payload::MinimumDepth {
                event: "min_depth_achieved".into(),
                transaction_type: "channel_snapshot_solo_tx".into(),
                transaction,
            },
            deadline,
        )
        .await?;
        Ok(())
    }
    pub(super) fn restored(
        owner: &cache::Lease,
        policy: Policy,
        options: &cache::Options,
    ) -> Result<(Self, Receiver), Error> {
        // The timeout or rejection notice may still be resumed. Withhold
        // only the two final slots until the restored owner commits to exit.
        let (mut session, receiver) = Self::with_exit_slots(policy, None, 2)?;
        session.restore_last_change(options)?;
        session.bind(owner)?;
        Ok((session, receiver))
    }
    pub(super) fn restart_from_cache(
        &mut self,
        owner: &cache::Lease,
        options: &cache::Options,
    ) -> Result<(), Error> {
        if !self.bound_to(owner) {
            return Err(Error::Binding);
        }
        self.check_owner()?;
        let log = Window::new(self.policy.log_keep)?;
        self.restore_last_change(options)?;
        self.log = log;
        self.up = None;
        self.update = None;
        self.signing = None;
        self.token = None;
        self.last_round = None;
        self.reported_closing = None;
        self.funding_ids = None;
        Ok(())
    }
    pub fn new(
        policy: Policy,
        initial_token: Option<cache::Token>,
    ) -> Result<(Self, Receiver), Error> {
        Self::with_exit_slots(policy, initial_token, 0)
    }

    pub(super) fn new_funding(
        policy: Policy,
        token: cache::Token,
    ) -> Result<(Self, Receiver), Error> {
        // At most one close notice, then died and the original debug log.
        Self::with_exit_slots(policy, Some(token), 3)
    }

    fn with_exit_slots(
        policy: Policy,
        initial_token: Option<cache::Token>,
        slots: usize,
    ) -> Result<(Self, Receiver), Error> {
        let log = Window::new(policy.log_keep)?;
        let (attachment, receiver) = Attachment::with_capacity(MAILBOX + slots)?;
        let client_id = attachment.id();
        let sender = attachment.sender;
        let exit_slots = (0..slots)
            .map(|_| {
                sender
                    .clone()
                    .try_reserve_owned()
                    .map_err(|_| Error::Capacity)
            })
            .collect::<Result<Box<[_]>, _>>()?;
        Ok((
            Self {
                policy,
                sender,
                exit_slots,
                connected: true,
                client_id,
                monitors: attachment.monitors,
                registration: None,
                bytes: Arc::new(Semaphore::new(BYTES)),
                history_bytes: Arc::new(Semaphore::new(BYTES)),
                log,
                channel: None,
                owner: None,
                observer: None,
                token: initial_token,
                up: None,
                update: None,
                last_round: None,
                last_change: None,
                reported_closing: None,
                funding_ids: None,
                signing: None,
            },
            receiver,
        ))
    }
    // Release only for a terminal outcome. The same FIFO and byte
    // semaphore still account for every report, including the snapshot.
    pub(super) fn release_exit_slots(&mut self) {
        self.exit_slots = Box::default();
    }
    pub fn policy(&self) -> &Policy {
        &self.policy
    }
    pub fn connected(&self) -> bool {
        self.connected && !self.sender.is_closed()
    }
    pub fn disconnect(&mut self) {
        self.connected = false;
    }
    pub fn set_channel(&mut self, channel: [u8; 32]) -> Result<(), Error> {
        if self.channel.is_some_and(|old| old != channel) {
            return Err(Error::Binding);
        }
        self.channel = Some(channel);
        Ok(())
    }
    fn bind(&mut self, owner: &cache::Lease) -> Result<(), Error> {
        let id = owner.id();
        if self.owner.is_some_and(|old| old != id)
            || self.observer.as_ref().is_some_and(|o| !o.matches(owner))
        {
            return Err(Error::Binding);
        }
        let observer = owner.observe();
        observer.check()?;
        self.set_channel(id.channel)?;
        self.owner = Some(id);
        self.observer = Some(observer);
        Ok(())
    }
    fn check_owner(&self) -> Result<(), Error> {
        if let Some(observer) = &self.observer {
            observer.check()?;
        }
        Ok(())
    }
    pub fn change_log_keep(&mut self, keep: usize) -> Result<(), Error> {
        Ok(self.log.change_keep(keep)?)
    }
    pub fn history(
        &self,
        n: i64,
        operations: Option<&[String]>,
        tags: Option<&[String]>,
    ) -> Vec<&Logged> {
        core::history_by(&self.log, n, operations, tags, |row| &row.entry)
    }
    pub fn restore_last_change(&mut self, options: &cache::Options) -> Result<(), Error> {
        self.last_change = match options.get("last_channel_change").map(Vec::as_slice) {
            None | Some([0]) => None,
            Some(raw) if raw.len() == 33 && raw[0] == 1 => {
                Some(raw[1..].try_into().expect("checked hash"))
            }
            _ => return Err(Error::Policy(core::Error::Malformed)),
        };
        Ok(())
    }
    pub fn last_change(&mut self, hash: Option<[u8; 32]>) {
        self.last_change = hash;
    }
    pub(super) fn recovery_marker(&self) -> Option<[u8; 32]> {
        self.last_change
    }
    pub(super) fn dynamic(&self) -> cache::Options {
        let mut raw = vec![u8::from(self.last_change.is_some())];
        if let Some(hash) = self.last_change {
            raw.extend_from_slice(&hash);
        }
        cache::Options::from([("last_channel_change".into(), raw)])
    }
    pub async fn report(
        &mut self,
        tag: &str,
        info: Payload,
        notice: Option<String>,
        deadline: Instant,
    ) -> Result<bool, Error> {
        self.report_inner(tag, info, notice, deadline, ReportHistory::Ordinary)
            .await
    }
    // A client notification that must complete a state transition can
    // displace older diagnostics. Keep ordinary report admission unchanged.
    pub(in crate::channels) async fn report_transition(
        &mut self,
        tag: &str,
        info: Payload,
        deadline: Instant,
    ) -> Result<bool, Error> {
        self.report_inner(tag, info, None, deadline, ReportHistory::Transition)
            .await
    }
    // A rejected signing reply keeps funding pending or starts update
    // recovery. Neither callback may fail solely because history is full.
    pub(in crate::channels) async fn report_signature_rejection(
        &mut self,
        reason: &str,
        deadline: Instant,
    ) -> Result<(), Error> {
        self.report_transition("error", Payload::Info(reason.into()), deadline)
            .await
            .map(|_| ())
    }
    pub(super) async fn report_leave(
        &mut self,
        signed: &SignedTransaction<Transaction>,
        notice: bool,
        deadline: Instant,
    ) -> Result<bool, Error> {
        self.report_transition_with_notice(
            "leave",
            signed_payload(signed)?,
            notice.then(|| "keep_running".into()),
            deadline,
        )
        .await
    }
    pub(in crate::channels) async fn report_transition_with_notice(
        &mut self,
        tag: &str,
        info: Payload,
        notice: Option<String>,
        deadline: Instant,
    ) -> Result<bool, Error> {
        self.report_inner(tag, info, notice, deadline, ReportHistory::Transition)
            .await
    }
    async fn report_inner(
        &mut self,
        tag: &str,
        info: Payload,
        notice: Option<String>,
        deadline: Instant,
        history: ReportHistory,
    ) -> Result<bool, Error> {
        self.check_owner()?;
        if deadline <= Instant::now() {
            return Err(Error::Timeout);
        }
        if tag.len() > 64 {
            return Err(Error::Capacity);
        }
        // Muting suppresses both delivery and the report history entry.
        // No payload or notice needs space in either queue in this case.
        if !self.policy.flags.enabled(tag) {
            return Ok(false);
        }
        let maximum = if matches!(info, Payload::Log(_)) {
            BYTES
        } else {
            MESSAGE
        };
        let payload_bytes = if matches!(history, ReportHistory::TerminalLog) {
            // terminate consumes this session. Its final debug report takes
            // ownership of the bounded window, so only the envelope is new
            // mailbox storage. Ordinary reports still pay for every row.
            let Payload::Log(entries) = &info else {
                return Err(Error::Binding);
            };
            if !self.log.is_empty()
                || entries
                    .iter()
                    .try_fold(BYTES, |left, row| left.checked_sub(row.bytes))
                    .is_none()
            {
                return Err(Error::Capacity);
            }
            LOG_HEADER
        } else {
            info.bytes()
        };
        if payload_bytes > maximum || notice.as_ref().is_some_and(|s| s.len() > 1024) {
            return Err(Error::Capacity);
        }
        let weight = payload_bytes + tag.len() + notice.as_ref().map_or(0, String::len) + 256;
        if weight > maximum {
            return Err(Error::Capacity);
        }
        let funding_notice = info.funding_notice();
        let report = Arc::new(Report::decorate(
            tag.into(),
            info,
            notice,
            self.channel,
            funding_notice,
            self.token.as_ref(),
        ));
        let next = if matches!(
            history,
            ReportHistory::Transient | ReportHistory::TerminalLog
        ) {
            None
        } else {
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default();
            let logged = Logged {
                entry: Entry {
                    operation: "rpt".into(),
                    tag: tag.into(),
                    timestamp: (
                        now.as_secs() / 1_000_000,
                        (now.as_secs() % 1_000_000) as u32,
                        now.subsec_micros(),
                    ),
                    value: Arc::new(HistoryValue::Report(report.clone())),
                },
                bytes: weight,
            };
            // Prepare history before any delivery. A failed reservation leaves both
            // history and pending FSM stages unchanged, so a retry cannot duplicate.
            let mut next = self.log.clone();
            next.add_new(logged);
            // A valid in-band cast is already recorded before the common FSM
            // callback delivers its notice. Retain it and the report together
            // even if the receive entry used the remaining history bytes.
            if matches!(history, ReportHistory::Transition)
                || (tag == "message" && matches!(report.info, Payload::Message { .. }))
            {
                Self::reserve_space_in(&mut next, 0)?;
            } else if next.iter().map(|e| e.bytes).sum::<usize>() > BYTES {
                return Err(Error::Capacity);
            }
            Some(next)
        };
        let mut sent = false;
        if self.connected() {
            let reserved = reserve_delivery(&self.bytes, &self.sender, weight, deadline).await?;
            self.check_owner()?;
            // A failed report send does not consume the native client monitor.
            // Keep its identity until the lifecycle handles the disconnect.
            if let Some((slot, bytes)) = reserved {
                slot.send(Received {
                    message: report,
                    _bytes: bytes,
                });
                sent = true;
            }
        }
        if let Some(next) = next {
            self.log = next;
        }
        Ok(sent)
    }
    pub async fn up(
        &mut self,
        token: cache::Token,
        owner: Option<&cache::Lease>,
        deadline: Instant,
    ) -> Result<(), Error> {
        if self.update.is_some() {
            return Err(Error::Pending);
        }
        let id = owner.map(cache::Lease::id);
        if id.is_none() && self.owner.is_some() {
            return Err(Error::Binding);
        }
        if let Some(up) = &self.up
            && (up.cache != id || !up.token.matches(&token))
        {
            return Err(Error::Pending);
        }
        if let Some(owner) = owner {
            self.bind(owner)?;
        }
        if self.up.is_none() {
            self.up = Some(Up {
                token,
                cache: id,
                attempted: false,
            });
        }
        if !self.up.as_ref().expect("owned token stage").attempted {
            self.report(
                "info",
                Payload::FsmUp(self.up.as_ref().unwrap().token.clone()),
                None,
                deadline,
            )
            .await?;
            self.up.as_mut().unwrap().attempted = true;
        }
        let token = self.up.as_ref().unwrap().token.clone();
        if let Some(owner) = owner {
            owner.change_token(token, deadline).await?;
            self.token = None;
        } else {
            self.token = Some(token);
        }
        self.up = None;
        Ok(())
    }
    pub async fn reconnect(
        &mut self,
        owner: &cache::Lease,
        token: cache::Token,
        deadline: Instant,
    ) -> Result<Receiver, Error> {
        if self.owner != Some(owner.id()) {
            return Err(Error::Binding);
        }
        let (attachment, receiver) = Attachment::new()?;
        self.reattach("open", Some(owner), attachment, token, deadline)
            .await?;
        Ok(receiver)
    }

    pub async fn open(&mut self, owner: &cache::Lease, deadline: Instant) -> Result<(), Error> {
        if self.up.is_some() {
            return Err(Error::Pending);
        }
        self.bind(owner)?;
        self.token = None; // initialize_cache clears the initial FSM token.
        if self.reported_closing.is_none() {
            self.report_phase(false, deadline).await?;
        }
        self.report_update(owner, deadline).await
    }
    pub(super) fn entry_report(&self, closing: bool) -> Option<&'static str> {
        ae_channels::lifecycle::entry_report(self.reported_closing.unwrap_or(false), closing)
    }

    // A restored unilateral request can reach open or closing without
    // passing through restart_phase. Preserve the phase marker across
    // retries of the following signed-state report and cache write.
    pub(super) async fn first_restored_phase(
        &mut self,
        closing: bool,
        deadline: Instant,
    ) -> Result<(), Error> {
        if self.reported_closing.is_none() {
            self.report_phase(closing, deadline).await?;
        }
        Ok(())
    }

    pub(super) async fn enter_phase(
        &mut self,
        closing: bool,
        deadline: Instant,
    ) -> Result<(), Error> {
        if self.entry_report(closing).is_some() {
            self.report_phase(closing, deadline).await?;
        }
        // Only a committed lifecycle transition can interrupt a request.
        // A request staged while already closing is live until another
        // transition, even if it also asks for a shutdown acknowledgment.
        if let Some(pending) = &mut self.signing {
            pending.interrupted_by_close = closing && pending.dispatched;
        }
        Ok(())
    }

    async fn report_phase(&mut self, closing: bool, deadline: Instant) -> Result<(), Error> {
        self.report_transition(
            "info",
            Payload::Info(if closing { "closing" } else { "open" }.into()),
            deadline,
        )
        .await?;
        self.reported_closing = Some(closing);
        Ok(())
    }

    pub(super) async fn report_reestablished(&mut self, deadline: Instant) -> Result<(), Error> {
        self.report_transition(
            "info",
            Payload::Info("channel_reestablished".into()),
            deadline,
        )
        .await?;
        Ok(())
    }

    pub(super) async fn reestablished_phase(
        &mut self,
        closing: bool,
        deadline: Instant,
    ) -> Result<(), Error> {
        self.report_phase(closing, deadline).await?;
        self.token = None;
        Ok(())
    }

    pub(super) async fn restart_phase(
        &mut self,
        role: ae_channels::noise::Role,
        closing: bool,
        deadline: Instant,
    ) -> Result<(), Error> {
        use ae_channels::noise::Role;
        self.reestablished_phase(super::reconnect::restart_closing(role, closing), deadline)
            .await?;
        if role == Role::Responder {
            self.force_update_report();
        }
        Ok(())
    }
    pub async fn report_update(
        &mut self,
        owner: &cache::Lease,
        deadline: Instant,
    ) -> Result<(), Error> {
        if self.up.is_some() {
            return Err(Error::Pending);
        }
        // A cache key can be reused. A pending report still belongs to the
        // exact owner that staged its signed state.
        if !self.bound_to(owner) {
            return Err(Error::Binding);
        }
        self.check_owner()?;
        if self
            .update
            .as_ref()
            .is_some_and(|update| update.previous.is_some())
        {
            return Err(Error::Pending);
        }
        if self.update.is_none() {
            let fetched = owner.fetch(deadline).await?;
            let (round, signed) = fetched
                .state
                .latest_signed()
                .map_err(|e| Error::State(Box::new(e)))?;
            if ae_execution::channels::channel_key(signed).map_err(|_| Error::Binding)?
                != owner.id().channel
            {
                return Err(Error::Binding);
            }
            if self.last_round.as_ref() == Some(&round) {
                return Ok(());
            }
            let payload = signed_payload(signed)?;
            self.update = Some(Update {
                round,
                previous: None,
                state: fetched.state,
                payload,
                attempted: false,
            });
        }
        self.publish_update(owner, deadline).await
    }
    pub async fn report_live_update(
        &mut self,
        owner: &cache::Lease,
        previous: Arc<State>,
        state: Arc<State>,
        deadline: Instant,
    ) -> Result<(), Error> {
        self.publish_live_update(owner, previous, state, deadline)
            .await
            .map(|_| ())
    }
    // Entering open reports the live signed state before caching it. Keep
    // that exact pair across retries. A round already reported by the FSM
    // skips both effects, so callers must retain the previous cache base.
    pub(in crate::channels) async fn publish_live_update(
        &mut self,
        owner: &cache::Lease,
        previous: Arc<State>,
        state: Arc<State>,
        deadline: Instant,
    ) -> Result<bool, Error> {
        if self.up.is_some() {
            return Err(Error::Pending);
        }
        if !self.bound_to(owner) {
            return Err(Error::Binding);
        }
        self.check_owner()?;
        if deadline <= Instant::now() {
            return Err(Error::Timeout);
        }
        if let Some(update) = &self.update {
            if !Arc::ptr_eq(&update.state, &state)
                || !update
                    .previous
                    .as_ref()
                    .is_some_and(|base| Arc::ptr_eq(base, &previous))
            {
                return Err(Error::Pending);
            }
        } else {
            let (round, signed) = state
                .latest_signed()
                .map_err(|e| Error::State(Box::new(e)))?;
            let (_, saved) = previous
                .latest_signed()
                .map_err(|e| Error::State(Box::new(e)))?;
            for transaction in [signed, saved] {
                if ae_execution::channels::channel_key(transaction).map_err(|_| Error::Binding)?
                    != owner.id().channel
                {
                    return Err(Error::Binding);
                }
            }
            if self.last_round.as_ref() == Some(&round) {
                return Ok(false);
            }
            let payload = signed_payload(signed)?;
            self.update = Some(Update {
                round,
                previous: Some(previous),
                state,
                payload,
                attempted: false,
            });
        }
        self.publish_update(owner, deadline).await?;
        Ok(true)
    }
    async fn publish_update(
        &mut self,
        owner: &cache::Lease,
        deadline: Instant,
    ) -> Result<(), Error> {
        if !self.update.as_ref().unwrap().attempted {
            self.report_transition(
                "update",
                self.update.as_ref().unwrap().payload.clone(),
                deadline,
            )
            .await?;
            self.update.as_mut().unwrap().attempted = true;
        }
        let result = async {
            let update = self.update.as_ref().unwrap();
            if let Some(previous) = &update.previous {
                owner
                    .replace_state_if_current(
                        previous.clone(),
                        update.state.clone(),
                        self.dynamic(),
                        deadline,
                    )
                    .await?;
            }
            owner
                .update_options_if_current(update.state.clone(), self.dynamic(), deadline)
                .await
        }
        .await;
        match result {
            Ok(()) => (),
            Err(cache::Error::StateChanged) => {
                self.last_round = Some(self.update.take().unwrap().round);
                return Err(Error::Cache(cache::Error::StateChanged));
            }
            Err(e) => return Err(e.into()),
        }
        self.last_round = Some(self.update.take().unwrap().round);
        Ok(())
    }
    pub fn force_update_report(&mut self) {
        self.last_round = None;
    }
    pub async fn complete_funding(
        &mut self,
        funding: &mut funding::Funding,
        temporary: &[u8],
        channel: &[u8],
        mut options: cache::Options,
        limits: execution::Limits,
        deadline: Instant,
    ) -> Result<(), Error> {
        if self.up.is_some() {
            return Err(Error::Pending);
        }
        if let Some((t, c)) = self.funding_ids {
            if temporary != t || channel != c || funding.exchange().phase() != Phase::Open {
                return Err(Error::Binding);
            }
        } else {
            self.policy.write_cache(&mut options)?;
            let token = self.token.clone().ok_or(Error::Binding)?;
            funding
                .complete_locked(temporary, channel, token, options, limits, deadline)
                .await
                .map_err(|e| Error::Funding(Box::new(e)))?;
            self.funding_ids = Some((
                temporary.try_into().expect("validated temporary id"),
                channel.try_into().expect("validated channel id"),
            ));
        }
        self.open(funding.cache().ok_or(Error::Binding)?, deadline)
            .await
    }
}
pub(super) fn onchain_payload(
    signed: &SignedTransaction<Transaction>,
    info: &str,
) -> Result<Payload, Error> {
    let mut view = signed.transaction().view();
    while matches!(
        view.layer().map(|l| l.wrapper()),
        Some(ae_tx::Wrapper::GaMeta(_))
    ) {
        view = view.inner().expect("GA inner");
    }
    let Payload::Signed(transaction) = signed_payload(signed)? else {
        unreachable!()
    };
    Ok(Payload::OnChain {
        transaction,
        transaction_type: view.kind().native_name().into(),
        info: info.into(),
    })
}
pub(super) fn signed_payload(signed: &SignedTransaction<Transaction>) -> Result<Payload, Error> {
    signed
        .signatures()
        .len()
        .checked_mul(66)
        .and_then(|n| n.checked_add(signed.transaction().view().wire_size()))
        .filter(|n| *n <= MESSAGE - 512)
        .ok_or(Error::Capacity)?;
    let raw = signed.encode();
    if raw.len() > MESSAGE - 256 {
        return Err(Error::Capacity);
    }
    Ok(Payload::Signed(raw.into()))
}

mod history;
pub(in crate::channels) use history::Prepared;
pub use history::{
    Direction, Event, FormatError as HistoryFormatError, HistoryValue, PeerMessage,
    Query as HistoryQuery, QueryError as HistoryQueryError, Snapshot as HistorySnapshot,
};
mod peer_close;
pub(in crate::channels) use peer_close::PeerClose;
mod requests;
#[cfg(test)]
mod tests;
