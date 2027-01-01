// Owned open-channel update rounds. The enclosing lifecycle dispatcher retains
// unrelated peer/chain events and supplies API replies before signature delivery.
use super::{
    authentication, cache, client, execution, funding, funding_service::Established, updates, watch,
};
use crate::runtime;
use ae_chain::channel::{authentication::UpdateSigners, pin};
use ae_channels::{
    codec,
    funding::pin::Policy,
    noise::{Role, session},
    signing, updates as checks,
};
use ae_execution::channels::state::{Signed, State};
use ae_tx::{SignedTransaction, channels::Update};
use ae_types::{AccountPublicKey, Hash256, Unsigned};
use std::sync::{Arc, Weak};
use tokio::time::Instant;

mod abort;
pub(super) mod adjustment;
mod chain;
mod history;
mod leave;
pub(super) mod mutual;
mod reconnect;
mod solo;
pub use ae_channels::lifecycle::Stop;

#[derive(Debug)]
pub enum Error {
    PendingInput,
    Phase,
    AbortNotAllowed,
    AbortChannelMissing,
    Binding,
    Capacity,
    Timeout,
    Configuration,
    ChannelId,
    InvalidPubkeys,
    BlockHash,
    ConflictRound,
    AlreadyAccepted,
    Node(watch::Error),
    Cache(cache::Error),
    Client(Box<client::Error>),
    Execution(Box<updates::Error>),
    Authentication(Box<authentication::Error>),
    Validation(checks::Error),
    Transaction(ae_tx::Error),
    Codec(codec::Error),
    Peer(session::Error),
    Funding(Box<funding::Error>),
    Inband(ae_channels::inband::Error),
    Observation(Box<super::closing::Error>),
    UnilateralState(ae_channels::unilateral::flow::CommandError),
    Unilateral(Box<super::unilateral::Error>),
    ForceProgress(Box<super::force_progress::Error>),
    Mutual(Box<super::mutual::Error>),
    ClosingInsufficientBalance,
    Adjustment(Box<super::adjustment::Error>),
    AdjustmentOuter,
    AdjustmentException(client::ExitReason),
    AdjustmentFatal,
    LeaveChannel,
    Reestablish(Box<super::reestablish::Error>),
    ReestablishChannel,
}
#[derive(Clone, Default)]
pub struct Config {
    pub pin: Policy,
    pub authentication: authentication::Limits,
    pub execution: execution::Limits,
    pub mutual_ttl: ae_channels::mutual::Ttl,
    pub onchain_ttl: Option<ae_channels::unilateral::RawTtl>,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    Open,
    AwaitingSignature,
    AwaitingAck,
    Committing,
    Submitting,
    Recovering,
    Aborting,
    HandlingChain,
    Closing,
    Closed,
    Stopped,
    MutualClosing,
    MutualClosed,
    MutualWork,
    AdjustmentHalf,
    AdjustmentDepth,
    AdjustmentLocked,
    AdjustmentWork,
    AwaitingLeaveAck,
    LeaveWork,
    Reconnecting,
}
#[derive(Debug)]
pub struct Prepared {
    pub request: Arc<signing::Request>,
    pub calls: Arc<[Option<ae_state::calls::Call>]>,
    pub action: signing::Action,
}
struct Pending {
    request: Arc<signing::Request>,
    input: updates::Input,
    calls: Arc<[Option<ae_state::calls::Call>]>,
    info_reported: bool,
    action: Option<signing::Action>,
    half: Option<Arc<State>>,
    accepted: Option<Arc<Signed>>,
    next: Option<Arc<State>>,
    ack_sent: bool,
    ack_history: Option<client::PeerMessage>,
    signature_finished: bool,
}
struct Recovery {
    kind: ae_channels::updates::flow::PeerKind,
    code: u16,
    round: num_bigint::BigInt,
    log_tag: Option<&'static str>,
    logged: bool,
    respond: bool,
    sent: bool,
    reported: bool,
    closing: Option<bool>,
}
impl Recovery {
    fn message<'a>(&self, channel: &'a [u8; 32]) -> codec::Message<'a> {
        use checks::flow::PeerKind;
        let rejection = codec::Rejected {
            channel_id: channel,
            round: self.round.clone(),
            error_code: self.code.into(),
        };
        match self.kind {
            PeerKind::Update => codec::Message::UpdateError(rejection),
            PeerKind::Deposit => codec::Message::DepositError(rejection),
            PeerKind::Withdraw => codec::Message::WithdrawError(rejection),
            PeerKind::Shutdown => codec::Message::ShutdownError(rejection),
        }
    }
}
pub struct Session {
    parent: runtime::Handle,
    importer: Weak<ae_sync::chain::Importer>,
    established: Established,
    config: Config,
    genesis: [u8; 32],
    channel: [u8; 32],
    me: AccountPublicKey,
    other: AccountPublicKey,
    reserve: Unsigned,
    // A rejected upd_transfer can leave ongoing_update set without
    // creating a pending operation or changing the signed state.
    rejected_transfer: bool,
    pending: Option<Pending>,
    solo: Option<solo::Pending>,
    mutual: Option<mutual::Pending>,
    adjustment: Option<adjustment::Pending>,
    leave: Option<leave::Pending>,
    reconnect: Option<reconnect::Pending>,
    recovery: Option<Recovery>,
    update_close: Option<client::PeerClose>,
    terminal_close: Option<client::PeerClose>,
    // Only the update service owns a concurrent retirement path. A caller
    // driving a handed-off session must finish the cast in its own callback.
    driver_active: bool,
    abort: Option<abort::Pending>,
    chain_pending: Option<chain::Pending>,
    lifecycle: chain::Lifecycle,
    channel_closing: bool,
    // A unilateral request can replace reconnect before its first
    // lifecycle report. The transport can arrive at any later point.
    prepeer_entry: bool,
    funded_here: bool,
    // The native peer_connected flag controls whether open can accept a
    // replacement. Closing retains that flag even after the last peer read.
    peer_disconnected: bool,
    peer_eof: bool,
    inband: Option<history::Inband>,
}

// A restored state may itself carry the half-signed proposal. Clearing the
// current operation alone would expose it again on a responder reconnect.
fn stable_ledger(mut state: Arc<State>) -> Result<Arc<State>, Error> {
    if state.latest_half_signed().is_ok() {
        Arc::make_mut(&mut state)
            .fallback_to_stable()
            .map_err(|_| Error::Phase)?;
    }
    Ok(state)
}

impl Established {
    pub fn updates(self, parent: &runtime::Handle, config: Config) -> Result<Session, Error> {
        Self::updates_retained(&mut Some(self), parent, config)
    }
    // Validate before consuming the phase owner. A composing service can still
    // report termination and retire its live transport/cache on startup failure.
    pub fn updates_retained(
        owner: &mut Option<Self>,
        parent: &runtime::Handle,
        mut config: Config,
    ) -> Result<Session, Error> {
        let established = owner.as_ref().ok_or(Error::Phase)?;
        if !established.channel.belongs_to(parent) {
            return Err(Error::Binding);
        }
        if config
            .onchain_ttl
            .as_ref()
            .is_some_and(|ttl| !ttl.bounded())
        {
            return Err(Error::Capacity);
        }
        execution::weight(config.execution).map_err(|_| Error::Configuration)?;
        config
            .authentication
            .weight()
            .map_err(|_| Error::Configuration)?;
        config.pin = config.pin.normalize().map_err(|_| Error::Capacity)?;
        let opening = &established.channel;
        let genesis = *opening.negotiation().chain_hash();
        if genesis != parent.information.channel_watches.identity.genesis.0 {
            return Err(Error::Binding);
        }
        let channel = established.channel.id();
        let terms = opening.negotiation().parameters();
        let (me, other) = match opening.role() {
            Role::Initiator => (terms.initiator, terms.responder),
            Role::Responder => (terms.responder, terms.initiator),
        };
        let reserve = terms.channel_reserve.clone();
        let lease = established.channel.cache();
        if lease.id()
            != (cache::Id {
                channel,
                account: AccountPublicKey(me),
            })
        {
            return Err(Error::Binding);
        }
        lease.observe().check().map_err(Error::Cache)?;
        let parent = parent.clone().without_http();
        let importer = Arc::downgrade(
            &parent
                .importer()
                .ok_or(Error::Node(watch::Error::Unavailable))?,
        );
        watch::live(&parent, &importer).map_err(Error::Node)?;
        let funded_here = established.client_may_disconnect;
        Ok(Session {
            parent,
            importer,
            established: owner.take().expect("validated phase owner"),
            config,
            genesis,
            channel,
            me: AccountPublicKey(me),
            other: AccountPublicKey(other),
            reserve,
            rejected_transfer: false,
            pending: None,
            solo: None,
            mutual: None,
            adjustment: None,
            leave: None,
            reconnect: None,
            recovery: None,
            update_close: None,
            terminal_close: None,
            driver_active: false,
            abort: None,
            chain_pending: None,
            lifecycle: chain::Lifecycle::Open,
            channel_closing: false,
            prepeer_entry: false,
            funded_here,
            peer_disconnected: false,
            peer_eof: false,
            inband: None,
        })
    }
}
impl Session {
    pub(super) fn prepeer_connected(&mut self, connected: bool) {
        self.prepeer_entry = self.established.channel.pending.is_some();
        self.peer_disconnected = !connected;
        self.peer_eof = false;
    }
    pub(in crate::channels) fn begin_peer_attachment(
        &mut self,
        request: ae_channels::routing::Request,
        deadline: Instant,
    ) -> Result<(), Error> {
        let closing = self.phase() == Phase::Closing;
        self.established
            .channel
            .begin_attachment(request, closing, deadline)
    }
    pub(super) fn client_may_disconnect(&self) -> bool {
        self.established.client_may_disconnect
    }
    pub(super) fn retain_after_client_loss(&self) -> bool {
        if self.funded_here {
            return true;
        }
        // A restart does not grant the funding permission. Preserve only
        // a deliberate frontend takeover on a recovered closing chain.
        self.client_may_disconnect()
            && self.established.reports.client_id().is_some_and(|id| {
                self.parent
                    .information
                    .channel_services
                    .clients()
                    .replacing(id)
            })
    }
    pub fn pending_inputs(&self) -> usize {
        self.established.pending_inputs()
    }
    pub(super) fn take_dispatcher(
        &mut self,
    ) -> (
        super::inbox::Inbox,
        Option<super::update_service::Continuation>,
    ) {
        self.driver_active = true;
        (
            std::mem::take(&mut self.established.inbox),
            self.established.continuation.take(),
        )
    }
    pub(super) fn restore_dispatcher(
        &mut self,
        inbox: super::inbox::Inbox,
        continuation: super::update_service::Continuation,
    ) {
        self.driver_active = false;
        self.established.inbox = inbox;
        self.established.continuation = Some(continuation);
    }
    pub(super) fn prepend_event(
        &mut self,
        event: &mut Option<funding::Event>,
    ) -> Result<(), Error> {
        if event.is_some() {
            if !self.established.inbox.events.has_capacity() {
                return Err(Error::Capacity);
            }
            self.established
                .inbox
                .events
                .push_front(super::inbox::Input::event(
                    event.take().expect("retained event"),
                ))
                .expect("checked exclusive queue capacity");
        }
        Ok(())
    }
    pub(super) fn take_prepended_event(&mut self) -> funding::Event {
        match self
            .established
            .inbox
            .events
            .pop()
            .expect("inserted front event")
        {
            super::inbox::Input::Peer(frame) => funding::Event::Peer(frame),
            super::inbox::Input::Event(event) => event,
            _ => unreachable!("inserted event ownership"),
        }
    }

    pub(super) fn restored_phase(&mut self, closing: bool) {
        // aesc_fsm sets client_may_disconnect only during funding. A cold
        // owner may replace its local client during closing recovery, but
        // that permission does not let it reaccept a disconnected peer.
        self.funded_here = false;
        self.channel_closing = closing;
        self.lifecycle = if closing {
            chain::Lifecycle::Closing
        } else {
            chain::Lifecycle::Open
        };
    }
    pub(super) fn check_parent(&self, parent: &runtime::Handle) -> Result<(), Error> {
        watch::live(parent, &self.importer).map_err(Error::Node)?;
        self.check(Instant::now() + std::time::Duration::from_secs(1))
    }
    pub(super) fn configuration(&self) -> Config {
        self.config.clone()
    }
    pub(super) fn stopped(&self) -> Option<Stop> {
        match self.lifecycle {
            chain::Lifecycle::Stopped(reason) => Some(reason),
            _ => None,
        }
    }
    pub(super) fn peer_disconnected(
        &mut self,
        keep_running: bool,
    ) -> ae_channels::lifecycle::Disconnect {
        let result = ae_channels::lifecycle::disconnected(
            self.channel_closing,
            self.role(),
            keep_running,
            self.funded_here,
        );
        // A closing disconnect only logs the cast. Stop polling the closed
        // transport independently so it cannot synthesize another disconnect.
        self.peer_eof = true;
        if result == ae_channels::lifecycle::Disconnect::Reestablish {
            self.peer_disconnected = true;
        }
        result
    }
    pub(super) fn disconnected_recovery(&mut self) -> Result<(), Error> {
        let fallback = stable_ledger(self.state())?;
        self.discard_pending()?;
        self.established.channel.replace_ledger(fallback);
        self.lifecycle = chain::Lifecycle::Open;
        self.established.channel.prepare_reestablish()
    }
    pub(super) fn discard_pending(&mut self) -> Result<(), Error> {
        if matches!(
            self.phase(),
            Phase::Committing
                | Phase::Submitting
                | Phase::MutualWork
                | Phase::AdjustmentWork
                | Phase::LeaveWork
                | Phase::Reconnecting
                | Phase::Aborting
        ) {
            return Err(Error::AlreadyAccepted);
        }
        self.rejected_transfer = false;
        self.pending = None;
        self.solo = None;
        self.mutual = None;
        self.adjustment = None;
        self.leave = None;
        self.recovery = None;
        self.established.reports.abort_signing();
        Ok(())
    }
    pub(super) fn role(&self) -> Role {
        self.established.channel.role()
    }
    pub fn peer_connected(&self) -> bool {
        !self.peer_disconnected
    }
    pub(super) fn current_frame(&self, frame: &session::Received) -> bool {
        self.established
            .channel
            .sender()
            .is_some_and(|sender| frame.generation() == sender.generation())
    }
    pub(super) fn timeout_policy(
        &self,
        state: ae_channels::updates::flow::State,
        keep_running: bool,
    ) -> ae_channels::updates::flow::Timeout {
        use ae_channels::updates::flow::{State, Timeout};
        // Native handle_common_event_ checks ongoing_update before the
        // responder's keep_running option. A leave request preserves it.
        if self.rejected_transfer && matches!(state, State::Open | State::AwaitingLeaveAck) {
            Timeout::Recover { respond: false }
        } else {
            state.timeout_with_closing(self.role(), keep_running, self.channel_closing)
        }
    }
    pub(super) fn timeouts(&self) -> &ae_channels::timers::Policy {
        self.established.channel.timeouts()
    }
    pub(super) fn flow(&self) -> Option<ae_channels::updates::flow::State> {
        use ae_channels::updates::flow::State;
        if let Some(p) = self.adjustment.as_ref().filter(|p| p.active) {
            return p.flow();
        }
        if let Some(p) = self.mutual.as_ref().filter(|p| p.active) {
            return p.flow();
        }
        match self.phase() {
            Phase::AwaitingLeaveAck => Some(State::AwaitingLeaveAck),
            Phase::Open => Some(State::Open),
            Phase::AwaitingAck => Some(State::AwaitingAck),
            Phase::Closing => Some(State::Closing),
            Phase::Closed => Some(State::Closed),
            Phase::AwaitingSignature => {
                if let Some(p) = self.solo.as_ref().filter(|p| p.active) {
                    return Some(State::SigningSolo(p.tag));
                }
                // aesc_fsm sets ongoing_update before handle_upd_transfer
                // and preserves it through the deferred signing request.
                // Local transfers and contracts both use retain_preparation.
                match self.pending.as_ref()?.request.tag {
                    signing::Tag::Update => Some(State::SIGNING_UPDATE),
                    signing::Tag::UpdateAck => Some(State::SigningAck),
                    _ => None,
                }
            }
            _ => None,
        }
    }
    pub(super) fn signing_action(&self) -> Option<signing::Action> {
        if let Some(p) = self.adjustment.as_ref().filter(|p| p.active) {
            return p.action;
        }
        if let Some(p) = self.mutual.as_ref().filter(|p| p.active) {
            return p.action;
        }
        if let Some(p) = self.solo.as_ref().filter(|p| p.active) {
            return Some(p.action);
        }
        self.pending.as_ref()?.action
    }
    pub(super) fn channel(&self) -> [u8; 32] {
        self.channel
    }
    pub fn phase(&self) -> Phase {
        // A conflicting chain change can stop a session while its adjustment
        // still owns a depth watch. Publish that stop before any pending work.
        let lifecycle = match self.lifecycle {
            chain::Lifecycle::Stopped(_) => return Phase::Stopped,
            chain::Lifecycle::Open => None,
            chain::Lifecycle::Closing => Some(Phase::Closing),
            chain::Lifecycle::Closed(_) => Some(Phase::Closed),
        };
        if self.abort.is_some() {
            return Phase::Aborting;
        }
        if self.reconnect.is_some()
            || self
                .established
                .channel
                .pending
                .as_ref()
                .is_some_and(|p| p.attaching.is_some())
        {
            return Phase::Reconnecting;
        }
        if self.chain_pending.is_some() {
            return Phase::HandlingChain;
        }
        if self.recovery.is_some() || self.update_close.is_some() {
            return Phase::Recovering;
        }
        if let Some(p) = &self.leave {
            return p.phase();
        }
        if let Some(p) = self.adjustment.as_ref().filter(|p| p.active) {
            return p.phase();
        }
        if let Some(p) = self.mutual.as_ref().filter(|p| p.active) {
            return p.phase();
        }
        if let Some(p) = self.solo.as_ref().filter(|p| p.active) {
            return if p.signed.is_some() {
                Phase::Submitting
            } else {
                Phase::AwaitingSignature
            };
        }
        if let Some(phase) = lifecycle {
            return phase;
        }
        match &self.pending {
            None => Phase::Open,
            Some(p) if p.accepted.is_some() => Phase::Committing,
            Some(p) if p.half.is_some() => Phase::AwaitingAck,
            Some(_) => Phase::AwaitingSignature,
        }
    }
    pub(super) async fn reattach_client(
        &mut self,
        phase: &str,
        attachment: client::Attachment,
        token: cache::Token,
        deadline: Instant,
    ) -> Result<(), client::Error> {
        self.established
            .reports
            .reattach(
                phase,
                Some(self.established.channel.cache()),
                attachment,
                token,
                deadline,
            )
            .await
    }
    // Replacing #data.op in aesc_fsm leaves #data.state intact. Move
    // the half-signed view into the live ledger when another signature
    // supersedes an update. Do not publish it to the stable cache.
    fn supersede_update(&mut self) {
        if let Some(half) = self.pending.take().and_then(|pending| pending.half) {
            self.established.channel.replace_ledger(half);
        }
    }
    pub fn client_state(&self) -> Arc<State> {
        self.pending
            .as_ref()
            .and_then(|p| p.half.clone())
            .unwrap_or_else(|| self.state())
    }
    pub(super) fn prune_local_calls(&mut self) {
        self.established.channel.prune_local_calls();
        if let Some(p) = &mut self.pending {
            Arc::make_mut(&mut p.input.state).prune_calls();
            for state in [&mut p.half, &mut p.next].into_iter().flatten() {
                Arc::make_mut(state).prune_calls();
            }
        }
        if let Some(p) = &mut self.adjustment {
            p.prune_calls();
        }
    }
    pub fn state(&self) -> Arc<State> {
        self.established.channel.negotiation().ledger_snapshot()
    }
    pub fn cache(&self) -> &cache::Lease {
        self.established.channel.cache()
    }
    pub fn reports(&mut self) -> &mut client::Session {
        &mut self.established.reports
    }
    pub fn request(&self) -> Option<&Arc<signing::Request>> {
        if let Some(p) = self.adjustment.as_ref().filter(|p| p.active) {
            return Some(&p.request);
        }
        if let Some(p) = self.mutual.as_ref().filter(|p| p.active) {
            return Some(&p.request);
        }
        if let Some(p) = self.solo.as_ref().filter(|p| p.active) {
            return Some(&p.request);
        }
        self.pending.as_ref().map(|p| &p.request)
    }
    pub fn half_signed(&self) -> Option<&Signed> {
        self.pending
            .as_ref()?
            .half
            .as_ref()?
            .latest_half_signed()
            .ok()
    }
    pub fn into_established(self) -> Result<Established, Box<Self>> {
        if self.phase() == Phase::Open {
            Ok(self.established)
        } else {
            Err(Box::new(self))
        }
    }
    pub async fn shutdown(self) {
        self.established.shutdown().await;
    }
    pub(super) async fn terminate(mut self, reason: client::ExitReason, deadline: Instant) {
        // The initial reply commits the deferred sign message. A stop can
        // win before the resumed service ever polls its driver. Use the
        // retained recipient and the same bounded retirement deadline.
        if self.prepeer_entry && self.phase() == Phase::AwaitingSignature {
            let _ = self
                .established
                .reports
                .deliver_signature_request(deadline)
                .await;
        }
        self.established.terminate(reason, deadline).await;
    }
    // The client can be slow after a native exit. Do not keep the peer,
    // registration, watcher or cache lease alive beyond the first attempt.
    pub(super) fn retire_with<T, F: Future<Output = T>>(
        mut self,
        timeout: std::time::Duration,
        deliver: impl FnOnce(client::Session, Option<&'static str>) -> F,
    ) -> impl Future<Output = T> {
        let mut close = self
            .take_reconnect_close()
            .or(self.update_close.take())
            .or(self.terminal_close.take());
        let Established {
            mut channel,
            mut reports,
            ..
        } = self.established;
        async move {
            let registration = reports.begin_retirement();
            let error_report = close.as_mut().and_then(client::PeerClose::take_exit_report);
            if error_report.is_some() {
                reports.release_exit_slots();
            }
            let deadline = Instant::now() + timeout;
            let send = async {
                if let Some(mut close) = close {
                    let _ = close.send_live(&mut channel, deadline).await;
                }
            };
            let delivery = deliver(reports, error_report);
            tokio::pin!(delivery);
            // Only the session close waits for the peer write. Keep both
            // paths owned and share the first retirement deadline.
            // Poll client delivery first, without making the peer wait for
            // receipt or for the client's byte budget to become available.
            let (result, _) =
                tokio::join!(biased; tokio::time::timeout_at(deadline, &mut delivery),send);
            drop(registration);
            match result {
                Ok(output) => {
                    channel.shutdown().await;
                    output
                }
                // Keep the same future so already delivered stages stay complete.
                Err(_) => tokio::join!(channel.shutdown(), delivery).1,
            }
        }
    }
    fn check(&self, deadline: Instant) -> Result<(), Error> {
        if deadline <= Instant::now() {
            return Err(Error::Timeout);
        }
        watch::live(&self.parent, &self.importer).map_err(Error::Node)?;
        self.cache().observe().check().map_err(Error::Cache)
    }
    fn check_signing(&self) -> Result<(), Error> {
        let pending = self.pending.as_ref().ok_or(Error::Phase)?;
        if !pending.signature_finished
            && !self
                .established
                .reports
                .signing_request()
                .is_some_and(|r| Arc::ptr_eq(r, &pending.request))
        {
            return Err(Error::Binding);
        }
        Ok(())
    }
    fn onchain_ttl(&self) -> ae_channels::unilateral::RawTtl {
        self.config
            .onchain_ttl
            .clone()
            .unwrap_or_else(|| (&self.config.mutual_ttl).into())
    }
    fn input(&self, updates: Arc<[Update]>, block: updates::Block) -> updates::Input {
        updates::Input {
            state: self.state(),
            updates,
            block,
            channel: self.channel,
            reserve: self.reserve.clone(),
        }
    }
    fn single_update(updates: &[Update]) -> Option<&Update> {
        let [first, meta @ ..] = updates else {
            return None;
        };
        meta.iter()
            .all(|u| matches!(u, Update::Meta { .. }))
            .then_some(first)
    }
    // Preparation does not deliver the signing message. The transport can send
    // its API reply first, then call deliver_signature_request, just as native.
    pub async fn prepare(
        &mut self,
        updates: Arc<[Update]>,
        block: updates::Block,
        deadline: Instant,
    ) -> Result<Prepared, Error> {
        self.check(deadline)?;
        if self.phase() != Phase::Open {
            return Err(Error::Phase);
        }
        // aesc_fsm checks the transfer pair in open, before choosing a
        // pinned block. Either participant can propose either direction.
        let participants = self.participants();
        for update in updates.iter() {
            if let Update::Transfer { from, to, .. } = update
                && (from == to || !participants.contains(from) || !participants.contains(to))
            {
                return Err(Error::InvalidPubkeys);
            }
        }
        let input = self.input(updates, block);
        let result = self
            .parent
            .execute_channel_update(
                self.genesis,
                input.clone(),
                updates::Action::Prepare,
                self.config.execution,
                deadline,
            )
            .await
            .map_err(|e| {
                // aesc_fsm sets ongoing_update after validating the pair.
                // process_update_error keeps this data on insufficient_balance.
                // Pin, resource and runtime errors are outside that callback.
                if matches!(
                    Self::single_update(&input.updates),
                    Some(Update::Transfer { .. })
                ) && let updates::Error::Execution(execution::Error::Execution(
                    ae_chain::channel::execution::Error::Rejected(Some(reason)),
                )) = &e
                    && !reason.tuple
                    && reason.tag == "insufficient_balance"
                {
                    self.rejected_transfer = true;
                }
                Error::Execution(Box::new(e))
            })?;
        let updates::Outcome::Prepared { signed, calls } = result.outcome else {
            return Err(Error::Phase);
        };
        self.retain_preparation(input, signed, calls, result.block, deadline)
            .await
    }
    pub async fn contract(
        &mut self,
        request: Arc<updates::Contract>,
        metadata: Arc<[Update]>,
        block: updates::Block,
        dry_run: bool,
        deadline: Instant,
    ) -> Result<super::update_service::Reply, Error> {
        self.check(deadline)?;
        if self.phase() != Phase::Open {
            return Err(Error::Phase);
        }
        let mut input = self.input(metadata, block);
        let result = self
            .parent
            .execute_channel_update(
                self.genesis,
                input.clone(),
                updates::Action::Contract {
                    request,
                    actor: self.me,
                    dry_run,
                },
                self.config.execution,
                deadline,
            )
            .await
            .map_err(|e| Error::Execution(Box::new(e)))?;
        match result.outcome {
            updates::Outcome::DryRun(call) => Ok(super::update_service::Reply::DryRun(call)),
            updates::Outcome::ContractPrepared {
                signed,
                calls,
                updates,
            } => {
                input.updates = updates.into();
                self.retain_preparation(input, signed, calls, result.block, deadline)
                    .await
                    .map(super::update_service::Reply::Prepared)
            }
            _ => Err(Error::Phase),
        }
    }
    async fn retain_preparation(
        &mut self,
        mut input: updates::Input,
        signed: Box<Signed>,
        calls: Vec<Option<ae_state::calls::Call>>,
        selected: Hash256,
        deadline: Instant,
    ) -> Result<Prepared, Error> {
        let hash = match input.block {
            updates::Block::Hash(hash) => hash,
            updates::Block::Policy(_) => selected,
        };
        input.block = updates::Block::Hash(hash);
        let request = signing::Request::new(signing::Tag::Update, &signed, &input.updates, hash.0)
            .map_err(|_| Error::Capacity)?;
        self.pending = Some(Pending {
            request,
            input,
            calls: calls.into(),
            info_reported: true,
            action: None,
            half: None,
            accepted: None,
            next: None,
            ack_sent: false,
            ack_history: None,
            signature_finished: false,
        });
        self.solo = None;
        self.mutual = None;
        self.adjustment = None;
        self.leave = None;
        self.resume_preparation(deadline).await
    }
    pub async fn resume_preparation(&mut self, deadline: Instant) -> Result<Prepared, Error> {
        self.check(deadline)?;
        if self.phase() != Phase::AwaitingSignature {
            return Err(Error::Phase);
        }
        if self.adjustment.as_ref().is_some_and(|p| p.active) {
            return self.resume_adjustment_preparation(deadline).await;
        }
        if self.mutual.as_ref().is_some_and(|p| p.active) {
            return self.resume_mutual_preparation(deadline).await;
        }
        if let Some(p) = self.solo.as_ref().filter(|p| p.active) {
            return Ok(Prepared {
                request: p.request.clone(),
                calls: Arc::from([]),
                action: p.action,
            });
        }
        let p = self.pending.as_ref().unwrap();
        if !p.info_reported {
            self.established
                .reports
                .report_transition("info", client::Payload::Info("update".into()), deadline)
                .await
                .map_err(|e| Error::Client(Box::new(e)))?;
            self.pending.as_mut().unwrap().info_reported = true;
        }
        let p = self.pending.as_ref().unwrap();
        let request = p.request.clone();
        let source = if request.tag == signing::Tag::Update {
            signing::Source::Unsigned
        } else {
            signing::Source::Signed
        };
        let action = self
            .established
            .reports
            .request_signature(
                &self.parent,
                self.genesis,
                self.me,
                request.clone(),
                source,
                signing::Mode::Defer,
                deadline,
            )
            .await
            .map_err(|e| {
                // A failed local signature request keeps the open state.
                // Transfer sets ongoing_update before requesting the signature.
                // Contract create and call preserve the flag they inherited.
                if source == signing::Source::Unsigned
                    && matches!(
                        &e,
                        client::Error::Signing(signing::Error::ClientDisconnected)
                    )
                {
                    match Self::single_update(request.updates()) {
                        Some(Update::Transfer { .. }) => {
                            self.pending = None;
                            self.rejected_transfer = true;
                        }
                        Some(Update::CreateContract { .. } | Update::CallContract { .. }) => {
                            self.pending = None;
                        }
                        _ => (),
                    }
                }
                Error::Client(Box::new(e))
            })?;
        self.rejected_transfer = false;
        let p = self.pending.as_mut().unwrap();
        p.action = Some(action);
        Ok(Prepared {
            request,
            calls: p.calls.clone(),
            action,
        })
    }
    pub async fn deliver_signature_request(&mut self, deadline: Instant) -> Result<bool, Error> {
        self.check(deadline)?;
        if self.phase() != Phase::AwaitingSignature {
            return Err(Error::Phase);
        }
        self.established
            .reports
            .deliver_signature_request(deadline)
            .await
            .map_err(|e| Error::Client(Box::new(e)))
    }
    pub async fn submit_signature(
        &mut self,
        tag: signing::Tag,
        signed: Signed,
        deadline: Instant,
    ) -> Result<(), Error> {
        self.check(deadline)?;
        if self.adjustment.as_ref().is_some_and(|p| p.active) {
            return self
                .submit_adjustment_signature(tag, signed, deadline)
                .await;
        }
        if self.mutual.as_ref().is_some_and(|p| p.active) {
            return self.submit_mutual_signature(tag, signed, deadline).await;
        }
        if self.solo.as_ref().is_some_and(|p| p.active) {
            return self.submit_solo_signature(tag, signed, deadline).await;
        }
        self.check_signing()?;
        signing::transaction_weight(&signed).map_err(|_| Error::Capacity)?;
        let p = self.pending.as_ref().ok_or(Error::Phase)?;
        if p.request.tag != tag {
            return Err(Error::Binding);
        }
        if let Some(accepted) = &p.accepted {
            if accepted.as_ref() != &signed {
                return Err(Error::AlreadyAccepted);
            }
            return self.resume_commit(deadline).await;
        }
        if self.phase() != Phase::AwaitingSignature || p.action.is_none() {
            return Err(Error::Phase);
        }
        checks::expected(&signed, p.request.signed()).map_err(Error::Validation)?;
        let signed = Arc::new(signed);
        self.parent
            .verify_channel_update(
                self.genesis,
                self.channel,
                signed.clone(),
                if tag == signing::Tag::Update {
                    UpdateSigners::One(self.me)
                } else {
                    UpdateSigners::Both
                },
                self.config.authentication,
                deadline,
            )
            .await
            .map_err(|e| Error::Authentication(Box::new(e)))?;
        self.check(deadline)?;
        if tag == signing::Tag::Update {
            let p = self.pending.as_ref().unwrap();
            let bytes = signed.encode();
            let encoded: Vec<_> = p.input.updates.iter().map(Update::encode).collect();
            let message = codec::Message::Update(codec::Created {
                channel_id: &self.channel,
                block_hash: p.request.block_hash(),
                tx: &bytes,
                updates: encoded.iter().map(Vec::as_slice).collect(),
            });
            let logged = self
                .established
                .reports
                .prepare_signature(tag, &signed)
                .map_err(|e| Error::Client(Box::new(e)))?;
            let logged = self
                .established
                .reports
                .prepare_peer_after(Some(logged), client::Direction::Sent, &message)
                .map_err(|e| Error::Client(Box::new(e)))?;
            self.established.channel.post(&message, deadline)?;
            self.established.reports.commit_history(logged);
            let p = self.pending.as_mut().unwrap();
            let mut half = (*p.input.state).clone();
            half.set_half_signed((*signed).clone());
            p.half = Some(Arc::new(half));
            self.established
                .reports
                .finish_signing(&p.request)
                .map_err(|e| Error::Client(Box::new(e)))?;
            p.signature_finished = true;
            Ok(())
        } else {
            let logged = self
                .established
                .reports
                .prepare_signature(tag, &signed)
                .map_err(|e| Error::Client(Box::new(e)))?;
            self.established.reports.commit_history(logged);
            self.pending.as_mut().unwrap().accepted = Some(signed);
            self.resume_commit(deadline).await
        }
    }
    fn decode(&self, bytes: &[u8]) -> Result<Signed, Error> {
        SignedTransaction::decode_with_state_config(
            bytes,
            self.config.execution.transaction,
            ae_state::transport::Config {
                limits: self.config.execution.state,
                ..Default::default()
            },
        )
        .map_err(Error::Transaction)
    }
    // The caller owns Received across an unsuccessful/cancelled validation.
    // Unrelated peer messages are returned as unhandled, never silently lost.
    pub async fn receive(
        &mut self,
        frame: &session::Received,
        deadline: Instant,
    ) -> Result<bool, Error> {
        self.check(deadline)?;
        if frame.generation()
            != self
                .established
                .channel
                .sender()
                .ok_or(Error::Peer(session::Error::Closed))?
                .generation()
        {
            return Err(Error::Binding);
        }
        match frame.message().map_err(Error::Codec)? {
            codec::Message::DepositCreated(m) => {
                self.receive_adjustment_created(
                    ae_channels::adjustment::Kind::Deposit,
                    &m,
                    deadline,
                )
                .await?;
                Ok(true)
            }
            codec::Message::WithdrawCreated(m) => {
                self.receive_adjustment_created(
                    ae_channels::adjustment::Kind::Withdraw,
                    &m,
                    deadline,
                )
                .await?;
                Ok(true)
            }
            codec::Message::DepositSigned(m) => {
                self.receive_adjustment_signed(
                    ae_channels::adjustment::Kind::Deposit,
                    &m,
                    deadline,
                )
                .await?;
                Ok(true)
            }
            codec::Message::WithdrawSigned(m) => {
                self.receive_adjustment_signed(
                    ae_channels::adjustment::Kind::Withdraw,
                    &m,
                    deadline,
                )
                .await?;
                Ok(true)
            }
            codec::Message::DepositLocked(m) => {
                self.receive_adjustment_locked(
                    ae_channels::adjustment::Kind::Deposit,
                    &m,
                    deadline,
                )
                .await?;
                Ok(true)
            }
            codec::Message::WithdrawLocked(m) => {
                self.receive_adjustment_locked(
                    ae_channels::adjustment::Kind::Withdraw,
                    &m,
                    deadline,
                )
                .await?;
                Ok(true)
            }
            codec::Message::DepositError(m) => {
                self.receive_adjustment_error(ae_channels::adjustment::Kind::Deposit, &m, deadline)
                    .await?;
                Ok(true)
            }
            codec::Message::WithdrawError(m) => {
                self.receive_adjustment_error(
                    ae_channels::adjustment::Kind::Withdraw,
                    &m,
                    deadline,
                )
                .await?;
                Ok(true)
            }
            codec::Message::Shutdown(message) => {
                self.receive_shutdown(&message, deadline).await?;
                Ok(true)
            }
            codec::Message::ShutdownAck(message) => {
                self.receive_shutdown_ack(&message, deadline).await?;
                Ok(true)
            }
            codec::Message::ShutdownError(message) => {
                self.receive_shutdown_error(&message, deadline).await?;
                Ok(true)
            }
            codec::Message::Update(message) => {
                self.receive_update(&message, deadline).await?;
                Ok(true)
            }
            codec::Message::UpdateAck(message) => {
                self.receive_ack(&message, deadline).await?;
                Ok(true)
            }
            codec::Message::UpdateError(message) => {
                self.receive_error(&message, deadline).await?;
                Ok(true)
            }
            _ => Ok(false),
        }
    }
    async fn receive_update(
        &mut self,
        message: &codec::Created<'_>,
        deadline: Instant,
    ) -> Result<(), Error> {
        if message.channel_id != self.channel {
            return Err(Error::ChannelId);
        }
        if self.phase() != Phase::Open {
            return Err(Error::Phase);
        }
        if message.updates.len() > 1024 {
            return Err(Error::Capacity);
        }
        let mut bytes = message.tx.len();
        let mut decoded = Vec::with_capacity(message.updates.len());
        for update in &message.updates {
            bytes = bytes
                .checked_add(update.len())
                .filter(|n| *n <= self.config.execution.transaction.rlp.max_input_bytes)
                .ok_or(Error::Capacity)?;
            decoded.push(
                Update::decode_with_limits(update, self.config.execution.transaction.rlp)
                    .map_err(Error::Transaction)?,
            );
        }
        let signed = Arc::new(self.decode(message.tx)?);
        let hash = Hash256(
            message
                .block_hash
                .try_into()
                .map_err(|_| Error::BlockHash)?,
        );
        let input = self.input(decoded.into(), updates::Block::Hash(hash));
        self.parent
            .execute_channel_update(
                self.genesis,
                input.clone(),
                updates::Action::Check {
                    signed: signed.clone(),
                    bounds: pin::Bounds {
                        not_newer_than: self.config.pin.not_newer_than.clone(),
                        not_older_than: self.config.pin.not_older_than.clone(),
                    },
                },
                self.config.execution,
                deadline,
            )
            .await
            .map_err(|e| Error::Execution(Box::new(e)))?;
        self.parent
            .verify_channel_update(
                self.genesis,
                self.channel,
                signed.clone(),
                UpdateSigners::One(self.other),
                self.config.authentication,
                deadline,
            )
            .await
            .map_err(|e| Error::Authentication(Box::new(e)))?;
        self.check(deadline)?;
        let request =
            signing::Request::new(signing::Tag::UpdateAck, &signed, &input.updates, hash.0)
                .map_err(|_| Error::Capacity)?;
        self.log_peer(
            client::Direction::Received,
            &codec::Message::Update(message.clone()),
        )?;
        self.rejected_transfer = false;
        self.pending = Some(Pending {
            request,
            input,
            calls: Arc::from([]),
            info_reported: false,
            action: None,
            half: None,
            accepted: None,
            next: None,
            ack_sent: false,
            ack_history: None,
            signature_finished: false,
        });
        self.resume_preparation(deadline).await?;
        Ok(())
    }
    async fn receive_ack(
        &mut self,
        message: &codec::Data<'_>,
        deadline: Instant,
    ) -> Result<(), Error> {
        if message.channel_id != self.channel {
            return Err(Error::ChannelId);
        }
        let signed = Arc::new(self.decode(message.data)?);
        let p = self.pending.as_ref().ok_or(Error::Phase)?;
        if p.request.tag != signing::Tag::Update {
            return Err(Error::Phase);
        }
        if let Some(accepted) = &p.accepted {
            if accepted != &signed {
                return Err(Error::AlreadyAccepted);
            }
            return self.resume_commit(deadline).await;
        }
        let half = p
            .half
            .as_ref()
            .ok_or(Error::Phase)?
            .latest_half_signed()
            .map_err(|_| Error::Phase)?;
        checks::acknowledgement(&signed, half).map_err(Error::Validation)?;
        self.parent
            .verify_channel_update(
                self.genesis,
                self.channel,
                signed.clone(),
                UpdateSigners::Both,
                self.config.authentication,
                deadline,
            )
            .await
            .map_err(|e| Error::Authentication(Box::new(e)))?;
        self.check(deadline)?;
        let logged = client::PeerMessage::new(&codec::Message::UpdateAck(message.clone()))
            .map_err(|e| Error::Client(Box::new(e)))?;
        let pending = self.pending.as_mut().unwrap();
        pending.ack_history = Some(logged);
        pending.accepted = Some(signed);
        self.resume_commit(deadline).await
    }
    pub async fn resume_commit(&mut self, deadline: Instant) -> Result<(), Error> {
        self.check(deadline)?;
        self.check_signing()?;
        if self.phase() != Phase::Committing {
            return Err(Error::Phase);
        }
        let p = self.pending.as_mut().unwrap();
        let signed = p.accepted.as_ref().unwrap().clone();
        if p.request.tag == signing::Tag::UpdateAck && !p.ack_sent {
            // Native queues the acknowledgement before applying its local state.
            let bytes = signed.encode();
            let message = codec::Message::UpdateAck(codec::Data {
                channel_id: &self.channel,
                data: &bytes,
            });
            let logged = self
                .established
                .reports
                .prepare_peer(client::Direction::Sent, &message)
                .map_err(|e| Error::Client(Box::new(e)))?;
            self.established.channel.post(&message, deadline)?;
            self.established.reports.commit_history(logged);
            p.ack_sent = true;
        }
        if !p.signature_finished {
            self.established
                .reports
                .finish_signing(&p.request)
                .map_err(|e| Error::Client(Box::new(e)))?;
            p.signature_finished = true;
        }
        if p.next.is_none() {
            let mut input = p.input.clone();
            if let Some(half) = &p.half {
                input.state = half.clone();
            }
            let result = self
                .parent
                .execute_channel_update(
                    self.genesis,
                    input,
                    updates::Action::Apply(signed),
                    self.config.execution,
                    deadline,
                )
                .await
                .map_err(|e| Error::Execution(Box::new(e)))?;
            let updates::Outcome::Applied(state) = result.outcome else {
                return Err(Error::Phase);
            };
            let next = Arc::from(state);
            self.established.channel.replace_ledger(Arc::clone(&next));
            self.pending.as_mut().unwrap().next = Some(next);
        }
        self.check(deadline)?;
        if let Some(peer) = &self.pending.as_ref().unwrap().ack_history {
            let logged = self
                .established
                .reports
                .prepare_peer(
                    client::Direction::Received,
                    &peer.message().map_err(Error::Codec)?,
                )
                .map_err(|e| Error::Client(Box::new(e)))?;
            self.established.reports.commit_history(logged);
            self.pending.as_mut().unwrap().ack_history = None;
        }
        let p = self.pending.as_ref().unwrap();
        let next = p.next.as_ref().unwrap().clone();
        let channel = &mut self.established.channel;
        let previous = channel.cached_base.clone().ok_or(Error::Binding)?;
        let saved = publish_commit(
            &mut self.established.reports,
            channel.cache(),
            previous,
            next,
            deadline,
        )
        .await?;
        channel.cached_base = Some(saved);
        self.pending = None;
        Ok(())
    }
    // The lifecycle dispatcher decides whether a conflicting event must be
    // postponed or recovered (native ongoing_update differs by API operation).
    pub async fn recover(
        &mut self,
        code: u16,
        respond: bool,
        deadline: Instant,
    ) -> Result<(), Error> {
        self.recover_kind(
            code,
            respond,
            ae_channels::updates::flow::PeerKind::Update,
            deadline,
        )
        .await
    }
    pub(super) async fn recover_kind(
        &mut self,
        code: u16,
        respond: bool,
        kind: ae_channels::updates::flow::PeerKind,
        deadline: Instant,
    ) -> Result<(), Error> {
        self.stage_recovery(code, respond, kind, deadline)?;
        self.resume_recovery(deadline).await
    }
    pub(super) fn stage_recovery(
        &mut self,
        code: u16,
        respond: bool,
        kind: ae_channels::updates::flow::PeerKind,
        deadline: Instant,
    ) -> Result<(), Error> {
        self.check(deadline)?;
        // A cancelled direct callback still owns its terminal report and
        // peer write. Recovery must not reopen the channel underneath them.
        if self.terminal_close.is_some()
            || matches!(
                self.phase(),
                Phase::Committing | Phase::Aborting | Phase::Stopped
            )
            || self
                .adjustment
                .as_ref()
                .is_some_and(adjustment::Pending::accepted_work)
            || self.solo.as_ref().is_some_and(solo::Pending::accepted_work)
            || self
                .mutual
                .as_ref()
                .is_some_and(mutual::Pending::accepted_work)
        {
            return Err(Error::AlreadyAccepted);
        }
        if let Some(recovery) = &self.recovery {
            if recovery.code != code || recovery.respond != respond || recovery.kind != kind {
                return Err(Error::Binding);
            }
        } else {
            let fallback = stable_ledger(self.state())?;
            let round = fallback.latest_signed().map_err(|_| Error::Phase)?.0;
            let closing = (self.mutual.as_ref().is_some_and(|p| p.active)
                || self.solo.as_ref().is_some_and(|p| p.active))
            .then_some(false);
            self.rejected_transfer = false;
            self.pending = None;
            self.solo = None;
            self.mutual = None;
            self.adjustment = None;
            self.leave = None;
            self.established.channel.replace_ledger(fallback);
            self.established.reports.abort_signing();
            self.recovery = Some(Recovery {
                kind,
                code,
                round: num_bigint::BigInt::from_bytes_be(num_bigint::Sign::Plus, round.as_bytes()),
                log_tag: Some(history::error_tag(kind)),
                logged: false,
                respond,
                sent: false,
                reported: false,
                closing,
            });
        }
        Ok(())
    }
    pub(super) fn stage_update_close(&mut self) {
        self.update_close = Some(client::PeerClose::new("chain_id_mismatch"));
    }
    pub(super) fn update_close_reason(&self) -> Option<&'static str> {
        self.update_close.as_ref().map(client::PeerClose::reason)
    }
    pub(super) fn terminal_close_reason(&self) -> Option<&'static str> {
        self.terminal_close.as_ref().map(client::PeerClose::reason)
    }
    fn begin_terminal_error(&mut self, reason: &'static str) -> Result<(), Error> {
        let mut close = client::PeerClose::new(reason);
        close
            .begin(&mut self.established.reports)
            .map_err(|e| Error::Client(Box::new(e)))?;
        self.terminal_close = Some(close);
        Ok(())
    }
    async fn publish_terminal_error(&mut self, deadline: Instant) -> Result<(), Error> {
        let close = self.terminal_close.as_mut().ok_or(Error::Phase)?;
        close
            .prepare_exit(&mut self.established.reports, self.driver_active, deadline)
            .await
            .map_err(|e| Error::Client(Box::new(e)))?;
        if !self.driver_active {
            close
                .send_live(&mut self.established.channel, deadline)
                .await
                .map_err(|_| Error::Timeout)?;
        }
        Ok(())
    }
    pub async fn resume_recovery(&mut self, deadline: Instant) -> Result<(), Error> {
        self.check(deadline)?;
        if let Some(close) = &mut self.update_close {
            // awaiting_update_ack casts the peer error before termination.
            // Retain the cast for retire_with so a slow write cannot delay
            // the client's died and debug reports.
            close
                .prepare_exit(&mut self.established.reports, self.driver_active, deadline)
                .await
                .map_err(|e| Error::Client(Box::new(e)))?;
            return Err(Error::ChannelId);
        }
        let r = self.recovery.as_mut().ok_or(Error::Phase)?;
        if r.respond && !r.sent {
            self.established
                .channel
                .post(&r.message(&self.channel), deadline)?;
            r.sent = true;
        }
        if !r.reported {
            self.established
                .reports
                .report_transition(
                    "conflict",
                    client::Payload::Conflict {
                        channel: self.channel,
                        round: r.round.clone(),
                        code: r.code,
                    },
                    deadline,
                )
                .await
                .map_err(|e| Error::Client(Box::new(e)))?;
            self.recovery.as_mut().unwrap().reported = true;
        }
        let r = self.recovery.as_ref().unwrap();
        if !r.logged {
            if let Some(tag) = r.log_tag {
                let message = r.message(&self.channel);
                let logged = self
                    .established
                    .reports
                    .prepare_recovery(tag, &message)
                    .map_err(|e| Error::Client(Box::new(e)))?;
                self.established.reports.commit_history(logged);
            }
            self.recovery.as_mut().unwrap().logged = true;
        }
        if let Some(closing) = self.recovery.as_ref().unwrap().closing {
            self.enter_lifecycle(closing, deadline).await?;
        }
        self.recovery = None;
        Ok(())
    }
    async fn receive_error(
        &mut self,
        message: &codec::Rejected<'_>,
        deadline: Instant,
    ) -> Result<(), Error> {
        if message.channel_id != self.channel {
            return Err(Error::ChannelId);
        }
        if self.phase() != Phase::AwaitingAck {
            return Err(Error::Phase);
        }
        let code = u16::try_from(&message.error_code).map_err(|_| Error::Capacity)?;
        let logged = self
            .established
            .reports
            .prepare_peer(
                client::Direction::Received,
                &codec::Message::UpdateError(message.clone()),
            )
            .map_err(|e| Error::Client(Box::new(e)))?;
        self.stage_recovery(
            code,
            false,
            ae_channels::updates::flow::PeerKind::Update,
            deadline,
        )?;
        let r = self.recovery.as_mut().unwrap();
        r.round = message.round.clone();
        r.log_tag = None;
        self.established.reports.commit_history(logged);
        self.resume_recovery(deadline).await
    }
    // During a failed restart the session may already have forwarded
    // frames before its disconnect. Only drain those frames and earlier
    // postponed casts. Do not poll watchers or register another listener.
    pub(super) async fn forwarded_peer(
        &mut self,
        deadline: Instant,
    ) -> Result<Option<session::Received>, Error> {
        use super::inbox::Input;
        self.check(deadline)?;
        let state = self.flow().ok_or(Error::Phase)?;
        let events = &mut self.established.inbox.events;
        events.enter(state.name());
        // Entering open replays earlier signed casts before disconnect.
        // Only consume those diagnostics and already forwarded peer frames.
        // Never poll the client mailbox or answer a new signing request here.
        let open = state == checks::flow::State::Open;
        while let Some(input) = events.pop_matching(|item| match item {
            Input::Peer(_) => true,
            Input::Command(command) => open && command.is_signing_response(),
            _ => false,
        }) {
            match input {
                Input::Peer(frame) => return Ok(Some(frame)),
                Input::Command(command) if command.limit.deadline() <= Instant::now() => {
                    command.answer(Err(super::update_service::CommandError::Timeout));
                }
                Input::Command(command) => {
                    command.drop_signing_response(&mut self.established.reports, "signed")?;
                }
                _ => unreachable!(),
            }
        }
        let transport = self
            .established
            .channel
            .transport
            .as_mut()
            .ok_or(Error::Binding)?;
        match transport.receive(deadline).await {
            Ok(frame) => Ok(Some(frame)),
            Err(ae_channels::opening::Error::Closed) => Ok(None),
            Err(ae_channels::opening::Error::Timeout) => Err(Error::Timeout),
            Err(_) => Err(Error::Binding),
        }
    }

    pub(super) fn postpone_forwarded(
        &mut self,
        frame: &mut Option<session::Received>,
    ) -> Result<(), Error> {
        let state = self.flow().ok_or(Error::Phase)?;
        let events = &mut self.established.inbox.events;
        if !events.has_capacity() {
            return Err(Error::Capacity);
        }
        let frame = frame.take().ok_or(Error::Binding)?;
        events
            .postpone(state.name(), super::inbox::Input::Peer(frame))
            .map_err(|_| Error::Capacity)
    }

    // No funding timer may consume an open-state event. The enclosing channel
    // dispatcher owns the native per-state timers after this handoff.
    pub async fn next_event(&mut self, deadline: Instant) -> Result<funding::Event, Error> {
        self.check(deadline)?;
        let state = self.flow().map(|state| state.name());
        if let Some(event) = self
            .established
            .inbox
            .event(state)
            .map_err(|_| Error::PendingInput)?
        {
            return Ok(event);
        }
        self.established
            .channel
            .next_event(deadline, !self.peer_disconnected && !self.peer_eof)
            .await
            .map_err(|e| Error::Funding(Box::new(e)))
    }
}

// Both acknowledgment paths enter open with the new live state. Keep the
// saved base until report_update finishes or suppresses a duplicate round.
async fn publish_commit(
    reports: &mut client::Session,
    owner: &cache::Lease,
    previous: Arc<State>,
    next: Arc<State>,
    deadline: Instant,
) -> Result<Arc<State>, Error> {
    let published = reports
        .publish_live_update(owner, previous.clone(), next.clone(), deadline)
        .await
        .map_err(|e| Error::Client(Box::new(e)))?;
    Ok(if published { next } else { previous })
}

#[cfg(test)]
mod tests;
