use super::*;
use crate::channels::{unilateral, watcher};
use ae_chain::channel::authentication::ClientSigners;
use ae_channels::{
    funding::depth,
    opening::Strategy,
    unilateral::{Kind, Options, RawOptions, flow},
};
use ae_execution::channels::authentication::authentication_count;
use ae_storage::pool::{Submission, worker};
use tokio::time::timeout_at;

type ErrorSend =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), session::Error>> + Send>>;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Stage {
    Signing,
    Precheck,
    Observe,
    Authenticate,
    Submit,
    Watch(bool),
    Finish(bool),
    WaitingUnlock,
    UnlockSubmit,
    Missing,
}
pub(super) struct Pending {
    pub request: Arc<signing::Request>,
    pub action: signing::Action,
    pub tag: signing::Tag,
    closing: bool,
    pub active: bool,
    pub signed: Option<Arc<Signed>>,
    stage: Stage,
    pool: Option<worker::Client>,
    push: Option<worker::Ticket<Submission>>,
    pushed: Option<Result<Submission, worker::Error>>,
    price: Option<worker::Ticket<worker::accounts::Retained<Unsigned>>>,
    depth: Option<Unsigned>,
    watch: Option<watcher::RequestTicket>,
    watched: Option<Result<(), watcher::Error>>,
    error_reported: bool,
    error_send: Option<ErrorSend>,
    error_sent: bool,
}
impl Pending {
    pub fn accepted_work(&self) -> bool {
        self.active
            && (self.push.is_some()
                || self.pushed.is_some()
                || self.watch.is_some()
                || self.watched.is_some())
    }
}
fn pool_error(error: worker::Error) -> Error {
    Error::Funding(Box::new(funding::Error::Pool(error)))
}
fn watch_error(error: watcher::Error) -> Error {
    Error::Funding(Box::new(funding::Error::Watcher(error)))
}
fn rejected(error: &authentication::Error) -> bool {
    matches!(
        error,
        authentication::Error::Verification(ae_chain::channel::authentication::Error::Rejected(_))
    )
}
impl Session {
    pub(in crate::channels) fn waiting_for_settlement_unlock(&self) -> bool {
        self.solo.as_ref().is_some_and(|pending| {
            pending.stage == Stage::WaitingUnlock && pending.signed.is_some()
        })
    }
    #[cfg(test)]
    pub(in crate::channels) async fn inspect_pending(
        &mut self,
        deadline: Instant,
    ) -> Result<crate::channels::update_service::inspection::Snapshot, Error> {
        use crate::channels::update_service::inspection::{Snapshot, Solo};
        self.check(deadline)?;
        let progress = self
            .established
            .channel
            .watcher()
            .ok_or(Error::Binding)?
            .progress(deadline)
            .await
            .map_err(watch_error)?;
        if let Some(interruption) = progress.interruption {
            return Err(watch_error(watcher::Error::Interrupted(interruption)));
        }
        let cached = self
            .established
            .channel
            .cache()
            .fetch(deadline)
            .await
            .map_err(Error::Cache)?;
        let cached_state = cached
            .state
            .serialize_for_client(Default::default())
            .map_err(|_| Error::Configuration)?;
        self.check(deadline)?;
        let channel = &self.established.channel;
        Ok(Snapshot {
            phase: self.phase(),
            observed: progress.observed,
            depth: channel.negotiation().depth().cloned(),
            watcher_inputs: channel
                .watcher
                .as_ref()
                .ok_or(Error::Binding)?
                .pending_notifications(),
            retained_chain: channel.pending_chain.is_some(),
            frames: channel.frames.len(),
            early_frames: channel.early_frames.len(),
            established_inputs: self.established.pending_inputs(),
            driver_events: 0,
            driver_commands: 0,
            driver_rejection: false,
            other_operations: [
                self.pending.is_some(),
                self.mutual.is_some(),
                self.adjustment.is_some(),
                self.leave.is_some(),
                self.reconnect.is_some(),
                self.recovery.is_some(),
                self.abort.is_some(),
                self.chain_pending.is_some(),
                self.inband.is_some(),
            ],
            solo: self.solo.as_ref().map(|pending| Solo {
                signed: pending.signed.as_ref().map(|signed| signed.encode()),
                waiting_unlock: pending.stage == Stage::WaitingUnlock,
                active: pending.active,
                push: pending.push.is_some(),
                pushed: pending.pushed.is_some(),
                watched: pending.watched.as_ref().is_some_and(Result::is_ok),
            }),
            cached_state,
            cached_options: cached.options,
        })
    }
    pub async fn prepare_force_progress(
        &mut self,
        update: ae_tx::channels::Update,
        options: crate::channels::force_progress::Options,
        block: updates::Block,
        deadline: Instant,
    ) -> Result<Prepared, Error> {
        self.prepare_force_progress_raw(
            crate::channels::force_progress::Call::Update(Box::new(update)),
            (&options).into(),
            block,
            deadline,
        )
        .await
    }
    pub async fn prepare_force_progress_raw(
        &mut self,
        update: crate::channels::force_progress::Call,
        mut options: crate::channels::force_progress::RawOptions,
        block: updates::Block,
        deadline: Instant,
    ) -> Result<Prepared, Error> {
        self.check(deadline)?;
        if !matches!(self.phase(), Phase::Open | Phase::Closing) {
            return Err(Error::Phase);
        }
        options.default_ttl = self.onchain_ttl();
        let request = self
            .parent
            .prepare_channel_force_progress_raw(
                self.genesis,
                crate::channels::force_progress::Input {
                    channel: self.channel,
                    account: self.me,
                    state: self.state(),
                    reserve: self.reserve.clone(),
                    update,
                    options,
                    block,
                },
                self.config.execution,
                deadline,
            )
            .await
            .map_err(|e| Error::ForceProgress(Box::new(e)))?;
        self.stage_solo(request, deadline)
    }
    pub(super) fn participants(&self) -> [AccountPublicKey; 2] {
        let terms = self.established.channel.negotiation().parameters();
        [
            AccountPublicKey(terms.initiator),
            AccountPublicKey(terms.responder),
        ]
    }
    pub async fn prepare_unilateral(
        &mut self,
        kind: Kind,
        options: Options,
        block: updates::Block,
        deadline: Instant,
    ) -> Result<Prepared, Error> {
        self.prepare_unilateral_raw(kind, (&options).into(), block, deadline)
            .await
    }
    pub async fn prepare_unilateral_raw(
        &mut self,
        kind: Kind,
        mut options: RawOptions,
        block: updates::Block,
        deadline: Instant,
    ) -> Result<Prepared, Error> {
        self.check(deadline)?;
        let phase = self.phase();
        if matches!(
            phase,
            Phase::Submitting
                | Phase::Committing
                | Phase::Recovering
                | Phase::Aborting
                | Phase::HandlingChain
                | Phase::Stopped
                | Phase::MutualWork
                | Phase::AdjustmentWork
                | Phase::LeaveWork
        ) {
            return Err(Error::Phase);
        }
        flow::command(kind, phase == Phase::Closing).map_err(Error::UnilateralState)?;
        let history = (kind == Kind::SnapshotSolo)
            .then(|| self.established.reports.prepare_snapshot_solo())
            .transpose()
            .map_err(|e| Error::Client(Box::new(e)))?;
        options.default_ttl = self.onchain_ttl();
        let request = self
            .parent
            .prepare_channel_unilateral_raw(
                self.genesis,
                unilateral::Input {
                    kind,
                    channel: self.channel,
                    account: self.me,
                    participants: self.participants(),
                    state: self.state(),
                    options,
                    block,
                },
                Default::default(),
                deadline,
            )
            .await;
        // handle_call catches construction exceptions with its original Data.
        // Returned snapshot eligibility errors keep the newly logged Data.
        if (request.is_ok()
            || matches!(
                &request,
                Err(unilateral::Error::Prepare(
                    ae_channels::unilateral::Error::NotOffchain
                        | ae_channels::unilateral::Error::AlreadyOnchain
                ))
            ))
            && let Some(history) = history
        {
            self.established.reports.commit_history(history);
        }
        let request = request.map_err(|e| Error::Unilateral(Box::new(e)))?;
        self.stage_solo(request, deadline)
    }
    fn stage_solo(
        &mut self,
        request: Arc<signing::Request>,
        deadline: Instant,
    ) -> Result<Prepared, Error> {
        self.check(deadline)?;
        // Atomically replace the client signing request only after preparation
        // succeeds. A disconnected/full client preserves the earlier operation.
        let action = self
            .established
            .reports
            .replace_unsigned_signing(request.clone(), self.genesis, self.me)
            .map_err(|e| Error::Client(Box::new(e)))?;
        Ok(self.stage_prepared_solo(request, action))
    }
    pub(in crate::channels) fn stage_prepared_solo(
        &mut self,
        request: Arc<signing::Request>,
        action: signing::Action,
    ) -> Prepared {
        self.supersede_update();
        self.mutual = None;
        self.adjustment = None;
        self.leave = None;
        self.recovery = None;
        self.solo = Some(Pending {
            request: request.clone(),
            action,
            tag: request.tag,
            closing: matches!(request.tag, signing::Tag::Slash | signing::Tag::Settle),
            active: true,
            signed: None,
            stage: Stage::Signing,
            pool: None,
            push: None,
            pushed: None,
            price: None,
            depth: None,
            watch: None,
            watched: None,
            error_reported: false,
            error_send: None,
            error_sent: false,
        });
        Prepared {
            request,
            calls: Arc::from([]),
            action,
        }
    }
    pub(super) async fn submit_solo_signature(
        &mut self,
        tag: signing::Tag,
        signed: Signed,
        deadline: Instant,
    ) -> Result<(), Error> {
        signing::transaction_weight(&signed).map_err(|_| Error::Capacity)?;
        let p = self.solo.as_ref().ok_or(Error::Phase)?;
        if p.tag != tag {
            return Err(Error::Binding);
        }
        if let Some(accepted) = &p.signed {
            if accepted.as_ref() != &signed {
                return Err(Error::AlreadyAccepted);
            }
        } else {
            if p.stage != Stage::Signing {
                return Err(Error::Phase);
            }
            // Native close, snapshot and force progress record the reply
            // before checking the current channel. Settle and slash log later.
            let logged = (!matches!(tag, signing::Tag::Slash | signing::Tag::Settle))
                .then(|| self.established.reports.prepare_signature(tag, &signed))
                .transpose()
                .map_err(|e| Error::Client(Box::new(e)))?;
            self.established
                .reports
                .finish_signing(&p.request)
                .map_err(|e| Error::Client(Box::new(e)))?;
            if let Some(logged) = logged {
                self.established.reports.commit_history(logged);
            }
            let p = self.solo.as_mut().unwrap();
            p.signed = Some(Arc::new(signed));
            p.stage = Stage::Precheck;
        }
        self.resume_solo(deadline).await
    }
    fn solo_pool(&mut self) -> Result<worker::Client, Error> {
        if self.solo.as_ref().unwrap().pool.is_none() {
            let pool = self
                .established
                .channel
                .pool()
                .map_err(|e| Error::Funding(Box::new(e)))?;
            self.solo.as_mut().unwrap().pool = Some(pool);
        }
        Ok(self.solo.as_ref().unwrap().pool.as_ref().unwrap().clone())
    }
    async fn solo_push(
        &mut self,
        signed: Arc<Signed>,
        deadline: Instant,
    ) -> Result<Result<Submission, worker::Error>, Error> {
        if let Some(result) = &self.solo.as_ref().unwrap().pushed {
            return Ok(result.clone());
        }
        if self.solo.as_ref().unwrap().push.is_none() {
            let ticket = self
                .solo_pool()?
                .push(signed, ae_mempool::pool::Event::Created, false)
                .map_err(pool_error)?;
            self.solo.as_mut().unwrap().push = Some(ticket);
        }
        let result = timeout_at(deadline, self.solo.as_mut().unwrap().push.as_mut().unwrap())
            .await
            .map_err(|_| Error::Timeout)?;
        let p = self.solo.as_mut().unwrap();
        p.push = None;
        p.pushed = Some(result.clone());
        Ok(result)
    }
    async fn solo_watch(
        &mut self,
        signed: &Signed,
        unlock: bool,
        deadline: Instant,
    ) -> Result<(), Error> {
        if let Some(result) = &self.solo.as_ref().unwrap().watched {
            return result.clone().map_err(watch_error);
        }
        if self.solo.as_ref().unwrap().depth.is_none() {
            let negotiated = self
                .established
                .channel
                .negotiation()
                .depth()
                .ok_or(Error::Configuration)?
                .clone();
            let price = if negotiated.strategy == Strategy::Plain {
                0.into()
            } else {
                if self.solo.as_ref().unwrap().price.is_none() {
                    let price = self
                        .solo_pool()?
                        .bounded_miner_gas_price(4096)
                        .map_err(pool_error)?;
                    self.solo.as_mut().unwrap().price = Some(price);
                }
                let result = timeout_at(
                    deadline,
                    self.solo.as_mut().unwrap().price.as_mut().unwrap(),
                )
                .await
                .map_err(|_| Error::Timeout)?;
                self.solo.as_mut().unwrap().price = None;
                result.map_err(pool_error)?.value
            };
            // Native computes minimum depth even when requesting only unlock.
            self.solo.as_mut().unwrap().depth = Some(
                depth::minimum(&negotiated, signed.transaction().view().fee(), &price)
                    .map_err(|e| Error::Funding(Box::new(funding::Error::Depth(e))))?,
            );
        }
        if self.solo.as_ref().unwrap().watch.is_none() {
            let request = if unlock {
                watcher::Request::Unlock
            } else {
                watcher::Request::Close {
                    minimum_depth: self.solo.as_ref().unwrap().depth.as_ref().unwrap().clone(),
                }
            };
            let ticket = self
                .established
                .channel
                .watcher()
                .ok_or(Error::Binding)?
                .begin_request(self.channel, request, deadline)
                .await
                .map_err(watch_error)?;
            self.solo.as_mut().unwrap().watch = Some(ticket);
        }
        let result = self
            .solo
            .as_mut()
            .unwrap()
            .watch
            .as_mut()
            .unwrap()
            .wait(deadline)
            .await;
        if matches!(result, Err(watcher::Error::Timeout)) {
            return Err(watch_error(watcher::Error::Timeout));
        }
        let result = result.map(|_| ());
        self.solo.as_mut().unwrap().watched = Some(result.clone());
        result.map_err(watch_error)
    }
    fn solo_rejected(
        &mut self,
        closing: bool,
        signed: &Signed,
        deadline: Instant,
    ) -> Result<(), Error> {
        // aesc_fsm selects the received atom by the submitted inner type
        // and the intended success state, before reporting the conflict.
        use ae_tx::TransactionKind as Tx;
        let target_closing = self.solo.as_ref().ok_or(Error::Phase)?.closing;
        let tag = match (flow::inner(signed).kind(), target_closing) {
            (Tx::ChannelCloseSolo, false) => "close_solo_error",
            (Tx::ChannelSnapshotSolo, false) => "snapshot_error",
            (Tx::ChannelForceProgress, _) => "force_progress_error",
            (Tx::ChannelSlash | Tx::ChannelSettle, true) => "error",
            _ => "undefined",
        };
        let logged = self
            .established
            .reports
            .prepare_pool_rejection(tag)
            .map_err(|e| Error::Client(Box::new(e)))?;
        let previous = self.solo.take();
        if let Err(error) = self.stage_recovery(
            5,
            !flow::is_solo(signed),
            ae_channels::updates::flow::PeerKind::Update,
            deadline,
        ) {
            self.solo = previous;
            return Err(error);
        }
        self.established.reports.commit_history(logged);
        self.recovery.as_mut().unwrap().closing = Some(closing);
        Ok(())
    }
    pub(super) fn begin_unlock(
        &mut self,
        unlocked: &ae_chain::channel::report::Unlocked,
    ) -> Result<bool, Error> {
        if unlocked.channel_id != self.channel
            || !matches!(self.lifecycle, chain::Lifecycle::Closing)
        {
            return Ok(false);
        }
        let Some(p) = self
            .solo
            .as_mut()
            .filter(|p| p.stage == Stage::WaitingUnlock)
        else {
            return Ok(false);
        };
        if !p.signed.as_ref().is_some_and(|signed| {
            flow::inner(signed).kind() == ae_tx::TransactionKind::ChannelSettle
        }) {
            return Ok(false);
        }
        // The closing callback records the matching watch receipt once,
        // before pushing the retained settlement, even if the pool rejects it.
        self.established
            .reports
            .log_channel_unlocked(unlocked)
            .map_err(|e| Error::Client(Box::new(e)))?;
        p.active = true;
        p.stage = Stage::UnlockSubmit;
        p.push = None;
        p.pushed = None;
        Ok(true)
    }
    pub async fn resume_solo(&mut self, deadline: Instant) -> Result<(), Error> {
        loop {
            self.check(deadline)?;
            let p = self
                .solo
                .as_ref()
                .filter(|p| p.active)
                .ok_or(Error::Phase)?;
            let tag = p.tag;
            let closing = p.closing;
            let failure_closing = matches!(tag, signing::Tag::Slash | signing::Tag::Settle);
            let signed = p.signed.clone().ok_or(Error::Phase)?;
            match p.stage {
                Stage::Signing | Stage::WaitingUnlock => return Err(Error::Phase),
                Stage::Precheck => {
                    if tag == signing::Tag::Settle {
                        flow::expected_settle(&signed, self.channel).map_err(Error::Validation)?;
                    }
                    if matches!(
                        tag,
                        signing::Tag::Settle
                            | signing::Tag::SnapshotSolo
                            | signing::Tag::ForceProgress
                    ) {
                        let keys = if authentication_count(&signed) < 2 {
                            ClientSigners::One(self.me)
                        } else {
                            ClientSigners::Both(self.participants())
                        };
                        match self
                            .parent
                            .verify_channel_client_transaction(
                                self.genesis,
                                self.channel,
                                signed.clone(),
                                keys,
                                tag != signing::Tag::Settle,
                                self.config.authentication,
                                deadline,
                            )
                            .await
                        {
                            Ok(_) => (),
                            Err(e)
                                if matches!(
                                    tag,
                                    signing::Tag::SnapshotSolo | signing::Tag::ForceProgress
                                ) && rejected(&e) =>
                            {
                                self.solo.as_mut().unwrap().stage = Stage::Finish(false);
                                continue;
                            }
                            Err(e) => return Err(Error::Authentication(Box::new(e))),
                        }
                    }
                    if tag == signing::Tag::Settle {
                        // A locked settlement logs once here. Unlock submits
                        // the retained transaction without another reply.
                        let logged = self
                            .established
                            .reports
                            .prepare_signature(tag, &signed)
                            .map_err(|e| Error::Client(Box::new(e)))?;
                        self.established.reports.commit_history(logged);
                    }
                    self.solo.as_mut().unwrap().stage = if tag == signing::Tag::Slash {
                        Stage::Authenticate
                    } else {
                        Stage::Observe
                    };
                }
                Stage::Observe => {
                    let observed = self
                        .parent
                        .channel_closing_observation(self.channel, Default::default(), deadline)
                        .await
                        .map_err(|e| Error::Observation(Box::new(e)))?;
                    self.check(deadline)?;
                    let Some(channel) = observed.channel else {
                        // close({error, not_found}, D) logs before the report
                        // and generic peer error. Neither retry repeats the close.
                        self.established
                            .reports
                            .begin_close_error("not_found")
                            .map_err(|e| Error::Client(Box::new(e)))?;
                        self.solo.as_mut().unwrap().stage = Stage::Missing;
                        continue;
                    };
                    if tag == signing::Tag::ForceProgress {
                        self.solo.as_mut().unwrap().closing = channel.is_solo_closing();
                    }
                    let locked = channel.locked_until != 0.into()
                        && channel.locked_until >= observed.height.into();
                    self.solo.as_mut().unwrap().stage = match tag {
                        signing::Tag::SnapshotSolo if !channel.is_active() => Stage::Finish(false),
                        signing::Tag::CloseSolo if locked => Stage::Finish(false),
                        signing::Tag::Settle if locked => Stage::Watch(true),
                        _ => Stage::Authenticate,
                    };
                }
                Stage::Authenticate => {
                    let keys = if flow::is_solo(&signed) {
                        ClientSigners::One(self.me)
                    } else {
                        ClientSigners::Both(self.participants())
                    };
                    match self
                        .parent
                        .verify_channel_client_transaction(
                            self.genesis,
                            self.channel,
                            signed.clone(),
                            keys,
                            false,
                            self.config.authentication,
                            deadline,
                        )
                        .await
                    {
                        Ok(_) => self.solo.as_mut().unwrap().stage = Stage::Submit,
                        Err(e) if rejected(&e) => {
                            return self.solo_rejected(failure_closing, &signed, deadline);
                        }
                        Err(e) => return Err(Error::Authentication(Box::new(e))),
                    }
                }
                Stage::Submit => {
                    // Slash logs only on successful insertion. Reserve space
                    // before posting and commit once when the receipt arrives.
                    let logged = (tag == signing::Tag::Slash)
                        .then(|| self.established.reports.prepare_signature(tag, &signed))
                        .transpose()
                        .map_err(|e| Error::Client(Box::new(e)))?;
                    match self.solo_push(signed.clone(), deadline).await? {
                        Ok(_) => {
                            if let Some(logged) = logged {
                                self.established.reports.commit_history(logged);
                            }
                            self.solo.as_mut().unwrap().stage = if tag == signing::Tag::Settle {
                                Stage::Watch(false)
                            } else {
                                Stage::Finish(closing)
                            }
                        }
                        Err(e) if !e.is_operational() => {
                            return self.solo_rejected(failure_closing, &signed, deadline);
                        }
                        Err(e) => return Err(pool_error(e)),
                    }
                }
                Stage::Watch(unlock) => {
                    self.solo_watch(&signed, unlock, deadline).await?;
                    self.enter_lifecycle(true, deadline).await?;
                    if unlock {
                        let p = self.solo.as_mut().unwrap();
                        p.stage = Stage::WaitingUnlock;
                        p.active = false;
                    } else {
                        self.solo = None;
                    }
                    return Ok(());
                }
                Stage::Finish(closing) => {
                    self.enter_lifecycle(closing, deadline).await?;
                    self.solo = None;
                    return Ok(());
                }
                Stage::UnlockSubmit => {
                    // Native unlock pushes the retained settle directly, without
                    // repeating FSM auth, and ignores semantic pool rejection.
                    if let Err(e) = self.solo_push(signed, deadline).await?
                        && e.is_operational()
                    {
                        return Err(pool_error(e));
                    }
                    let p = self.solo.as_mut().unwrap();
                    p.stage = Stage::WaitingUnlock;
                    p.active = false;
                    return Ok(());
                }
                Stage::Missing => {
                    if !self.solo.as_ref().unwrap().error_reported {
                        self.established
                            .reports
                            .report(
                                "error",
                                client::Payload::Info("not_found".into()),
                                None,
                                deadline,
                            )
                            .await
                            .map_err(|e| Error::Client(Box::new(e)))?;
                        self.solo.as_mut().unwrap().error_reported = true;
                    }
                    if !self.solo.as_ref().unwrap().error_sent {
                        if self.solo.as_ref().unwrap().error_send.is_none() {
                            match self.established.channel.try_send(
                                &codec::Message::Error(codec::Data {
                                    channel_id: &self.channel,
                                    data: b"not_found",
                                }),
                                deadline,
                            ) {
                                Ok(Some(ticket)) => {
                                    self.solo.as_mut().unwrap().error_send =
                                        Some(Box::pin(ticket.wait()))
                                }
                                Ok(None) | Err(_) => self.solo.as_mut().unwrap().error_sent = true,
                            }
                        }
                        if let Some(send) = &mut self.solo.as_mut().unwrap().error_send {
                            let _ = timeout_at(deadline, send)
                                .await
                                .map_err(|_| Error::Timeout)?;
                            self.solo.as_mut().unwrap().error_sent = true;
                        }
                    }
                    self.solo = None;
                    self.lifecycle = chain::Lifecycle::Stopped(Stop::ChannelUnavailable);
                    return Ok(());
                }
            }
        }
    }
}
