use super::*;
use crate::channels::{client, watcher};
use ae_chain::channel::report::{Change, ChangeKind};
use ae_channels::lifecycle::{self, ClosedEvent};
use ae_channels::{chain_events as policy, funding::depth, opening::Strategy};
use ae_storage::pool::worker;
use ae_tx::{TransactionKind, TransactionLeaf, TransactionRef, Wrapper, channels::Operation};

#[derive(Clone, Copy)]
pub(super) enum Lifecycle {
    Open,
    Closing,
    Closed(Hash256),
    Stopped(Stop),
}
#[derive(Clone)]
enum Plan {
    Change {
        signed: Arc<Signed>,
        snapshot: bool,
    },
    Closing {
        signed: Arc<Signed>,
        info: &'static str,
    },
    Closed {
        signed: Arc<Signed>,
    },
    Force {
        signed: Arc<Signed>,
        block: Hash256,
        update: Arc<[Update]>,
        round: Unsigned,
        decision: policy::Force,
    },
    Depth {
        transaction: Hash256,
    },
    DropDepth {
        channel: [u8; 32],
        transaction: Option<Hash256>,
        tag: String,
    },
    AssumedDepth {
        transaction: Hash256,
        tag: String,
    },
    Ignore,
    Stop(Stop),
}
type ErrorSend =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), session::Error>> + Send>>;
pub(super) struct Pending {
    event: watcher::Notification,
    mode: &'static str,
    plan: Option<Plan>,
    step: u8,
    price: Option<worker::Ticket<worker::accounts::Retained<Unsigned>>>,
    depth: Option<Unsigned>,
    watch: Option<watcher::RequestTicket>,
    watched: Option<Result<(), watcher::Error>>,
    next: Option<Arc<State>>,
    error_send: Option<ErrorSend>,
    error_sent: bool,
}
fn inner(signed: &Signed) -> TransactionRef<'_> {
    let mut view = signed.transaction().view();
    while matches!(view.layer().map(|l| l.wrapper()), Some(Wrapper::GaMeta(_))) {
        view = view.inner().expect("GA inner");
    }
    view
}
fn watcher_error(e: watcher::Error) -> Error {
    Error::Funding(Box::new(funding::Error::Watcher(e)))
}

fn postpone_force(
    phase: Phase,
    change: &Change,
    reports: &mut client::Session,
) -> Result<bool, Error> {
    // channel_closed handles channel_changed itself (duplicate or zombie).
    // Only channel_closing goes through its common force-progress handler.
    let blocked = match phase {
        Phase::Closed => change.kind == ChangeKind::Closing,
        Phase::MutualClosed | Phase::AdjustmentDepth => true,
        _ => false,
    };
    if !blocked || inner(&change.latest.transaction).kind() != TransactionKind::ChannelForceProgress
    {
        return Ok(false);
    }
    // aesc_fsm logs the cast and updates last_channel_change before
    // postponing. Redelivery after a state change is a new callback.
    reports
        .log_channel_change(change)
        .map_err(|e| Error::Client(Box::new(e)))?;
    reports.last_change(Some(change.transaction_hash().0));
    Ok(true)
}

impl Session {
    pub fn assume_minimum_depth(
        &mut self,
        hash: Hash256,
        deadline: Instant,
    ) -> Result<ae_channels::assume_depth::Action, Error> {
        self.check(deadline)?;
        let phase = self.flow().ok_or(Error::Phase)?.name();
        let previous = self.established.channel.depth_state.was_assumed(hash);
        let action = self.established.channel.depth_state.assume(phase, hash);
        if let ae_channels::assume_depth::Action::Inject(watch) = action {
            let result = self.begin_chain(
                watcher::Notification::MinimumDepth {
                    channel: self.channel,
                    transaction: Some(watch.transaction),
                    tag: watch.tag.name().into(),
                },
                deadline,
            );
            if !matches!(result, Ok(true)) {
                if !previous {
                    self.established.channel.depth_state.take_assumed(hash);
                }
                result?;
                return Err(Error::Phase);
            }
        }
        Ok(action)
    }
    fn assumed_event(&self, event: &watcher::Notification) -> bool {
        matches!(event, watcher::Notification::MinimumDepth { transaction: Some(hash), tag, .. }
            if tag != "snapshot_solo" && self.established.channel.depth_state.was_assumed(*hash))
    }
    // Snapshot confirmations and assumed depths have their own common
    // callbacks. Other unlock and depth casts use the current state policy.
    pub(in crate::channels) fn unmatched_watch(&self, event: &watcher::Notification) -> bool {
        match event {
            watcher::Notification::Unlocked(_) => true,
            watcher::Notification::MinimumDepth { tag, .. } => {
                tag != "snapshot_solo" && !self.assumed_event(event)
            }
            _ => false,
        }
    }
    pub(in crate::channels) fn postpone_chain(
        &mut self,
        event: &watcher::Notification,
    ) -> Result<bool, Error> {
        if let watcher::Notification::Change(change) = event {
            if change.channel_id != self.channel && !matches!(self.lifecycle, Lifecycle::Closed(_))
            {
                return Ok(false);
            }
            return postpone_force(self.phase(), change, &mut self.established.reports);
        }
        // aesc_fsm postpones unhandled casts during signing and both
        // acknowledgement waits. Re-evaluate them after changing state.
        Ok(matches!(
            self.phase(),
            Phase::AwaitingSignature | Phase::AwaitingAck | Phase::AwaitingLeaveAck
        ) && self.unmatched_watch(event))
    }
    pub(in crate::channels) fn begin_chain(
        &mut self,
        event: watcher::Notification,
        deadline: Instant,
    ) -> Result<bool, Error> {
        self.check(deadline)?;
        if self.begin_adjustment_depth(&event)? {
            return Ok(true);
        }
        // An exact adjustment confirmation wins over the common handler.
        // In the remaining half-signed and lock waits, aesc_fsm treats
        // unhandled watcher casts as protocol errors.
        if matches!(
            self.phase(),
            Phase::AdjustmentHalf | Phase::AdjustmentDepth | Phase::AdjustmentLocked
        ) && self.unmatched_watch(&event)
        {
            return Err(Error::AdjustmentOuter);
        }
        if let watcher::Notification::Unlocked(unlocked) = &event {
            if self.begin_unlock(unlocked)? {
                return Ok(true);
            }
            // A rejected mutual close can replay a postponed unlock in open.
            // Preserve the raw drop there as in both closing callbacks.
            if matches!(self.phase(), Phase::Open | Phase::Closing | Phase::Closed) {
                self.established
                    .reports
                    .log_dropped_unlock(unlocked)
                    .map_err(|e| Error::Client(Box::new(e)))?;
                return Ok(true);
            }
        }
        let assumed = self.assumed_event(&event);
        // Both open and channel_closing log discarded depth callbacks.
        // Rejection can reopen a channel before the watcher confirms the
        // adjustment. Snapshot and assumed-depth callbacks still report.
        if !assumed
            && matches!(self.phase(), Phase::Open | Phase::Closing)
            && let watcher::Notification::MinimumDepth {
                channel,
                transaction,
                tag,
            } = &event
            && tag != "snapshot_solo"
        {
            self.established
                .reports
                .log_dropped_depth(*channel, *transaction, tag.clone())
                .map_err(|e| Error::Client(Box::new(e)))?;
            return Ok(true);
        }
        // A close supersedes the adjustment watch. Let channel_closed
        // record this late callback in its ordinary drop history.
        if !assumed
            && self.phase() != Phase::Closed
            && matches!(&event,watcher::Notification::MinimumDepth{tag,..} if tag=="deposit"||tag=="withdraw")
        {
            return Ok(true);
        }
        let mode = self.flow().ok_or(Error::Phase)?.name();
        let channel = match &event {
            watcher::Notification::MinimumDepth { channel, .. } if assumed => *channel,
            watcher::Notification::Change(c) => c.channel_id,
            watcher::Notification::Closed { channel, .. } => *channel,
            watcher::Notification::MinimumDepth {
                channel,
                transaction: Some(_),
                tag,
            } if tag == "snapshot_solo" => *channel,
            watcher::Notification::MinimumDepth { channel, .. }
                if matches!(self.lifecycle, Lifecycle::Closing | Lifecycle::Closed(_)) =>
            {
                *channel
            }
            watcher::Notification::Unlocked(_)
                if matches!(self.lifecycle, Lifecycle::Closing | Lifecycle::Closed(_)) =>
            {
                self.channel
            }
            _ => return Ok(false),
        };
        if !assumed && channel != self.channel && !matches!(self.lifecycle, Lifecycle::Closed(_)) {
            return Err(Error::Binding);
        }
        self.chain_pending = Some(Pending {
            event,
            mode,
            plan: None,
            step: 0,
            price: None,
            depth: None,
            watch: None,
            watched: None,
            next: None,
            error_send: None,
            error_sent: false,
        });
        Ok(true)
    }
    async fn chain_plan(&mut self, deadline: Instant) -> Result<(), Error> {
        if self
            .chain_pending
            .as_ref()
            .ok_or(Error::Phase)?
            .plan
            .is_some()
        {
            return Ok(());
        }
        let event = self.chain_pending.as_ref().unwrap().event.clone();
        let plan = match event {
            watcher::Notification::Change(ref change)
                if matches!(self.lifecycle, Lifecycle::Closed(_))
                    && change.kind == ChangeKind::Changed =>
            {
                let Lifecycle::Closed(expected) = self.lifecycle else {
                    unreachable!()
                };
                match lifecycle::closed_change(
                    expected,
                    change.transaction_hash(),
                    change.channel_id == self.channel,
                ) {
                    ClosedEvent::Keep => Plan::Ignore,
                    ClosedEvent::Stop(reason) => Plan::Stop(reason),
                }
            }
            watcher::Notification::Change(change) => {
                let signed = change.latest.transaction;
                let kind = inner(&signed).kind();
                if kind == TransactionKind::ChannelForceProgress {
                    let TransactionLeaf::Channel(tx) = signed.transaction().leaf() else {
                        return Err(Error::Binding);
                    };
                    let Operation::ForceProgress { round, update, .. } = tx.operation() else {
                        return Err(Error::Binding);
                    };
                    // Current channel selection is independent of the event
                    // block used to execute the historical contract update.
                    let observed = self
                        .parent
                        .channel_closing_observation(self.channel, Default::default(), deadline)
                        .await
                        .map_err(|e| Error::Observation(Box::new(e)))?;
                    self.check(deadline)?;
                    let channel = observed.channel.ok_or(Error::Binding)?;
                    let state = self.state();
                    let (local, last) = state.latest_signed().map_err(|_| Error::Phase)?;
                    let decision = policy::force(
                        self.chain_pending.as_ref().unwrap().mode,
                        &channel.solo_round,
                        channel.is_solo_closing(),
                        &local,
                        inner(last).kind() == TransactionKind::ChannelForceProgress,
                        round,
                    );
                    Plan::Force {
                        round: round.clone(),
                        update: vec![update.clone()].into(),
                        signed,
                        block: change.latest.block,
                        decision,
                    }
                } else if change.kind == ChangeKind::Closing {
                    let state = self.state();
                    let (local, last) = state.latest_signed().map_err(|_| Error::Phase)?;
                    match policy::closing(
                        &change.channel.round,
                        &change.channel.solo_round,
                        change.channel.is_solo_closing(),
                        &local,
                    ) {
                        policy::Closing::Ignore => Plan::Ignore,
                        policy::Closing::CanSlash => Plan::Closing {
                            signed: Arc::new(last.clone()),
                            info: "can_slash",
                        },
                        policy::Closing::Solo => Plan::Closing {
                            signed,
                            info: "solo_closing",
                        },
                    }
                } else {
                    if let Some(reason) = lifecycle::ordinary_change(
                        self.established
                            .channel
                            .depth_state
                            .watch()
                            .map(|w| w.transaction),
                        signed.hash(),
                    ) {
                        Plan::Stop(reason)
                    } else {
                        let snapshot = kind == TransactionKind::ChannelSnapshotSolo
                            && inner(&signed).origin().ok() == Some(self.me);
                        Plan::Change { signed, snapshot }
                    }
                }
            }
            watcher::Notification::Closed { report, .. } => Plan::Closed {
                signed: report.transaction,
            },
            watcher::Notification::MinimumDepth {
                transaction: Some(transaction),
                tag,
                ..
            } if tag == "snapshot_solo" => Plan::Depth { transaction },
            watcher::Notification::MinimumDepth {
                channel,
                transaction,
                tag,
            } => {
                let closed = match self.lifecycle {
                    Lifecycle::Closed(expected) => lifecycle::closed_depth(
                        expected,
                        transaction,
                        channel == self.channel,
                        &tag,
                    ),
                    _ => ClosedEvent::Keep,
                };
                if let ClosedEvent::Stop(reason) = closed {
                    Plan::Stop(reason)
                } else if let Some(transaction) =
                    transaction.filter(|h| self.established.channel.depth_state.take_assumed(*h))
                {
                    Plan::AssumedDepth { transaction, tag }
                } else if matches!(self.lifecycle, Lifecycle::Closed(_)) {
                    Plan::DropDepth {
                        channel,
                        transaction,
                        tag,
                    }
                } else {
                    Plan::Ignore
                }
            }
            watcher::Notification::Unlocked(_) => Plan::Ignore,
        };
        self.chain_pending.as_mut().unwrap().plan = Some(plan);
        Ok(())
    }
    async fn chain_report(
        &mut self,
        signed: &Signed,
        info: &str,
        transient: bool,
        deadline: Instant,
    ) -> Result<(), Error> {
        let payload =
            client::onchain_payload(signed, info).map_err(|e| Error::Client(Box::new(e)))?;
        let reports = &mut self.established.reports;
        if transient {
            reports
                .transient_report("on_chain_tx", payload, deadline)
                .await
        } else {
            reports.report("on_chain_tx", payload, None, deadline).await
        }
        .map_err(|e| Error::Client(Box::new(e)))?;
        Ok(())
    }
    async fn chain_watch(
        &mut self,
        signed: &Signed,
        tag: &str,
        deadline: Instant,
    ) -> Result<(), Error> {
        if let Some(result) = &self.chain_pending.as_ref().unwrap().watched {
            return result.clone().map_err(watcher_error);
        }
        if self.chain_pending.as_ref().unwrap().depth.is_none() {
            let depth = self
                .established
                .channel
                .negotiation()
                .depth()
                .ok_or(Error::Configuration)?
                .clone();
            let price = if depth.strategy == Strategy::Plain {
                0.into()
            } else {
                if self.chain_pending.as_ref().unwrap().price.is_none() {
                    let price = self
                        .established
                        .channel
                        .pool()
                        .map_err(|e| Error::Funding(Box::new(e)))?
                        .bounded_miner_gas_price(4096)
                        .map_err(|e| Error::Funding(Box::new(funding::Error::Pool(e))))?;
                    self.chain_pending.as_mut().unwrap().price = Some(price);
                }
                let result = tokio::time::timeout_at(
                    deadline,
                    self.chain_pending.as_mut().unwrap().price.as_mut().unwrap(),
                )
                .await
                .map_err(|_| Error::Timeout)?;
                self.chain_pending.as_mut().unwrap().price = None;
                result
                    .map_err(|e| Error::Funding(Box::new(funding::Error::Pool(e))))?
                    .value
            };
            self.chain_pending.as_mut().unwrap().depth = Some(
                depth::minimum(&depth, signed.transaction().view().fee(), &price)
                    .map_err(|e| Error::Funding(Box::new(funding::Error::Depth(e))))?,
            );
        }
        self.check(deadline)?;
        if self.chain_pending.as_ref().unwrap().watch.is_none() {
            let request = watcher::Request::Transaction {
                transaction: signed.hash(),
                minimum_depth: self
                    .chain_pending
                    .as_ref()
                    .unwrap()
                    .depth
                    .as_ref()
                    .unwrap()
                    .clone(),
                tag: tag.into(),
            };
            let ticket = self
                .established
                .channel
                .watcher()
                .ok_or(Error::Binding)?
                .begin_request(self.channel, request, deadline)
                .await
                .map_err(watcher_error)?;
            self.chain_pending.as_mut().unwrap().watch = Some(ticket);
        }
        let result = self
            .chain_pending
            .as_mut()
            .unwrap()
            .watch
            .as_mut()
            .unwrap()
            .wait(deadline)
            .await;
        if matches!(result, Err(watcher::Error::Timeout)) {
            return Err(watcher_error(watcher::Error::Timeout));
        }
        let result = result.map(|_| ());
        self.chain_pending.as_mut().unwrap().watched = Some(result.clone());
        result.map_err(watcher_error)?;
        self.check(deadline)
    }
    // Stages remain owned across timeout or dropped continuations. The driver
    // settles an accepted update commit before consuming a chain event.
    pub async fn resume_chain(&mut self, deadline: Instant) -> Result<(), Error> {
        self.check(deadline)?;
        self.chain_plan(deadline).await?;
        let plan = self
            .chain_pending
            .as_ref()
            .unwrap()
            .plan
            .as_ref()
            .unwrap()
            .clone();
        if self.chain_pending.as_ref().unwrap().step == 0 {
            let hash = match &self.chain_pending.as_ref().unwrap().event {
                watcher::Notification::Change(c) => {
                    // Closed-state duplicates are silent. A zombie records its
                    // change after reporting. Unexpected changes discard the
                    // tentative receive. Postponed forces log at dispatch.
                    let closed = matches!(self.lifecycle, Lifecycle::Closed(_))
                        && c.kind == ChangeKind::Changed;
                    if !closed
                        && !matches!(
                            plan,
                            Plan::Stop(Stop::UnexpectedTransaction)
                                | Plan::Force {
                                    decision: policy::Force::Postpone,
                                    ..
                                }
                        )
                    {
                        let reports = &mut self.established.reports;
                        match &plan {
                            Plan::Change { signed, .. } => {
                                reports.log_reported_change(c, signed, "channel_changed", None)
                            }
                            Plan::Closing { signed, info } => reports.log_reported_change(
                                c,
                                signed,
                                info,
                                reports.entry_report(true),
                            ),
                            _ => reports.log_channel_change(c),
                        }
                        .map_err(|e| Error::Client(Box::new(e)))?;
                    }
                    Some(c.transaction_hash().0)
                }
                watcher::Notification::Closed { report, .. } => {
                    Some(report.fields.transaction_hash.0)
                }
                _ => None,
            };
            if let Some(hash) = hash
                && !matches!(plan, Plan::Stop(Stop::UnexpectedTransaction))
            {
                self.established.reports.last_change(Some(hash));
            }
            // Both close(closed_confirmed, D) and close({error, Reason}, D)
            // log before reporting. Advance the stage before awaiting mailbox
            // capacity so a pending retry cannot append the close twice.
            if let Plan::Stop(
                reason
                @ (Stop::ClosedConfirmed | Stop::ZombieChannel | Stop::UnexpectedTransaction),
            ) = plan
            {
                self.established
                    .reports
                    .begin_closed_stop(reason)
                    .map_err(|e| Error::Client(Box::new(e)))?;
            }
            self.chain_pending.as_mut().unwrap().step = 1;
        }
        match plan {
            Plan::Change { signed, snapshot } => {
                if self.chain_pending.as_ref().unwrap().step == 1 {
                    self.chain_report(&signed, "channel_changed", false, deadline)
                        .await?;
                    self.chain_pending.as_mut().unwrap().step = 2;
                }
                if snapshot {
                    self.chain_watch(&signed, "snapshot_solo", deadline).await?;
                }
            }
            Plan::Closing { signed, info } => {
                if self.chain_pending.as_ref().unwrap().step == 1 {
                    self.chain_report(&signed, info, false, deadline).await?;
                    self.chain_pending.as_mut().unwrap().step = 2;
                }
                self.enter_lifecycle(true, deadline).await?;
            }
            Plan::Closed { signed } => {
                if self.chain_pending.as_ref().unwrap().step == 1 {
                    self.chain_watch(&signed, "closed", deadline).await?;
                    let pending = self.chain_pending.as_mut().unwrap();
                    let watcher::Notification::Closed { report, .. } = &pending.event else {
                        return Err(Error::Binding);
                    };
                    self.established
                        .reports
                        .log_channel_closed(report)
                        .map_err(|e| Error::Client(Box::new(e)))?;
                    self.established.channel.depth_state.set_watch(
                        ae_channels::assume_depth::Watch {
                            tag: ae_channels::assume_depth::Tag::Closed,
                            transaction: signed.hash(),
                        },
                    );
                    // The client report can wait for mailbox space. Its retry must
                    // not log the watcher callback or install the watch twice.
                    pending.step = 2;
                }
                self.chain_report(&signed, "channel_closed", false, deadline)
                    .await?;
                self.leave = None;
                self.lifecycle = Lifecycle::Closed(signed.hash());
                if let Some(p) = &mut self.solo {
                    p.active = false;
                }
                if let Some(p) = &mut self.adjustment {
                    p.active = false;
                }
                if let Some(p) = &mut self.mutual {
                    p.active = false;
                }
            }
            Plan::Force {
                signed,
                block,
                update,
                round,
                decision,
            } => match decision {
                policy::Force::Consume { closing } => {
                    if self.chain_pending.as_ref().unwrap().next.is_none() {
                        let input = self.input(update, updates::Block::Hash(block));
                        let result = self
                            .parent
                            .execute_channel_update(
                                self.genesis,
                                input,
                                updates::Action::Apply(signed.clone()),
                                self.config.execution,
                                deadline,
                            )
                            .await;
                        match result {
                            Ok(updates::Executed {
                                outcome: updates::Outcome::Applied(next),
                                ..
                            }) => self.chain_pending.as_mut().unwrap().next = Some(Arc::from(next)),
                            Ok(_) => return Err(Error::Phase),
                            Err(e) if native_execution_failure(&e) => {
                                self.chain_pending = None;
                                return Ok(());
                            }
                            Err(e) => return Err(Error::Execution(Box::new(e))),
                        }
                    }
                    if self.chain_pending.as_ref().unwrap().step == 1 {
                        let next = self
                            .chain_pending
                            .as_ref()
                            .unwrap()
                            .next
                            .as_ref()
                            .unwrap()
                            .clone();
                        self.established.channel.replace_ledger(next);
                        self.pending = None;
                        self.solo = None;
                        self.mutual = None;
                        self.adjustment = None;
                        self.recovery = None;
                        self.established.reports.abort_signing();
                        self.established
                            .reports
                            .force_progress_reported(round)
                            .map_err(|e| Error::Client(Box::new(e)))?;
                        self.chain_pending.as_mut().unwrap().step = 2;
                    }
                    if self.chain_pending.as_ref().unwrap().step == 2 {
                        self.established
                            .reports
                            .report_consumed_force(&signed, deadline)
                            .await
                            .map_err(|e| Error::Client(Box::new(e)))?;
                        self.chain_pending.as_mut().unwrap().step = 3;
                    }
                    self.enter_lifecycle(closing, deadline).await?;
                }
                policy::Force::Dispute { closing } => {
                    self.chain_report(
                        &signed,
                        if closing { "can_slash" } else { "can_snapshot" },
                        true,
                        deadline,
                    )
                    .await?
                }
                policy::Force::Keep => (),
                policy::Force::Postpone => return Err(Error::Phase),
            },
            Plan::Depth { transaction } => {
                self.established
                    .reports
                    .report_snapshot_depth(transaction, deadline)
                    .await
                    .map_err(|e| Error::Client(Box::new(e)))?;
            }
            Plan::AssumedDepth { transaction, tag } => {
                self.established
                    .reports
                    .report_assumed_depth(transaction, &tag, deadline)
                    .await
                    .map_err(|e| Error::Client(Box::new(e)))?;
            }
            Plan::DropDepth {
                channel,
                transaction,
                tag,
            } => {
                self.established
                    .reports
                    .log_dropped_depth(channel, transaction, tag)
                    .map_err(|e| Error::Client(Box::new(e)))?;
            }
            Plan::Ignore => (),
            Plan::Stop(reason) => {
                if self.chain_pending.as_ref().unwrap().step == 1 {
                    self.established
                        .reports
                        .report(
                            if reason == Stop::UnexpectedTransaction {
                                "error"
                            } else {
                                "info"
                            },
                            client::Payload::Info(reason.report().into()),
                            None,
                            deadline,
                        )
                        .await
                        .map_err(|e| Error::Client(Box::new(e)))?;
                    // channel_closed/3 reports the conflict first. Finish
                    // both terminal rows synchronously after report delivery
                    // so a pending mailbox retry cannot duplicate them.
                    if reason == Stop::ZombieChannel {
                        let watcher::Notification::Change(change) =
                            &self.chain_pending.as_ref().unwrap().event
                        else {
                            unreachable!("zombie_channel requires a changed channel")
                        };
                        self.established
                            .reports
                            .log_zombie_channel(change)
                            .map_err(|e| Error::Client(Box::new(e)))?;
                    }
                    self.chain_pending.as_mut().unwrap().step = 2;
                }
                if reason == Stop::UnexpectedTransaction {
                    self.send_chain_error(reason.report(), deadline).await?;
                }
                self.lifecycle = Lifecycle::Stopped(reason);
            }
        }
        self.chain_pending = None;
        Ok(())
    }
    async fn send_chain_error(&mut self, reason: &str, deadline: Instant) -> Result<(), Error> {
        if self.chain_pending.as_ref().unwrap().error_sent {
            return Ok(());
        }
        if self.chain_pending.as_ref().unwrap().error_send.is_none() {
            match self.established.channel.try_send(
                &codec::Message::Error(codec::Data {
                    channel_id: &self.channel,
                    data: reason.as_bytes(),
                }),
                deadline,
            ) {
                Ok(Some(ticket)) => {
                    self.chain_pending.as_mut().unwrap().error_send = Some(Box::pin(ticket.wait()))
                }
                // Native close catches failure to send the generic error.
                Ok(None) | Err(_) => {
                    self.chain_pending.as_mut().unwrap().error_sent = true;
                    return Ok(());
                }
            }
        }
        let _ = tokio::time::timeout_at(
            deadline,
            self.chain_pending
                .as_mut()
                .unwrap()
                .error_send
                .as_mut()
                .unwrap(),
        )
        .await
        .map_err(|_| Error::Timeout)?;
        self.chain_pending.as_mut().unwrap().error_send = None;
        self.chain_pending.as_mut().unwrap().error_sent = true;
        Ok(())
    }
    async fn publish_first_entry(&mut self, closing: bool, deadline: Instant) -> Result<(), Error> {
        let next = self.state();
        let Established {
            channel, reports, ..
        } = &mut self.established;
        let previous = channel.cached_base.clone().ok_or(Error::Binding)?;
        reports
            .first_restored_phase(closing, deadline)
            .await
            .map_err(|e| Error::Client(Box::new(e)))?;
        let saved = publish_commit(reports, channel.cache(), previous, next, deadline).await?;
        channel.cached_base = Some(saved);
        self.prepeer_entry = false;
        Ok(())
    }

    pub(super) async fn enter_lifecycle(
        &mut self,
        closing: bool,
        deadline: Instant,
    ) -> Result<(), Error> {
        if self.prepeer_entry {
            Box::pin(self.publish_first_entry(closing, deadline)).await?;
        }
        self.established
            .reports
            .enter_phase(closing, deadline)
            .await
            .map_err(|e| Error::Client(Box::new(e)))?;
        self.channel_closing = closing;
        self.rejected_transfer = false;
        self.leave = None;
        self.lifecycle = if closing {
            Lifecycle::Closing
        } else {
            Lifecycle::Open
        };
        if let Some(p) = &mut self.adjustment {
            p.active = false;
        }
        if let Some(p) = &mut self.mutual {
            p.active = false;
        }
        if let Some(p) = self.solo.as_mut().filter(|p| p.signed.is_none()) {
            p.active = false;
            self.established.reports.abort_signing();
        }
        Ok(())
    }
}
fn native_execution_failure(e: &updates::Error) -> bool {
    matches!(
        e,
        updates::Error::Execution(execution::Error::Execution(
            ae_chain::channel::execution::Error::State(_)
                | ae_chain::channel::execution::Error::Rejected(_)
                | ae_chain::channel::execution::Error::NativeException
        ))
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::channels::inbox::Replay;
    use ae_chain::channel::{Channel, report::Latest};
    use serde_json::Value;

    fn callback() -> Change {
        // Combine a native force-progress envelope with an independent
        // channel record. Only the watcher callback is exercised here.
        let events: Value = serde_json::from_str(include_str!(
            "../../../../ae-channels/tests/fixtures/erlang_channel_chain_events.json"
        ))
        .unwrap();
        let row = events["force"].as_array().unwrap().last().unwrap();
        assert_eq!(row["mode"], "channel_closed");
        assert_eq!(row["result"]["postpone"], true);
        let signed =
            Signed::decode(&hex::decode(row["signed"].as_str().unwrap()).unwrap()).unwrap();
        let TransactionLeaf::Channel(tx) = signed.transaction().leaf() else {
            panic!("force progress")
        };
        let channel_id = tx.operation().channel().unwrap();
        let channels: Value = serde_json::from_str(include_str!(
            "../../../../ae-chain/tests/fixtures/erlang_http_channels.json"
        ))
        .unwrap();
        let bytes = channels["dispatcher"][0]["channels"][0][1]
            .as_str()
            .unwrap();
        let mut channel = Channel::deserialize(channel_id, &hex::decode(bytes).unwrap()).unwrap();
        channel.locked_until = row["locked_until"].as_u64().unwrap().into();
        Change {
            kind: ChangeKind::Closing,
            channel_id,
            channel: Arc::new(channel),
            latest: Latest {
                block: Hash256([42; 32]),
                transaction: Arc::new(signed),
            },
        }
    }

    #[test]
    fn postponed_force_advances_the_recovery_marker_even_at_history_capacity() {
        use ae_channels::codec;
        let (mut reports, _rx) = client::Session::new(Default::default(), None).unwrap();
        reports.change_log_keep(300).unwrap();
        let mut change = callback();
        fn frame<'a>(channel_id: &'a [u8; 32], data: &'a [u8]) -> codec::Message<'a> {
            codec::Message::Error(codec::Data { channel_id, data })
        }
        let overhead = codec::OwnedMessage::capture(
            &frame(&change.channel_id, &[]),
            Default::default(),
            1 << 20,
        )
        .unwrap()
        .retained_bytes();
        let mut data = vec![0; (1 << 16) - overhead];
        // 256 peer rows fill the 16 MiB byte budget before the count window.
        for index in 0..=u8::MAX {
            data[0] = index;
            reports
                .log_dropped_peer(&frame(&change.channel_id, &data))
                .unwrap();
        }
        assert_eq!(reports.history(300, None, None).len(), 256);
        assert!(postpone_force(Phase::AdjustmentDepth, &change, &mut reports).unwrap());
        assert_eq!(reports.recovery_marker(), Some(change.transaction_hash().0));
        assert_eq!(reports.history(300, None, None).len(), 256);
        change.kind = ChangeKind::Changed;
        Arc::make_mut(&mut change.channel).locked_until = 0.into();
        assert!(postpone_force(Phase::MutualClosed, &change, &mut reports).unwrap());
        let rows = reports.history(300, None, None);
        assert_eq!(rows.len(), 257);
        assert_eq!(rows[0].entry.tag, "channel_changed");
        assert_eq!(rows[1].entry.tag, "channel_closing");
        assert_eq!(rows[2].entry.operation, "drop");
    }

    #[test]
    fn postponed_force_records_each_callback_only_on_state_redelivery() {
        let (mut reports, _rx) = client::Session::new(Default::default(), None).unwrap();
        reports.change_log_keep(8).unwrap();
        let mut queue = Replay::<Change>::default();
        let closing = callback();
        let mut changed = closing.clone();
        changed.kind = ChangeKind::Changed;
        Arc::make_mut(&mut changed.channel).locked_until = 0.into();
        for change in [&closing, &changed] {
            assert!(postpone_force(Phase::MutualClosed, change, &mut reports).unwrap());
            queue.postpone("mutual_closed", change.clone()).unwrap();
        }
        assert!(queue.replay("mutual_closed").is_none());
        assert_eq!(reports.history(8, None, None).len(), 2);

        let first = queue.replay("channel_closed").unwrap();
        assert!(postpone_force(Phase::Closed, &first, &mut reports).unwrap());
        queue.postpone("channel_closed", first).unwrap();
        let next = queue.replay("channel_closed").unwrap();
        // Duplicate/zombie handling owns the second cast in channel_closed.
        assert!(!postpone_force(Phase::Closed, &next, &mut reports).unwrap());
        assert!(queue.replay("channel_closed").is_none());
        assert_eq!(queue.len(), 1);
        let rows = reports.history(8, None, None);
        assert_eq!(rows.len(), 3);
        let expected = [("channel_closing", closing), ("channel_changed", changed)];
        for (row, (tag, change)) in rows.iter().zip(expected.iter().cycle()) {
            assert_eq!(row.entry.operation, "rcv");
            assert_eq!(row.entry.tag, *tag);
            assert_eq!(
                *row.entry.value,
                client::HistoryValue::ChannelChanged {
                    channel_id: change.channel_id,
                    channel: change.channel.serialize().unwrap().into(),
                    block: change.latest.block,
                    transaction_hash: change.transaction_hash(),
                    transaction: change.latest.transaction.encode().into(),
                }
            );
        }
        assert_eq!(
            reports.recovery_marker(),
            Some(expected[0].1.transaction_hash().0)
        );
    }

    #[test]
    fn postponed_force_keeps_adjustment_depth_receipts_and_marker_atomic() {
        let (mut reports, _rx) = client::Session::new(Default::default(), None).unwrap();
        reports.change_log_keep(8).unwrap();
        let mut change = callback();
        for phase in [Phase::Open, Phase::Closing, Phase::AdjustmentLocked] {
            assert!(!postpone_force(phase, &change, &mut reports).unwrap());
        }
        assert!(reports.history(8, None, None).is_empty());
        assert_eq!(reports.recovery_marker(), None);
        assert!(postpone_force(Phase::AdjustmentDepth, &change, &mut reports).unwrap());
        change.kind = ChangeKind::Changed;
        Arc::make_mut(&mut change.channel).locked_until = 0.into();
        assert!(postpone_force(Phase::AdjustmentDepth, &change, &mut reports).unwrap());
        assert_eq!(reports.recovery_marker(), Some(change.transaction_hash().0));
        reports.last_change(None);
        Arc::make_mut(&mut change.channel)
            .state_hash
            .resize((1 << 20) + 1, 0);
        assert!(matches!(
            postpone_force(Phase::AdjustmentDepth, &change, &mut reports),
            Err(Error::Client(e)) if matches!(*e, client::Error::Capacity)
        ));
        assert_eq!(reports.history(8, None, None).len(), 2);
        assert_eq!(reports.recovery_marker(), None);
    }
}
