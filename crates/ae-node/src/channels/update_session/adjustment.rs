use super::*;
use crate::channels::{adjustment as node, watcher};
use ae_chain::channel::authentication::ClientSigners;
use ae_channels::{
    adjustment::{self as core, Kind},
    funding::depth,
    opening::Strategy,
    updates::flow::State as Flow,
};
use ae_execution::channels::authentication::authentication_count;
use ae_storage::pool::{Submission, worker};
use tokio::time::timeout_at;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Stage {
    Signing,
    SendCreated,
    Half,
    Push,
    Watch,
    SendSigned,
    Report,
    Depth,
    OwnReport,
    OwnSend,
    Locked,
    PeerReport,
    Apply,
    Cache,
    Open,
    Fail,
}
type ErrorSend =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), session::Error>> + Send>>;
pub(super) struct Pending {
    pub active: bool,
    pub kind: Kind,
    pub request: Arc<signing::Request>,
    pub action: Option<signing::Action>,
    input: updates::Input,
    peer: bool,
    stage: Stage,
    signed: Option<Arc<Signed>>,
    info_reported: bool,
    signature_finished: bool,
    pool: Option<worker::Client>,
    push: Option<worker::Ticket<Submission>>,
    pushed: Option<Result<Submission, worker::Error>>,
    price: Option<worker::Ticket<worker::accounts::Retained<Unsigned>>>,
    depth: Option<Unsigned>,
    watch: Option<watcher::RequestTicket>,
    watched: Option<Result<(), watcher::Error>>,
    next: Option<Arc<State>>,
    failure: Option<&'static str>,
    failure_reported: bool,
    error_send: Option<ErrorSend>,
    error_sent: bool,
}
impl Pending {
    pub(super) fn prune_calls(&mut self) {
        Arc::make_mut(&mut self.input.state).prune_calls();
        if let Some(next) = &mut self.next {
            Arc::make_mut(next).prune_calls();
        }
    }

    fn new(
        kind: Kind,
        peer: bool,
        request: Arc<signing::Request>,
        input: updates::Input,
        action: Option<signing::Action>,
    ) -> Self {
        Self {
            active: true,
            kind,
            peer,
            request,
            input,
            action,
            stage: Stage::Signing,
            signed: None,
            info_reported: !peer,
            signature_finished: false,
            pool: None,
            push: None,
            pushed: None,
            price: None,
            depth: None,
            watch: None,
            watched: None,
            next: None,
            failure: None,
            failure_reported: false,
            error_send: None,
            error_sent: false,
        }
    }
    pub fn accepted_work(&self) -> bool {
        self.push.is_some()
            || (self.watch.is_some() && self.watched.is_none())
            || matches!(self.stage, Stage::Apply | Stage::Cache | Stage::Open)
    }
    pub fn phase(&self) -> Phase {
        match self.stage {
            Stage::Signing => Phase::AwaitingSignature,
            Stage::Half => Phase::AdjustmentHalf,
            Stage::Depth => Phase::AdjustmentDepth,
            Stage::Locked => Phase::AdjustmentLocked,
            _ => Phase::AdjustmentWork,
        }
    }
    pub fn flow(&self) -> Option<Flow> {
        Some(match self.stage {
            Stage::Signing => Flow::SigningAdjustment(self.kind, self.peer),
            Stage::Half => Flow::AdjustmentHalf(self.kind),
            Stage::Depth => Flow::AdjustmentDepth(self.kind),
            Stage::Locked => Flow::AdjustmentLocked(self.kind),
            _ => return None,
        })
    }
    fn info(&self) -> &'static str {
        match (self.kind, self.peer) {
            (Kind::Deposit, true) => "deposit_created",
            (Kind::Deposit, false) => "deposit_signed",
            (Kind::Withdraw, true) => "withdraw_created",
            (Kind::Withdraw, false) => "withdraw_signed",
        }
    }
}
fn node_error(e: node::Error) -> Error {
    Error::Adjustment(Box::new(e))
}
fn pool_error(e: worker::Error) -> Error {
    Error::Funding(Box::new(funding::Error::Pool(e)))
}
fn watcher_error(e: watcher::Error) -> Error {
    Error::Funding(Box::new(funding::Error::Watcher(e)))
}
impl Session {
    pub async fn prepare_adjustment(
        &mut self,
        command: node::Command,
        deadline: Instant,
    ) -> Result<Prepared, Error> {
        let options = (&command.options).into();
        self.prepare_adjustment_raw(command.with_options(options), deadline)
            .await
    }
    pub async fn prepare_adjustment_raw(
        &mut self,
        mut command: node::Command<node::RawOptions>,
        deadline: Instant,
    ) -> Result<Prepared, Error> {
        self.check(deadline)?;
        if self.phase() != Phase::Open || command.amount == 0.into() {
            return Err(node_error(node::Error::UnknownRequest));
        }
        if command.account.is_some_and(|account| account != self.me) {
            return Err(node_error(node::Error::ConflictingAccount));
        }
        command.options.default_ttl = self.onchain_ttl();
        let kind = command.kind;
        let request = self
            .parent
            .prepare_channel_adjustment_raw(
                self.genesis,
                node::Input {
                    kind,
                    channel: self.channel,
                    account: self.me,
                    amount: command.amount,
                    metadata: command.metadata,
                    state: self.state(),
                    reserve: self.reserve.clone(),
                    options: command.options,
                    block: command.block,
                },
                self.config.execution,
                deadline,
            )
            .await
            .map_err(node_error)?;
        self.check(deadline)?;
        let action = self
            .established
            .reports
            .replace_unsigned_signing(request.clone(), self.genesis, self.me)
            .map_err(|e| Error::Client(Box::new(e)))?;
        let input = self.input(
            request.updates().to_vec().into(),
            updates::Block::Hash(Hash256(*request.block_hash())),
        );
        self.pending = None;
        self.solo = None;
        self.mutual = None;
        self.adjustment = Some(Pending::new(
            kind,
            false,
            request.clone(),
            input,
            Some(action),
        ));
        Ok(Prepared {
            request,
            calls: Arc::from([]),
            action,
        })
    }
    pub(super) async fn resume_adjustment_preparation(
        &mut self,
        deadline: Instant,
    ) -> Result<Prepared, Error> {
        self.check(deadline)?;
        let p = self.adjustment.as_ref().ok_or(Error::Phase)?;
        if !p.info_reported {
            let info = match p.kind {
                Kind::Deposit => "deposit_created",
                Kind::Withdraw => "withdraw_created",
            };
            self.established
                .reports
                .report("info", client::Payload::Info(info.into()), None, deadline)
                .await
                .map_err(|e| Error::Client(Box::new(e)))?;
            self.adjustment.as_mut().unwrap().info_reported = true;
        }
        let request = self.adjustment.as_ref().unwrap().request.clone();
        let action = self
            .established
            .reports
            .request_signature(
                &self.parent,
                self.genesis,
                self.me,
                request.clone(),
                signing::Source::Signed,
                signing::Mode::Defer,
                deadline,
            )
            .await
            .map_err(|e| Error::Client(Box::new(e)))?;
        self.adjustment.as_mut().unwrap().action = Some(action);
        Ok(Prepared {
            request,
            calls: Arc::from([]),
            action,
        })
    }
    async fn adjustment_auth(
        &mut self,
        signed: Arc<Signed>,
        who: AccountPublicKey,
        both: bool,
        deadline: Instant,
    ) -> Result<(), Error> {
        let keys = if both || authentication_count(&signed) >= 2 {
            ClientSigners::Both([self.other, self.me])
        } else {
            ClientSigners::One(who)
        };
        self.parent
            .verify_channel_client_transaction(
                self.genesis,
                self.channel,
                signed,
                keys,
                false,
                self.config.authentication,
                deadline,
            )
            .await
            .map_err(|e| Error::Authentication(Box::new(e)))?;
        self.check(deadline)
    }
    pub(super) async fn submit_adjustment_signature(
        &mut self,
        tag: signing::Tag,
        signed: Signed,
        deadline: Instant,
    ) -> Result<(), Error> {
        signing::transaction_weight(&signed).map_err(|_| Error::Capacity)?;
        let p = self.adjustment.as_ref().ok_or(Error::Phase)?;
        if tag != p.request.tag {
            return Err(Error::Binding);
        }
        if let Some(old) = &p.signed {
            if old.as_ref() != &signed {
                return Err(Error::AlreadyAccepted);
            }
            return self.resume_adjustment(deadline).await;
        }
        if p.stage != Stage::Signing || p.action.is_none() {
            return Err(Error::Phase);
        }
        core::expected(p.kind, &signed, p.request.signed()).map_err(Error::Validation)?;
        let peer = p.peer;
        let signed = Arc::new(signed);
        self.adjustment_auth(signed.clone(), self.me, peer, deadline)
            .await?;
        let p = self.adjustment.as_mut().unwrap();
        p.signed = Some(signed);
        p.stage = if peer {
            Stage::Watch
        } else {
            Stage::SendCreated
        };
        self.resume_adjustment(deadline).await
    }
    pub(super) async fn receive_adjustment_created(
        &mut self,
        kind: Kind,
        message: &codec::Created<'_>,
        deadline: Instant,
    ) -> Result<(), Error> {
        if self.phase() != Phase::Open {
            return Err(Error::Phase);
        }
        if message.channel_id != self.channel {
            return Err(if kind == Kind::Deposit {
                Error::AdjustmentOuter
            } else {
                Error::ChannelId
            });
        }
        if message.updates.len() > 1024 {
            return Err(Error::Capacity);
        }
        let mut bytes = message.tx.len();
        let mut changes = Vec::with_capacity(message.updates.len());
        for update in &message.updates {
            bytes = bytes
                .checked_add(update.len())
                .filter(|n| *n <= self.config.execution.transaction.rlp.max_input_bytes)
                .ok_or(Error::Capacity)?;
            // Native update deserialization is outside the signed-transaction catch.
            changes.push(
                Update::decode_with_limits(update, self.config.execution.transaction.rlp).map_err(
                    |error| {
                        if matches!(error, ae_tx::Error::UnsupportedVersion) {
                            return Error::AdjustmentException(client::ExitReason::Exception(
                                "function_clause".into(),
                            ));
                        }
                        if let Some(fields) = ae_tx::channels::UpdateFieldMismatch::from_error(
                            &error,
                            update,
                            self.config.execution.transaction.rlp,
                        ) {
                            return Error::AdjustmentException(
                                client::ExitReason::IllegalTemplateOrValues(Arc::new(fields)),
                            );
                        }
                        Error::AdjustmentOuter
                    },
                )?,
            );
        }
        let signed = Arc::new(self.decode(message.tx)?);
        let hash = Hash256(
            message
                .block_hash
                .try_into()
                .map_err(|_| Error::BlockHash)?,
        );
        let input = self.input(changes.into(), updates::Block::Hash(hash));
        self.parent
            .execute_channel_update(
                self.genesis,
                input.clone(),
                updates::Action::CheckAdjustment {
                    kind,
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
        self.adjustment_auth(signed.clone(), self.other, false, deadline)
            .await?;
        let request = signing::Request::new(kind.created_tag(), &signed, &input.updates, hash.0)
            .map_err(|_| Error::Capacity)?;
        self.log_peer(
            client::Direction::Received,
            &match kind {
                Kind::Deposit => codec::Message::DepositCreated(message.clone()),
                Kind::Withdraw => codec::Message::WithdrawCreated(message.clone()),
            },
        )?;
        self.pending = None;
        self.solo = None;
        self.mutual = None;
        self.adjustment = Some(Pending::new(kind, true, request, input, None));
        self.resume_adjustment_preparation(deadline)
            .await
            .map(|_| ())
    }
    pub(super) async fn receive_adjustment_signed(
        &mut self,
        kind: Kind,
        message: &codec::Signed<'_>,
        deadline: Instant,
    ) -> Result<(), Error> {
        if self.phase() != Phase::AdjustmentHalf || self.adjustment.as_ref().unwrap().kind != kind {
            return Err(Error::Phase);
        }
        if message.channel_id != self.channel {
            return Err(if kind == Kind::Deposit {
                Error::AdjustmentOuter
            } else {
                Error::ChannelId
            });
        }
        let signed = Arc::new(self.decode(message.tx)?);
        let p = self.adjustment.as_ref().unwrap();
        core::expected(kind, &signed, p.signed.as_ref().unwrap()).map_err(Error::Validation)?;
        self.adjustment_auth(signed.clone(), self.other, true, deadline)
            .await?;
        self.log_peer(
            client::Direction::Received,
            &match kind {
                Kind::Deposit => codec::Message::DepositSigned(message.clone()),
                Kind::Withdraw => codec::Message::WithdrawSigned(message.clone()),
            },
        )?;
        let p = self.adjustment.as_mut().unwrap();
        p.signed = Some(signed);
        p.stage = Stage::Push;
        self.resume_adjustment(deadline).await
    }
    pub(super) async fn receive_adjustment_error(
        &mut self,
        kind: Kind,
        message: &codec::Rejected<'_>,
        deadline: Instant,
    ) -> Result<(), Error> {
        let p = self.adjustment.as_ref().ok_or(Error::Phase)?;
        let peer = match kind {
            Kind::Deposit => codec::Message::DepositError(message.clone()),
            Kind::Withdraw => codec::Message::WithdrawError(message.clone()),
        };
        if p.stage == Stage::Depth {
            // awaiting_locked handles both error tags before the generic
            // straggler-conflict clause. Only the watched rejection recovers.
            if kind != p.kind || message.error_code != 5.into() {
                return self
                    .established
                    .reports
                    .log_dropped_peer(&peer)
                    .map_err(|e| Error::Client(Box::new(e)));
            }
            if kind == Kind::Deposit {
                self.established.channel.depth_state.clear_watch();
            }
            return self
                .recover_kind(5, false, kind.peer_kind(), deadline)
                .await;
        }
        if kind != p.kind || p.stage != Stage::Half {
            return Err(Error::Phase);
        }
        if message.channel_id != self.channel {
            return self.fail_adjustment("chain_id_mismatch", deadline).await;
        }
        let code = u16::try_from(&message.error_code).map_err(|_| Error::Capacity)?;
        let logged = self
            .established
            .reports
            .prepare_peer(client::Direction::Received, &peer)
            .map_err(|e| Error::Client(Box::new(e)))?;
        self.stage_recovery(code, false, kind.peer_kind(), deadline)?;
        let recovery = self.recovery.as_mut().unwrap();
        recovery.round = message.round.clone();
        recovery.log_tag = None;
        self.established.reports.commit_history(logged);
        self.resume_recovery(deadline).await
    }
    pub(super) async fn receive_adjustment_locked(
        &mut self,
        kind: Kind,
        message: &codec::Data<'_>,
        deadline: Instant,
    ) -> Result<(), Error> {
        let p = self.adjustment.as_ref().ok_or(Error::Phase)?;
        if kind != p.kind || p.stage != Stage::Locked {
            return Err(Error::Phase);
        }
        if message.channel_id != self.channel {
            return self.fail_adjustment("channel_id_mismatch", deadline).await;
        }
        if message.data != p.signed.as_ref().unwrap().hash().0 {
            return self
                .fail_adjustment(
                    match kind {
                        Kind::Deposit => "deposit_tx_hash_mismatch",
                        Kind::Withdraw => "withdraw_tx_hash_mismatch",
                    },
                    deadline,
                )
                .await;
        }
        self.log_peer(
            client::Direction::Received,
            &match kind {
                Kind::Deposit => codec::Message::DepositLocked(message.clone()),
                Kind::Withdraw => codec::Message::WithdrawLocked(message.clone()),
            },
        )?;
        self.adjustment.as_mut().unwrap().stage = Stage::PeerReport;
        self.resume_adjustment(deadline).await
    }
    pub(super) fn begin_adjustment_depth(
        &mut self,
        event: &watcher::Notification,
    ) -> Result<bool, Error> {
        let Some(p) = self
            .adjustment
            .as_mut()
            .filter(|p| p.active && p.stage == Stage::Depth)
        else {
            return Ok(false);
        };
        if let watcher::Notification::MinimumDepth {
            channel,
            transaction: Some(hash),
            tag,
        } = event
            && *channel == self.channel
            && *hash == p.signed.as_ref().unwrap().hash()
            && tag == p.kind.name()
        {
            self.established.channel.depth_state.clear_watch();
            p.stage = Stage::OwnReport;
            return Ok(true);
        }
        Ok(false)
    }
    pub(in crate::channels) fn failed_adjustment_reason(&self) -> Option<&'static str> {
        self.adjustment
            .as_ref()
            .filter(|p| p.stage == Stage::Fail && p.error_sent)
            .and_then(|p| p.failure)
    }
    async fn fail_adjustment(
        &mut self,
        reason: &'static str,
        deadline: Instant,
    ) -> Result<(), Error> {
        // Native close/2 logs once before the resumable error report and peer send.
        self.established
            .reports
            .begin_close_error(reason)
            .map_err(|e| Error::Client(Box::new(e)))?;
        let p = self.adjustment.as_mut().unwrap();
        p.failure = Some(reason);
        p.stage = Stage::Fail;
        self.resume_adjustment(deadline).await
    }
    async fn adjustment_push(
        &mut self,
        deadline: Instant,
    ) -> Result<Result<Submission, worker::Error>, Error> {
        let p = self.adjustment.as_mut().unwrap();
        if let Some(result) = &p.pushed {
            return Ok(result.clone());
        }
        if p.pool.is_none() {
            p.pool = Some(
                self.established
                    .channel
                    .pool()
                    .map_err(|e| Error::Funding(Box::new(e)))?,
            );
        }
        if p.push.is_none() {
            p.push = Some(
                p.pool
                    .as_ref()
                    .unwrap()
                    .push(
                        p.signed.as_ref().unwrap().clone(),
                        ae_mempool::pool::Event::Created,
                        false,
                    )
                    .map_err(pool_error)?,
            );
        }
        let result = timeout_at(deadline, p.push.as_mut().unwrap())
            .await
            .map_err(|_| Error::Timeout)?;
        p.push = None;
        p.pushed = Some(result.clone());
        Ok(result)
    }
    pub(in crate::channels) async fn resume_adjustment(
        &mut self,
        deadline: Instant,
    ) -> Result<(), Error> {
        loop {
            self.check(deadline)?;
            let p = self.adjustment.as_ref().ok_or(Error::Phase)?;
            let stage = p.stage;
            let kind = p.kind;
            match stage {
                Stage::Signing | Stage::Half | Stage::Depth | Stage::Locked => return Ok(()),
                Stage::SendCreated | Stage::SendSigned => {
                    let p = self.adjustment.as_ref().unwrap();
                    let local = p.signed.as_deref().unwrap();
                    let bytes = local.encode();
                    let encoded: Vec<_> = p.input.updates.iter().map(Update::encode).collect();
                    let created = codec::Created {
                        channel_id: &self.channel,
                        block_hash: p.request.block_hash(),
                        tx: &bytes,
                        updates: encoded.iter().map(Vec::as_slice).collect(),
                    };
                    let signed = codec::Signed {
                        channel_id: &self.channel,
                        block_hash: p.request.block_hash(),
                        tx: &bytes,
                    };
                    let message = match (kind, stage) {
                        (Kind::Deposit, Stage::SendCreated) => {
                            codec::Message::DepositCreated(created)
                        }
                        (Kind::Withdraw, Stage::SendCreated) => {
                            codec::Message::WithdrawCreated(created)
                        }
                        (Kind::Deposit, _) => codec::Message::DepositSigned(signed),
                        (Kind::Withdraw, _) => codec::Message::WithdrawSigned(signed),
                    };
                    history::post_signed(
                        &mut self.established,
                        p.request.tag,
                        local,
                        &message,
                        deadline,
                    )?;
                    let p = self.adjustment.as_mut().unwrap();
                    p.stage = if stage == Stage::SendCreated {
                        Stage::Half
                    } else {
                        Stage::Report
                    };
                    if !p.signature_finished {
                        self.established
                            .reports
                            .finish_signing(&p.request)
                            .map_err(|e| Error::Client(Box::new(e)))?;
                        p.signature_finished = true;
                    }
                }
                Stage::Push => match self.adjustment_push(deadline).await? {
                    Ok(_) => self.adjustment.as_mut().unwrap().stage = Stage::Watch,
                    Err(e) if !e.is_operational() => {
                        // try_to_push_to_mempool logs the local rejection before
                        // recovery. Commit it once on leaving the push stage.
                        let logged = self
                            .established
                            .reports
                            .prepare_adjustment_rejection(kind)
                            .map_err(|e| Error::Client(Box::new(e)))?;
                        self.stage_recovery(5, true, kind.peer_kind(), deadline)?;
                        self.established.reports.commit_history(logged);
                        return self.resume_recovery(deadline).await;
                    }
                    Err(e) => return Err(pool_error(e)),
                },
                Stage::Watch => {
                    let p = self.adjustment.as_ref().unwrap();
                    let signed = p.signed.as_ref().unwrap().clone();
                    self.adjustment_watch(&signed, kind.name(), deadline)
                        .await?;
                    self.established.channel.depth_state.set_watch(
                        ae_channels::assume_depth::Watch {
                            tag: if kind == Kind::Deposit {
                                ae_channels::assume_depth::Tag::Deposit
                            } else {
                                ae_channels::assume_depth::Tag::Withdraw
                            },
                            transaction: signed.hash(),
                        },
                    );
                    let p = self.adjustment.as_mut().unwrap();
                    p.stage = if p.peer {
                        Stage::SendSigned
                    } else {
                        Stage::Report
                    };
                }
                Stage::Report => {
                    let p = self.adjustment.as_ref().unwrap();
                    let payload = client::onchain_payload(p.signed.as_ref().unwrap(), p.info())
                        .map_err(|e| Error::Client(Box::new(e)))?;
                    self.established
                        .reports
                        .report_transition("on_chain_tx", payload, deadline)
                        .await
                        .map_err(|e| Error::Client(Box::new(e)))?;
                    self.adjustment.as_mut().unwrap().stage = Stage::Depth;
                }
                Stage::OwnReport | Stage::PeerReport => {
                    let info = match (kind, stage) {
                        (Kind::Deposit, Stage::OwnReport) => "own_deposit_locked",
                        (Kind::Withdraw, Stage::OwnReport) => "own_withdraw_locked",
                        (Kind::Deposit, _) => "deposit_locked",
                        (Kind::Withdraw, _) => "withdraw_locked",
                    };
                    self.established
                        .reports
                        .report_transition("info", client::Payload::Info(info.into()), deadline)
                        .await
                        .map_err(|e| Error::Client(Box::new(e)))?;
                    self.adjustment.as_mut().unwrap().stage = if stage == Stage::OwnReport {
                        Stage::OwnSend
                    } else {
                        Stage::Apply
                    };
                }
                Stage::OwnSend => {
                    let hash = self
                        .adjustment
                        .as_ref()
                        .unwrap()
                        .signed
                        .as_ref()
                        .unwrap()
                        .hash();
                    let data = codec::Data {
                        channel_id: &self.channel,
                        data: &hash.0,
                    };
                    let message = match kind {
                        Kind::Deposit => codec::Message::DepositLocked(data),
                        Kind::Withdraw => codec::Message::WithdrawLocked(data),
                    };
                    history::post(&mut self.established, &message, deadline)?;
                    self.adjustment.as_mut().unwrap().stage = Stage::Locked;
                }
                Stage::Apply => {
                    let p = self.adjustment.as_ref().unwrap();
                    let applied = self
                        .parent
                        .execute_channel_update(
                            self.genesis,
                            p.input.clone(),
                            updates::Action::Apply(p.signed.as_ref().unwrap().clone()),
                            self.config.execution,
                            deadline,
                        )
                        .await
                        .map_err(|e| Error::Execution(Box::new(e)))?;
                    let updates::Outcome::Applied(next) = applied.outcome else {
                        return Err(Error::Phase);
                    };
                    let p = self.adjustment.as_mut().unwrap();
                    p.next = Some(Arc::from(next));
                    p.stage = Stage::Cache;
                }
                Stage::Cache => {
                    let next = self
                        .adjustment
                        .as_ref()
                        .unwrap()
                        .next
                        .as_ref()
                        .unwrap()
                        .clone();
                    self.cache()
                        .replace_state_if_current(
                            self.established
                                .channel
                                .cached_base
                                .clone()
                                .ok_or(Error::Binding)?,
                            next.clone(),
                            cache::Options::new(),
                            deadline,
                        )
                        .await
                        .map_err(Error::Cache)?;
                    self.established.channel.cached_base = Some(next.clone());
                    self.established.channel.replace_ledger(next);
                    self.adjustment.as_mut().unwrap().stage = Stage::Open;
                }
                Stage::Open => {
                    self.established
                        .reports
                        .open(self.established.channel.cache(), deadline)
                        .await
                        .map_err(|e| Error::Client(Box::new(e)))?;
                    self.rejected_transfer = false;
                    self.adjustment = None;
                    return Ok(());
                }
                Stage::Fail => {
                    let reason = p.failure.unwrap();
                    if !p.failure_reported {
                        self.established
                            .reports
                            .report(
                                "error",
                                client::Payload::Info(reason.into()),
                                None,
                                deadline,
                            )
                            .await
                            .map_err(|e| Error::Client(Box::new(e)))?;
                        self.adjustment.as_mut().unwrap().failure_reported = true;
                    }
                    self.adjustment_error_send(reason, deadline).await?;
                    return Err(Error::AdjustmentFatal);
                }
            }
        }
    }
}
pub(in crate::channels) fn semantic(e: &Error) -> bool {
    if let Error::Execution(e) = e {
        return match e.as_ref() {
            updates::Error::Validation(_) => true,
            updates::Error::Pin(e) => !e.is_operational(),
            updates::Error::Execution(e) => matches!(
                e,
                execution::Error::Execution(
                    ae_chain::channel::execution::Error::Rejected(_)
                        | ae_chain::channel::execution::Error::State(_)
                        | ae_chain::channel::execution::Error::NativeException
                )
            ),
            _ => false,
        };
    }
    if matches!(e,Error::Client(e) if matches!(e.as_ref(),client::Error::Signing(signing::Error::ClientDisconnected)))
    {
        return true;
    }
    super::mutual::semantic(e)
}

impl Session {
    async fn adjustment_watch(
        &mut self,
        signed: &Signed,
        tag: &str,
        deadline: Instant,
    ) -> Result<(), Error> {
        if let Some(result) = &self.adjustment.as_ref().unwrap().watched {
            return result.clone().map_err(watcher_error);
        }
        if self.adjustment.as_ref().unwrap().depth.is_none() {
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
                if self.adjustment.as_ref().unwrap().price.is_none() {
                    let price = self
                        .established
                        .channel
                        .pool()
                        .map_err(|e| Error::Funding(Box::new(e)))?
                        .bounded_miner_gas_price(4096)
                        .map_err(|e| Error::Funding(Box::new(funding::Error::Pool(e))))?;
                    self.adjustment.as_mut().unwrap().price = Some(price);
                }
                let result = tokio::time::timeout_at(
                    deadline,
                    self.adjustment.as_mut().unwrap().price.as_mut().unwrap(),
                )
                .await
                .map_err(|_| Error::Timeout)?;
                self.adjustment.as_mut().unwrap().price = None;
                result
                    .map_err(|e| Error::Funding(Box::new(funding::Error::Pool(e))))?
                    .value
            };
            self.adjustment.as_mut().unwrap().depth = Some(
                depth::minimum(&depth, signed.transaction().view().fee(), &price)
                    .map_err(|e| Error::Funding(Box::new(funding::Error::Depth(e))))?,
            );
        }
        self.check(deadline)?;
        if self.adjustment.as_ref().unwrap().watch.is_none() {
            let request = watcher::Request::Transaction {
                transaction: signed.hash(),
                minimum_depth: self
                    .adjustment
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
            self.adjustment.as_mut().unwrap().watch = Some(ticket);
        }
        let result = self
            .adjustment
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
        self.adjustment.as_mut().unwrap().watched = Some(result.clone());
        result.map_err(watcher_error)?;
        self.check(deadline)
    }
    async fn adjustment_error_send(
        &mut self,
        reason: &str,
        deadline: Instant,
    ) -> Result<(), Error> {
        if self.adjustment.as_ref().unwrap().error_sent {
            return Ok(());
        }
        if self.adjustment.as_ref().unwrap().error_send.is_none() {
            match self.established.channel.try_send(
                &codec::Message::Error(codec::Data {
                    channel_id: &self.channel,
                    data: reason.as_bytes(),
                }),
                deadline,
            ) {
                Ok(Some(ticket)) => {
                    self.adjustment.as_mut().unwrap().error_send = Some(Box::pin(ticket.wait()))
                }
                // Native close catches failure to send the generic error.
                Ok(None) | Err(_) => {
                    self.adjustment.as_mut().unwrap().error_sent = true;
                    return Ok(());
                }
            }
        }
        let _ = tokio::time::timeout_at(
            deadline,
            self.adjustment
                .as_mut()
                .unwrap()
                .error_send
                .as_mut()
                .unwrap(),
        )
        .await
        .map_err(|_| Error::Timeout)?;
        self.adjustment.as_mut().unwrap().error_send = None;
        self.adjustment.as_mut().unwrap().error_sent = true;
        Ok(())
    }
}
