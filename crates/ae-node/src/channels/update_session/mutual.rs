use super::*;
use crate::channels::mutual as node;
use ae_chain::channel::authentication::ClientSigners;
use ae_channels::{
    mutual as core,
    updates::flow::{PeerKind, State as Flow},
};
use ae_execution::channels::authentication::authentication_count;
use ae_mempool::pool::Location;
use ae_storage::pool::{Submission, worker};
use tokio::time::timeout_at;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Stage {
    Signing,
    Send,
    AwaitAck,
    Submit,
    Report,
    Closed,
    ErrorLocation,
    ErrorCheck,
    ErrorAuth,
    ErrorSubmit,
    ErrorReport,
}
struct PeerError {
    channel: [u8; 32],
    round: Unsigned,
    code: u16,
    restore: Stage,
    notice: Option<&'static str>,
    open: bool,
    reported: bool,
}
impl PeerError {
    fn round_number(&self) -> num_bigint::BigInt {
        num_bigint::BigInt::from_bytes_be(num_bigint::Sign::Plus, self.round.as_bytes())
    }
}
pub(super) struct Pending {
    pub active: bool,
    after_adjustment_lock: bool,
    pub request: Arc<signing::Request>,
    pub action: Option<signing::Action>,
    stage: Stage,
    signed: Option<Arc<Signed>>,
    sent: bool,
    signature_finished: bool,
    info_reported: bool,
    onchain_reported: bool,
    pool: Option<worker::Client>,
    push: Option<worker::Ticket<Submission>>,
    pushed: Option<Result<Submission, worker::Error>>,
    error: Option<PeerError>,
}
impl Pending {
    fn new(request: Arc<signing::Request>, action: Option<signing::Action>) -> Self {
        Self {
            active: true,
            after_adjustment_lock: false,
            info_reported: request.tag == signing::Tag::Shutdown,
            request,
            action,
            stage: Stage::Signing,
            signed: None,
            sent: false,
            signature_finished: false,
            onchain_reported: false,
            pool: None,
            push: None,
            pushed: None,
            error: None,
        }
    }
    pub fn accepted_work(&self) -> bool {
        self.push.is_some()
    }
    pub fn phase(&self) -> Phase {
        match self.stage {
            Stage::Signing => Phase::AwaitingSignature,
            Stage::AwaitAck => Phase::MutualClosing,
            Stage::Closed => Phase::MutualClosed,
            _ => Phase::MutualWork,
        }
    }
    pub fn flow(&self) -> Option<Flow> {
        match self.stage {
            Stage::Signing => Some(if self.request.tag == signing::Tag::Shutdown {
                Flow::SigningShutdown
            } else {
                Flow::SigningShutdownAck
            }),
            Stage::AwaitAck => Some(Flow::MutualClosing),
            Stage::Closed => Some(Flow::MutualClosed),
            _ => None,
        }
    }
}
fn error(e: node::Error) -> Error {
    Error::Mutual(Box::new(e))
}
fn pool_error(e: worker::Error) -> Error {
    Error::Funding(Box::new(funding::Error::Pool(e)))
}
impl Session {
    fn mutual_keys(&self, signed: &Signed, who: AccountPublicKey, both: bool) -> ClientSigners {
        if both || authentication_count(signed) >= 2 {
            ClientSigners::Both([self.other, self.me])
        } else {
            ClientSigners::One(who)
        }
    }
    async fn mutual_auth(
        &mut self,
        signed: Arc<Signed>,
        who: AccountPublicKey,
        both: bool,
        deadline: Instant,
    ) -> Result<(), Error> {
        let keys = self.mutual_keys(&signed, who, both);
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
    async fn mutual_check(
        &mut self,
        signed: Arc<Signed>,
        block: Hash256,
        deadline: Instant,
    ) -> Result<(), Error> {
        self.parent
            .check_channel_mutual_close(
                self.genesis,
                node::Check {
                    channel: self.channel,
                    signed,
                    state: self.state(),
                    block,
                    bounds: pin::Bounds {
                        not_newer_than: self.config.pin.not_newer_than.clone(),
                        not_older_than: self.config.pin.not_older_than.clone(),
                    },
                },
                deadline,
            )
            .await
            .map_err(error)
    }
    pub async fn prepare_mutual_close(
        &mut self,
        options: core::Options,
        block: updates::Block,
        deadline: Instant,
    ) -> Result<Prepared, Error> {
        self.prepare_mutual_close_raw((&options).into(), block, deadline)
            .await
    }
    pub async fn prepare_mutual_close_raw(
        &mut self,
        mut options: core::RawOptions,
        block: updates::Block,
        deadline: Instant,
    ) -> Result<Prepared, Error> {
        self.check(deadline)?;
        if !matches!(self.phase(), Phase::Open | Phase::Closing) {
            return Err(Error::Phase);
        }
        let closing = self.phase() == Phase::Closing;
        if closing
            && self
                .parent
                .mutual_protocol(self.genesis, deadline)
                .await
                .map_err(error)?
                < ae_protocol::Protocol::Lima
        {
            return Err(error(node::Error::UnknownRequest));
        }
        options.default_ttl = self.onchain_ttl();
        let request = self
            .parent
            .prepare_channel_mutual_close_raw(
                self.genesis,
                node::Input {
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
            .await
            // In channel_closing the original handler matches {ok, ...}
            // before replying. A failed fee split is caught as a badmatch,
            // distinct from the ordinary insufficient_balance reply in open.
            .map_err(|e| match e {
                node::Error::Prepare(core::Error::InsufficientBalance) if closing => {
                    Error::ClosingInsufficientBalance
                }
                other => error(other),
            })?;
        self.check(deadline)?;
        let action = self
            .established
            .reports
            .replace_unsigned_signing(request.clone(), self.genesis, self.me)
            .map_err(|e| Error::Client(Box::new(e)))?;
        self.supersede_update();
        self.solo = None;
        self.adjustment = None;
        self.mutual = Some(Pending::new(request.clone(), Some(action)));
        Ok(Prepared {
            request,
            calls: Arc::from([]),
            action,
        })
    }
    pub(super) async fn resume_mutual_preparation(
        &mut self,
        deadline: Instant,
    ) -> Result<Prepared, Error> {
        self.check(deadline)?;
        let p = self.mutual.as_ref().ok_or(Error::Phase)?;
        if !p.info_reported {
            self.established
                .reports
                .report_transition("info", client::Payload::Info("shutdown".into()), deadline)
                .await
                .map_err(|e| Error::Client(Box::new(e)))?;
            self.mutual.as_mut().unwrap().info_reported = true;
        }
        let request = self.mutual.as_ref().unwrap().request.clone();
        let action = match self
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
        {
            Ok(action) => action,
            Err(error) => {
                // aesc_fsm:shutdown_msg_received keeps the data from before
                // the signature request if the client cannot co-sign.
                if matches!(
                    &error,
                    client::Error::Signing(signing::Error::ClientDisconnected)
                ) {
                    if self.mutual.as_ref().unwrap().after_adjustment_lock {
                        self.adjustment.as_mut().ok_or(Error::Phase)?.active = true;
                    }
                    self.mutual = None;
                }
                return Err(Error::Client(Box::new(error)));
            }
        };
        // Only an accepted co-signing request supersedes an update that
        // was interrupted by a solo close. A disconnected client keeps it.
        self.supersede_update();
        self.solo = None;
        self.adjustment = None;
        self.mutual.as_mut().unwrap().action = Some(action);
        Ok(Prepared {
            request,
            calls: Arc::from([]),
            action,
        })
    }
    pub(super) async fn submit_mutual_signature(
        &mut self,
        tag: signing::Tag,
        signed: Signed,
        deadline: Instant,
    ) -> Result<(), Error> {
        signing::transaction_weight(&signed).map_err(|_| Error::Capacity)?;
        let p = self.mutual.as_ref().ok_or(Error::Phase)?;
        if tag != p.request.tag {
            return Err(Error::Binding);
        }
        if let Some(accepted) = &p.signed {
            if accepted.as_ref() != &signed {
                return Err(Error::AlreadyAccepted);
            }
            return self.resume_mutual(deadline).await;
        }
        if p.stage != Stage::Signing || p.action.is_none() {
            return Err(Error::Phase);
        }
        core::expected(&signed, self.channel).map_err(Error::Validation)?;
        let signed = Arc::new(signed);
        self.mutual_auth(
            signed.clone(),
            self.me,
            tag == signing::Tag::ShutdownAck,
            deadline,
        )
        .await?;
        let p = self.mutual.as_mut().unwrap();
        p.signed = Some(signed);
        p.stage = Stage::Send;
        self.resume_mutual(deadline).await
    }
    // shutdown_msg_received preserves ongoing_update from either a rejected
    // transfer in Open or an outstanding peer lock. Only races and timeouts
    // use the active policy. The requested signature remains shutdown_ack.
    pub(in crate::channels) fn update_policy(&self, state: Flow) -> Flow {
        if state == Flow::SigningShutdownAck
            && (self.rejected_transfer
                || self
                    .mutual
                    .as_ref()
                    .is_some_and(|p| p.after_adjustment_lock))
        {
            Flow::SigningShutdown
        } else {
            state
        }
    }

    pub(super) async fn receive_shutdown(
        &mut self,
        message: &codec::Signed<'_>,
        deadline: Instant,
    ) -> Result<(), Error> {
        let closing = self.phase() == Phase::Closing;
        if !matches!(
            self.phase(),
            Phase::Open | Phase::Closing | Phase::AdjustmentLocked
        ) {
            return Err(Error::Phase);
        }
        if message.channel_id != self.channel {
            return Err(error(node::Error::OuterChannel));
        }
        // Native closing evaluates validation too, but has no observable send or
        // state change before Lima. All acceptance still requires the gate.
        if closing
            && self
                .parent
                .mutual_protocol(self.genesis, deadline)
                .await
                .map_err(error)?
                < ae_protocol::Protocol::Lima
        {
            return Ok(());
        }
        let signed = Arc::new(self.decode(message.tx).map_err(|e| {
            if matches!(e, Error::Transaction(_)) {
                error(node::Error::InvalidShutdown)
            } else {
                e
            }
        })?);
        let view = ae_channels::unilateral::flow::inner(&signed);
        if view.layer().is_some() {
            return Err(error(node::Error::InvalidShutdown));
        }
        let ae_tx::TransactionLeaf::Channel(tx) = signed.transaction().leaf() else {
            return Err(error(node::Error::InvalidShutdown));
        };
        let ae_tx::channels::Operation::CloseMutual { from, .. } = tx.operation() else {
            return Err(error(node::Error::InvalidShutdown));
        };
        if from.tag != ae_types::IdTag::Account || from.value != self.other.0 {
            return Err(error(node::Error::InvalidShutdown));
        }
        // Reconstruct before checking the peer pin/signatures, using only the
        // copied fee/nonce/origin and the receiving session's default TTL.
        let fake = self
            .parent
            .prepare_channel_mutual_close_raw(
                self.genesis,
                node::Input {
                    channel: self.channel,
                    account: self.other,
                    participants: self.participants(),
                    state: self.state(),
                    options: core::RawOptions {
                        pricing: ae_channels::funding::RawOptions {
                            nonce: Some(num_bigint::BigInt::from_bytes_be(
                                num_bigint::Sign::Plus,
                                tx.nonce().as_bytes(),
                            )),
                            fee: Some(num_bigint::BigInt::from_bytes_be(
                                num_bigint::Sign::Plus,
                                tx.fee().as_bytes(),
                            )),
                            gas_price: None,
                        },
                        ttl: None,
                        default_ttl: self.onchain_ttl(),
                    },
                    block: updates::Block::Policy(self.config.pin.clone()),
                },
                Default::default(),
                deadline,
            )
            .await
            .map_err(error)?;
        let block = Hash256(
            message
                .block_hash
                .try_into()
                .map_err(|_| Error::BlockHash)?,
        );
        self.mutual_check(signed.clone(), block, deadline).await?;
        self.mutual_auth(signed.clone(), self.other, false, deadline)
            .await?;
        if !core::same_proposal(&signed, fake.signed()) {
            return Err(error(node::Error::Proposal));
        }
        let request = signing::Request::new(signing::Tag::ShutdownAck, &signed, &[], block.0)
            .map_err(|_| Error::Capacity)?;
        self.log_peer(
            client::Direction::Received,
            &codec::Message::Shutdown(message.clone()),
        )?;
        let after_adjustment_lock = self.phase() == Phase::AdjustmentLocked;
        // Suspend the lock across preparation retries. Only a staged
        // or automatic signing action replaces the unfinished adjustment.
        if let Some(locked) = self.adjustment.as_mut() {
            locked.active = false;
        }
        self.mutual = Some(Pending {
            after_adjustment_lock,
            ..Pending::new(request, None)
        });
        match self.resume_mutual_preparation(deadline).await {
            Err(Error::Client(e))
                if matches!(
                    e.as_ref(),
                    client::Error::Signing(signing::Error::ClientDisconnected)
                ) =>
            {
                Ok(())
            }
            result => result.map(|_| ()),
        }
    }
    pub(super) async fn receive_shutdown_ack(
        &mut self,
        message: &codec::Signed<'_>,
        deadline: Instant,
    ) -> Result<(), Error> {
        if self.phase() != Phase::MutualClosing {
            return Err(Error::Phase);
        }
        // Native co-authenticated acknowledgements ignore the outer channel and
        // block pin. The transaction channel remains checked against the request.
        let signed = Arc::new(self.decode(message.tx)?);
        core::expected(&signed, self.channel).map_err(Error::Validation)?;
        self.mutual_auth(signed.clone(), self.other, true, deadline)
            .await?;
        self.log_peer(
            client::Direction::Received,
            &codec::Message::ShutdownAck(message.clone()),
        )?;
        let p = self.mutual.as_mut().unwrap();
        p.signed = Some(signed);
        p.stage = Stage::Submit;
        self.resume_mutual(deadline).await
    }
    pub(super) async fn receive_shutdown_error(
        &mut self,
        message: &codec::Rejected<'_>,
        deadline: Instant,
    ) -> Result<(), Error> {
        let phase = self.phase();
        if !matches!(phase, Phase::MutualClosing | Phase::MutualClosed) {
            return Err(Error::Phase);
        }
        let code = u16::try_from(&message.error_code).map_err(|_| Error::Capacity)?;
        if phase == Phase::MutualClosing && code == 5 {
            // Native mutual_closing uses DEP_SIGNED for this local recovery
            // history entry. No rejection is sent back to the peer.
            return self
                .recover_kind(5, false, PeerKind::Deposit, deadline)
                .await;
        }
        let (sign, bytes) = message.round.to_bytes_be();
        if sign == num_bigint::Sign::Minus {
            return Err(Error::Capacity);
        }
        let round = Unsigned::from_field_bytes(&bytes).map_err(|_| Error::Capacity)?;
        let channel = message
            .channel_id
            .try_into()
            .map_err(|_| Error::ChannelId)?;
        let p = self.mutual.as_mut().unwrap();
        p.error = Some(PeerError {
            channel,
            round,
            code,
            restore: p.stage,
            notice: None,
            open: false,
            reported: false,
        });
        p.stage = Stage::ErrorLocation;
        self.resume_mutual(deadline).await
    }
    async fn mutual_push(
        &mut self,
        deadline: Instant,
    ) -> Result<Result<Submission, worker::Error>, Error> {
        let p = self.mutual.as_mut().unwrap();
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
    fn log_shutdown_error(&mut self) -> Result<(), Error> {
        let e = self.mutual.as_ref().unwrap().error.as_ref().unwrap();
        let channel = e.channel;
        let message = codec::Message::ShutdownError(codec::Rejected {
            channel_id: &channel,
            round: e.round_number(),
            error_code: e.code.into(),
        });
        self.log_peer(client::Direction::Received, &message)
    }
    fn mutual_error_report(&mut self, open: bool, notice: Option<&'static str>) {
        let p = self.mutual.as_mut().unwrap();
        let e = p.error.as_mut().unwrap();
        e.open = open;
        e.notice = notice;
        p.stage = Stage::ErrorReport;
    }
    pub(in crate::channels) async fn mutual_timeout_closing(
        &mut self,
        clear: bool,
        deadline: Instant,
    ) -> Result<(), Error> {
        if clear {
            self.established.reports.abort_signing();
            self.mutual = None;
        } else if let Some(p) = &mut self.mutual {
            p.active = false;
        }
        self.enter_lifecycle(true, deadline).await
    }
    pub(in crate::channels) async fn resume_mutual(
        &mut self,
        deadline: Instant,
    ) -> Result<(), Error> {
        loop {
            self.check(deadline)?;
            let p = self.mutual.as_ref().ok_or(Error::Phase)?;
            let stage = p.stage;
            let signed = p.signed.clone();
            match stage {
                Stage::Signing | Stage::AwaitAck | Stage::Closed => return Ok(()),
                Stage::Send => {
                    let p = self.mutual.as_mut().unwrap();
                    if !p.sent {
                        let bytes = p.signed.as_ref().unwrap().encode();
                        let m = codec::Signed {
                            channel_id: &self.channel,
                            block_hash: p.request.block_hash(),
                            tx: &bytes,
                        };
                        let m = if p.request.tag == signing::Tag::Shutdown {
                            codec::Message::Shutdown(m)
                        } else {
                            codec::Message::ShutdownAck(m)
                        };
                        history::post_signed(
                            &mut self.established,
                            p.request.tag,
                            p.signed.as_deref().unwrap(),
                            &m,
                            deadline,
                        )?;
                        p.sent = true;
                    }
                    if !p.signature_finished {
                        self.established
                            .reports
                            .finish_signing(&p.request)
                            .map_err(|e| Error::Client(Box::new(e)))?;
                        p.signature_finished = true;
                    }
                    p.stage = if p.request.tag == signing::Tag::Shutdown {
                        Stage::AwaitAck
                    } else {
                        Stage::Report
                    };
                }
                Stage::Submit => match self.mutual_push(deadline).await? {
                    Ok(_) => self.mutual.as_mut().unwrap().stage = Stage::Report,
                    Err(e) if !e.is_operational() => {
                        let logged = self
                            .established
                            .reports
                            .prepare_pool_rejection("shutdown_error")
                            .map_err(|e| Error::Client(Box::new(e)))?;
                        self.stage_recovery(5, true, PeerKind::Shutdown, deadline)?;
                        self.established.reports.commit_history(logged);
                        return self.resume_recovery(deadline).await;
                    }
                    Err(e) => return Err(pool_error(e)),
                },
                Stage::Report => {
                    let signed = signed.unwrap();
                    if !self.mutual.as_ref().unwrap().onchain_reported {
                        self.established
                            .reports
                            .report_transition(
                                "on_chain_tx",
                                client::Payload::OnChain {
                                    transaction: signed.encode().into(),
                                    transaction_type: "channel_close_mutual_tx".into(),
                                    info: "close_mutual".into(),
                                },
                                deadline,
                            )
                            .await
                            .map_err(|e| Error::Client(Box::new(e)))?;
                        self.mutual.as_mut().unwrap().onchain_reported = true;
                    }
                    self.enter_lifecycle(true, deadline).await?;
                    let p = self.mutual.as_mut().unwrap();
                    p.active = true;
                    p.stage = Stage::Closed;
                }
                Stage::ErrorLocation => {
                    if self
                        .mutual
                        .as_ref()
                        .unwrap()
                        .error
                        .as_ref()
                        .unwrap()
                        .channel
                        != self.channel
                    {
                        self.mutual_error_report(false, Some("chain_id_mismatch"));
                        continue;
                    }
                    match self
                        .parent
                        .mutual_transaction_location(self.genesis, signed.unwrap().hash(), deadline)
                        .await
                        .map_err(error)?
                    {
                        Location::Block(_) | Location::Pool => {
                            self.mutual_error_report(false, Some("tx_already_on_chain"))
                        }
                        Location::Unknown => {
                            self.mutual.as_mut().unwrap().stage = Stage::ErrorCheck
                        }
                        Location::Deleted => {
                            // check_shutdown_err_msg accepts a known rejection via
                            // check_op_error_msg. Clear any imported half-signed
                            // update only when the receipt can also be retained.
                            let mut fallback = self.state();
                            if fallback.latest_half_signed().is_ok() {
                                Arc::make_mut(&mut fallback)
                                    .fallback_to_stable()
                                    .map_err(|_| Error::Phase)?;
                            }
                            self.log_shutdown_error()?;
                            self.established.channel.replace_ledger(fallback);
                            self.mutual_error_report(true, None);
                        }
                    }
                }
                Stage::ErrorCheck => {
                    let block = Hash256(*self.mutual.as_ref().unwrap().request.block_hash());
                    match self.mutual_check(signed.unwrap(), block, deadline).await {
                        Ok(()) => self.mutual.as_mut().unwrap().stage = Stage::ErrorAuth,
                        Err(e) if semantic(&e) => self.mutual_error_report(true, None),
                        Err(e) => return Err(e),
                    }
                }
                Stage::ErrorAuth => match self
                    .mutual_auth(signed.unwrap(), self.other, true, deadline)
                    .await
                {
                    Ok(()) => {
                        let p = self.mutual.as_mut().unwrap();
                        p.push = None;
                        p.pushed = None;
                        p.stage = Stage::ErrorSubmit;
                    }
                    Err(e) if semantic(&e) => self.mutual_error_report(true, None),
                    Err(e) => return Err(e),
                },
                Stage::ErrorSubmit => match self.mutual_push(deadline).await? {
                    Ok(_) => {
                        self.log_shutdown_error()?;
                        let p = self.mutual.as_mut().unwrap();
                        p.stage = p.error.take().unwrap().restore;
                    }
                    Err(e) if !e.is_operational() => self.mutual_error_report(true, None),
                    Err(e) => return Err(pool_error(e)),
                },
                Stage::ErrorReport => {
                    let e = self.mutual.as_ref().unwrap().error.as_ref().unwrap();
                    if !e.reported {
                        self.established
                            .reports
                            .report_transition_with_notice(
                                "conflict",
                                client::Payload::Conflict {
                                    channel: e.channel,
                                    round: e.round_number(),
                                    code: e.code,
                                },
                                e.notice.map(Into::into),
                                deadline,
                            )
                            .await
                            .map_err(|e| Error::Client(Box::new(e)))?;
                        self.mutual
                            .as_mut()
                            .unwrap()
                            .error
                            .as_mut()
                            .unwrap()
                            .reported = true;
                    }
                    let open = self.mutual.as_ref().unwrap().error.as_ref().unwrap().open;
                    if open {
                        self.enter_lifecycle(false, deadline).await?;
                        self.mutual = None;
                    } else {
                        // Ignored peer errors retain the notice first. The
                        // reported flag prevents duplicates when resuming.
                        self.log_shutdown_error()?;
                        let p = self.mutual.as_mut().unwrap();
                        p.stage = p.error.take().unwrap().restore;
                    }
                    return Ok(());
                }
            }
        }
    }
}
pub(in crate::channels) fn semantic(e: &Error) -> bool {
    match e {
        Error::ChannelId | Error::BlockHash | Error::Validation(_) | Error::Transaction(_) => true,
        Error::Mutual(e) => match e.as_ref() {
            node::Error::Pin(e) => !e.is_operational(),
            node::Error::Validation(_) | node::Error::InvalidShutdown | node::Error::Proposal => {
                true
            }
            node::Error::Prepare(
                core::Error::Arithmetic
                | core::Error::InsufficientBalance
                | core::Error::AccountUnavailable
                | core::Error::Funding(
                    ae_channels::funding::Error::TooLowFee
                    | ae_channels::funding::Error::CouldNotComputeFee,
                ),
            ) => true,
            _ => false,
        },
        Error::Authentication(e) => {
            matches!(e.as_ref(),authentication::Error::Verification(e) if !e.is_operational())
        }
        _ => false,
    }
}
