// Owned open-channel update rounds. The enclosing lifecycle dispatcher retains
// unrelated peer/chain events and supplies API replies before signature delivery.
use super::{
    authentication, cache, client, execution, funding, funding_service::Established, updates, watch,
};
use crate::runtime;
use ae_chain::channel::{authentication::UpdateSigners, pin};
use ae_channels::{
    codec,
    funding::{exchange::Phase as FundingPhase, pin::Policy},
    noise::{Role, session},
    signing, updates as checks,
};
use ae_execution::channels::state::{Signed, State};
use ae_tx::{SignedTransaction, channels::Update};
use ae_types::{AccountPublicKey, Hash256, Unsigned};
use std::sync::{Arc, Weak};
use tokio::time::Instant;

#[derive(Debug)]
pub enum Error {
    Phase,
    Binding,
    Capacity,
    Timeout,
    Configuration,
    ChannelId,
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
}
#[derive(Clone, Default)]
pub struct Config {
    pub pin: Policy,
    pub authentication: authentication::Limits,
    pub execution: execution::Limits,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    Open,
    AwaitingSignature,
    AwaitingAck,
    Committing,
    Recovering,
}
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
    signature_finished: bool,
}
struct Recovery {
    code: u16,
    round: Unsigned,
    respond: bool,
    sent: bool,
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
    pending: Option<Pending>,
    recovery: Option<Recovery>,
}
impl Established {
    pub fn updates(self, parent: &runtime::Handle, mut config: Config) -> Result<Session, Error> {
        if self.funding.exchange().phase() != FundingPhase::Open {
            return Err(Error::Phase);
        }
        if !self.funding.belongs_to(parent) {
            return Err(Error::Binding);
        }
        execution::weight(config.execution).map_err(|_| Error::Configuration)?;
        config
            .authentication
            .weight()
            .map_err(|_| Error::Configuration)?;
        config.pin = config.pin.normalize().map_err(|_| Error::Capacity)?;
        let opening = self.funding.exchange().opening();
        let genesis = *opening.negotiation().chain_hash();
        if genesis != parent.information.channel_watches.identity.genesis.0 {
            return Err(Error::Binding);
        }
        let channel = self.funding.exchange().channel().ok_or(Error::Binding)?;
        let terms = opening.negotiation().terms();
        let (me, other) = match opening.role() {
            Role::Initiator => (terms.initiator, terms.responder),
            Role::Responder => (terms.responder, terms.initiator),
        };
        let reserve = terms.channel_reserve.clone();
        let owner = self.funding.cache().ok_or(Error::Binding)?;
        if owner.id()
            != (cache::Id {
                channel,
                account: AccountPublicKey(me),
            })
        {
            return Err(Error::Binding);
        }
        owner.observe().check().map_err(Error::Cache)?;
        let parent = parent.clone().without_http();
        let importer = Arc::downgrade(
            &parent
                .importer()
                .ok_or(Error::Node(watch::Error::Unavailable))?,
        );
        watch::live(&parent, &importer).map_err(Error::Node)?;
        Ok(Session {
            parent,
            importer,
            established: self,
            config,
            genesis,
            channel,
            me: AccountPublicKey(me),
            other: AccountPublicKey(other),
            reserve,
            pending: None,
            recovery: None,
        })
    }
}
impl Session {
    pub fn phase(&self) -> Phase {
        if self.recovery.is_some() {
            return Phase::Recovering;
        }
        match &self.pending {
            None => Phase::Open,
            Some(p) if p.accepted.is_some() => Phase::Committing,
            Some(p) if p.half.is_some() => Phase::AwaitingAck,
            Some(_) => Phase::AwaitingSignature,
        }
    }
    pub fn state(&self) -> Arc<State> {
        self.established
            .funding
            .exchange()
            .opening()
            .negotiation()
            .ledger_snapshot()
    }
    pub fn cache(&self) -> &cache::Lease {
        self.established.funding.cache().expect("open cache")
    }
    pub fn reports(&mut self) -> &mut client::Session {
        &mut self.established.reports
    }
    pub fn request(&self) -> Option<&Arc<signing::Request>> {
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
    fn input(&self, updates: Arc<[Update]>, block: updates::Block) -> updates::Input {
        updates::Input {
            state: self.state(),
            updates,
            block,
            channel: self.channel,
            reserve: self.reserve.clone(),
        }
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
        let mut input = self.input(updates, block);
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
            .map_err(|e| Error::Execution(Box::new(e)))?;
        let updates::Outcome::Prepared { signed, calls } = result.outcome else {
            return Err(Error::Phase);
        };
        let hash = match input.block {
            updates::Block::Hash(hash) => hash,
            updates::Block::Policy(_) => result.block,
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
            signature_finished: false,
        });
        self.resume_preparation(deadline).await
    }
    pub async fn resume_preparation(&mut self, deadline: Instant) -> Result<Prepared, Error> {
        self.check(deadline)?;
        if self.phase() != Phase::AwaitingSignature {
            return Err(Error::Phase);
        }
        let p = self.pending.as_ref().unwrap();
        if !p.info_reported {
            self.established
                .reports
                .report(
                    "info",
                    client::Payload::Info("update".into()),
                    None,
                    deadline,
                )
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
            .map_err(|e| Error::Client(Box::new(e)))?;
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
            self.established
                .funding
                .exchange()
                .opening()
                .sender()
                .post(&message, deadline)
                .map_err(Error::Peer)?;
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
                .funding
                .exchange()
                .opening()
                .sender()
                .generation()
        {
            return Err(Error::Binding);
        }
        match frame.message().map_err(Error::Codec)? {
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
        self.pending.as_mut().unwrap().accepted = Some(signed);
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
            self.established
                .funding
                .exchange()
                .opening()
                .sender()
                .post(
                    &codec::Message::UpdateAck(codec::Data {
                        channel_id: &self.channel,
                        data: &bytes,
                    }),
                    deadline,
                )
                .map_err(Error::Peer)?;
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
            self.pending.as_mut().unwrap().next = Some(Arc::from(state));
        }
        self.check(deadline)?;
        let p = self.pending.as_ref().unwrap();
        let next = p.next.as_ref().unwrap().clone();
        self.cache()
            .replace_state_if_current(
                p.input.state.clone(),
                next.clone(),
                cache::Options::new(),
                deadline,
            )
            .await
            .map_err(Error::Cache)?;
        self.established
            .funding
            .exchange_mut()
            .replace_open_ledger(next)
            .map_err(|_| Error::Phase)?;
        self.established
            .reports
            .open(self.established.funding.cache().unwrap(), deadline)
            .await
            .map_err(|e| Error::Client(Box::new(e)))?;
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
        self.check(deadline)?;
        if self.phase() == Phase::Committing {
            return Err(Error::AlreadyAccepted);
        }
        if let Some(recovery) = &self.recovery {
            if recovery.code != code || recovery.respond != respond {
                return Err(Error::Binding);
            }
        } else {
            let round = self.state().latest_signed().map_err(|_| Error::Phase)?.0;
            self.pending = None;
            self.established.reports.abort_signing();
            self.recovery = Some(Recovery {
                code,
                round,
                respond,
                sent: false,
            });
        }
        self.resume_recovery(deadline).await
    }
    pub async fn resume_recovery(&mut self, deadline: Instant) -> Result<(), Error> {
        self.check(deadline)?;
        let r = self.recovery.as_mut().ok_or(Error::Phase)?;
        if r.respond && !r.sent {
            let round =
                num_bigint::BigInt::from_bytes_be(num_bigint::Sign::Plus, r.round.as_bytes());
            self.established
                .funding
                .exchange()
                .opening()
                .sender()
                .post(
                    &codec::Message::UpdateError(codec::Rejected {
                        channel_id: &self.channel,
                        round,
                        error_code: r.code.into(),
                    }),
                    deadline,
                )
                .map_err(Error::Peer)?;
            r.sent = true;
        }
        self.established
            .reports
            .report(
                "conflict",
                client::Payload::Conflict {
                    channel: self.channel,
                    round: r.round.clone(),
                    code: r.code,
                },
                None,
                deadline,
            )
            .await
            .map_err(|e| Error::Client(Box::new(e)))?;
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
        let round = self.state().latest_signed().map_err(|_| Error::Phase)?.0;
        if message.round
            != num_bigint::BigInt::from_bytes_be(num_bigint::Sign::Plus, round.as_bytes())
        {
            return Err(Error::ConflictRound);
        }
        let code = u16::try_from(&message.error_code).map_err(|_| Error::Capacity)?;
        self.recover(code, false, deadline).await
    }
    // No funding timer may consume an open-state event. The enclosing channel
    // dispatcher owns the native per-state timers after this handoff.
    pub async fn next_event(&mut self, deadline: Instant) -> Result<funding::Event, Error> {
        self.check(deadline)?;
        if let Some(frame) = self.established.postponed.pop_front() {
            return Ok(funding::Event::Peer(frame));
        }
        self.established
            .funding
            .next_open_event(deadline)
            .await
            .map_err(|e| Error::Funding(Box::new(e)))
    }
}
