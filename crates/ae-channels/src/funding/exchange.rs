// aesc_fsm accepted/awaiting_signature/half_signed funding paths, fa2a6d7.
// Copyright (c) 2018, Aeternity Anstalt. ISC notice: LICENSE.
use super::CreateRequest;
use crate::{
    codec,
    noise::{Role, session},
    opening::Accepted,
};
use ae_execution::{
    channels::{
        self,
        authentication::{self, CreateError, CreateSigners},
        state::{Signed, State},
    },
    transactions,
};
use ae_state::{Trees, transport};
use ae_trie::NodeWriter;
use ae_tx::{SignedTransaction, TransactionLimits, channels::Update};
use ae_types::{Hash256, Unsigned};
use ae_vm_fate::maps::MapOrder;
use std::{future::Future, sync::Arc};
use tokio::time::Instant;

#[derive(Debug)]
pub enum Failure {
    WrongPhase,
    WrongRole,
    TemporaryId,
    ChannelId,
    BlockHash,
    UnknownBlockHash,
    BlockHashTooNew,
    BlockHashTooOld,
    BlockHashInFork,
    Capacity,
    // The responder decodes updates before the signed transaction catch.
    Update(ae_tx::Error),
    UpdateFields(Arc<ae_tx::channels::UpdateFieldMismatch>),
    Transaction(ae_tx::Error),
    State(channels::state::Error),
    Channel(channels::Error),
    Session(session::Error),
}
#[derive(Debug)]
pub enum Error<A, C> {
    Protocol(Failure),
    Authentication(CreateError<A, C>),
}
impl<A, C> From<Failure> for Error<A, C> {
    fn from(error: Failure) -> Self {
        Self::Protocol(error)
    }
}

#[derive(Debug)]
pub enum AsyncError<E> {
    Protocol(Failure),
    Authentication(E),
    Validation(E),
    Execution(E),
}
impl<E> From<Failure> for AsyncError<E> {
    fn from(error: Failure) -> Self {
        Self::Protocol(error)
    }
}

pub struct Verification<'a, 'config, A, C, O> {
    pub trees: &'a Trees<A, C>,
    pub current: &'a ae_execution::Context,
    pub config: &'a transactions::Config<'config, O>,
}
impl<A: NodeWriter + Clone, C: NodeWriter + Clone, O: MapOrder> Verification<'_, '_, A, C, O> {
    pub fn authenticate(&self, signed: &Signed, who: CreateSigners) -> Result<(), Error<A, C>> {
        authentication::verify_create(signed, who, self.trees, self.current, self.config)
            .map_err(Error::Authentication)
    }
    pub fn client_signature(
        &self,
        state: &State,
        signed: &Signed,
        who: CreateSigners,
    ) -> Result<(), Error<A, C>> {
        self.authenticate(signed, who)?;
        state.check_initial(signed).map_err(Failure::State)?;
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct PinPolicy {
    pub current_height: Unsigned,
    pub not_newer_than: Unsigned,
    pub not_older_than: Unsigned,
}
#[derive(Debug, Clone)]
pub struct Block {
    pub height: Unsigned,
    pub in_main_chain: bool,
}
impl PinPolicy {
    pub fn check(
        &self,
        hash: &[u8; 32],
        lookup: impl FnOnce(&[u8; 32]) -> Option<Block>,
    ) -> Result<(), Failure> {
        if hash == &[0; 32] {
            return Ok(());
        }
        let block = lookup(hash).ok_or(Failure::UnknownBlockHash)?;
        let current = super::number(&self.current_height);
        let height = super::number(&block.height);
        if height > &current - super::number(&self.not_newer_than) {
            return Err(Failure::BlockHashTooNew);
        }
        if height < &current - super::number(&self.not_older_than) {
            return Err(Failure::BlockHashTooOld);
        }
        if !block.in_main_chain {
            return Err(Failure::BlockHashInFork);
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub struct Decode<'a> {
    pub transaction: TransactionLimits,
    pub state: transport::Config<'a>,
    pub updates: usize,
}
impl Default for Decode<'_> {
    fn default() -> Self {
        let mut transaction = TransactionLimits::default();
        transaction.rlp.max_input_bytes = 1 << 20;
        transaction.max_layers = 64;
        transaction.max_total_bytes = 16 << 20;
        Self {
            transaction,
            state: transport::Config::default(),
            updates: 1024,
        }
    }
}
impl Decode<'_> {
    fn signed(&self, bytes: &[u8]) -> Result<Signed, Failure> {
        SignedTransaction::decode_with_state_config(bytes, self.transaction, self.state)
            .map_err(Failure::Transaction)
    }
}
pub struct Created {
    pub signed: Signed,
    pub updates: Vec<Update>,
    pub block_hash: [u8; 32],
    pub channel: [u8; 32],
}
pub fn check_created<A: NodeWriter + Clone, C: NodeWriter + Clone, O: MapOrder>(
    state: &State,
    temporary: &[u8; 32],
    message: &codec::Created<'_>,
    verify: &Verification<'_, '_, A, C, O>,
    policy: &PinPolicy,
    lookup: impl FnOnce(&[u8; 32]) -> Option<Block>,
    decode: Decode<'_>,
) -> Result<Created, Error<A, C>> {
    let (signed, updates) = decode_created(temporary, message, decode)?;
    verify.authenticate(&signed, CreateSigners::Initiator)?;
    let block_hash = message
        .block_hash
        .try_into()
        .map_err(|_| Failure::BlockHash)?;
    policy.check(&block_hash, lookup)?;
    finish_created(state, signed, updates, block_hash).map_err(Into::into)
}
fn decode_created(
    temporary: &[u8; 32],
    message: &codec::Created<'_>,
    decode: Decode<'_>,
) -> Result<(Signed, Vec<Update>), Failure> {
    if message.channel_id != temporary {
        return Err(Failure::TemporaryId);
    }
    if message.updates.len() > decode.updates {
        return Err(Failure::Capacity);
    }
    let mut bytes = message.tx.len();
    let mut updates = Vec::with_capacity(message.updates.len());
    for update in &message.updates {
        bytes = bytes.checked_add(update.len()).ok_or(Failure::Capacity)?;
        if bytes > decode.transaction.rlp.max_input_bytes {
            return Err(Failure::Capacity);
        }
        updates.push(
            Update::decode_with_limits(update, decode.transaction.rlp).map_err(|error| {
                match ae_tx::channels::UpdateFieldMismatch::from_error(
                    &error,
                    update,
                    decode.transaction.rlp,
                ) {
                    Some(fields) => Failure::UpdateFields(Arc::new(fields)),
                    None => Failure::Update(error),
                }
            })?,
        );
    }
    let signed = decode.signed(message.tx)?;
    Ok((signed, updates))
}
fn finish_created(
    state: &State,
    signed: Signed,
    updates: Vec<Update>,
    block_hash: [u8; 32],
) -> Result<Created, Failure> {
    state.check_initial(&signed).map_err(Failure::State)?;
    let channel = channels::channel_key(&signed).map_err(Failure::Channel)?;
    Ok(Created {
        signed,
        updates,
        block_hash,
        channel,
    })
}
pub fn check_signed<A: NodeWriter + Clone, C: NodeWriter + Clone, O: MapOrder>(
    temporary: &[u8; 32],
    message: &codec::Signed<'_>,
    verify: &Verification<'_, '_, A, C, O>,
    decode: Decode<'_>,
) -> Result<Signed, Error<A, C>> {
    let signed = decode_signed(temporary, message, decode)?;
    // Native funding_signed is already co-authenticated. It neither checks the
    // reported block hash nor compares this transaction with the half-signed one.
    verify.authenticate(&signed, CreateSigners::Both)?;
    Ok(signed)
}
fn decode_signed(
    temporary: &[u8; 32],
    message: &codec::Signed<'_>,
    decode: Decode<'_>,
) -> Result<Signed, Failure> {
    if message.channel_id != temporary {
        return Err(Failure::TemporaryId);
    }
    decode.signed(message.tx)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SignTag {
    Create,
    FundingCreated,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    AwaitingCreated,
    AwaitingSignature(SignTag),
    HalfSigned,
    AwaitingBroadcast,
    AwaitingWatch,
    AwaitingLocked,
    Signed,
    Closed,
    Open,
}
pub struct Pending {
    signed: Signed,
    block_hash: [u8; 32],
    updates: Vec<Update>,
}
pub struct Locked {
    pub state: Arc<State>,
    pub signed: Signed,
    pub updates: Vec<Update>,
    pub block_hash: Hash256,
    pub reserve: Unsigned,
}
impl Pending {
    pub fn signed(&self) -> &Signed {
        &self.signed
    }
    pub fn block_hash(&self) -> &[u8; 32] {
        &self.block_hash
    }
    pub fn updates(&self) -> &[Update] {
        &self.updates
    }
}

// An owned exchange is driven by the node's client/event loop. Backend actions
// are explicit: the caller must actually broadcast/install a watcher before
// acknowledging those actions. No watcher, mempool or client task is fabricated.
// Peer-validation errors are fatal to the enclosing FSM; client-signature
// errors leave the same request available for correction. Operational failures
// remain structured so the node can decide retry/retirement policy.
pub struct Exchange {
    opening: Accepted,
    phase: Phase,
    pending: Option<Pending>,
    channel: Option<[u8; 32]>,
    client_transaction_bytes: usize,
}

pub struct Open {
    pub channel: [u8; 32],
    pub negotiation: crate::opening::Negotiation,
    pub transport: crate::opening::reconnect::Transport,
    pub postponed: std::collections::VecDeque<session::Received>,
}

impl Exchange {
    pub fn into_open(self) -> Result<Open, Box<Self>> {
        if self.phase != Phase::Open || self.channel.is_none() {
            return Err(Box::new(self));
        }
        Ok(self.opening.into_open(self.channel.expect("open channel")))
    }
}

// Authentication and initial-state checks have succeeded, but no peer frame
// or phase change is published until commit. The borrow prevents stale reuse.
pub struct PreparedSignature<'a> {
    exchange: &'a mut Exchange,
    tag: SignTag,
    signed: Signed,
    encoded: Vec<u8>,
    temporary: [u8; 32],
    channel: [u8; 32],
}
impl PreparedSignature<'_> {
    pub fn signed(&self) -> &Signed {
        &self.signed
    }
    pub fn message(&self) -> Option<codec::Message<'_>> {
        (self.tag == SignTag::Create).then(|| {
            codec::Message::FundingCreated(codec::Created {
                channel_id: &self.temporary,
                block_hash: &self
                    .exchange
                    .pending
                    .as_ref()
                    .expect("sign request")
                    .block_hash,
                tx: &self.encoded,
                updates: vec![],
            })
        })
    }
    pub fn commit(self, deadline: Instant) -> Result<(), Failure> {
        if let Some(message) = self.message() {
            self.exchange
                .opening
                .sender()
                .post(&message, deadline)
                .map_err(Failure::Session)?;
        }
        self.exchange.pending.as_mut().expect("sign request").signed = self.signed;
        self.exchange.channel = Some(self.channel);
        self.exchange.phase = match self.tag {
            SignTag::Create => Phase::HalfSigned,
            SignTag::FundingCreated => Phase::AwaitingWatch,
        };
        Ok(())
    }
}
impl Exchange {
    // The enclosing node owns authentication, reporting and watch registration.
    // A reconnected transport carries no fictitious funding request or lock.
    pub fn reestablished(opening: Accepted) -> Result<Self, Failure> {
        let channel = opening
            .negotiation()
            .restored_channel()
            .ok_or(Failure::WrongPhase)?;
        Ok(Self {
            opening,
            phase: Phase::Open,
            pending: None,
            channel: Some(channel),
            client_transaction_bytes: 1 << 20,
        })
    }
    pub fn initiator(opening: Accepted, request: CreateRequest) -> Result<Self, Failure> {
        Self::initiator_retained(&mut Some(opening), request)
    }
    // The lifecycle can report a failed transition before closing its input.
    // Success takes the opening; failure leaves the supplied owner intact.
    pub fn initiator_retained(
        opening: &mut Option<Accepted>,
        request: CreateRequest,
    ) -> Result<Self, Failure> {
        let current = opening.as_ref().ok_or(Failure::WrongPhase)?;
        if current.negotiation().restored_channel().is_some() {
            return Err(Failure::WrongPhase);
        }
        if current.role() != Role::Initiator {
            return Err(Failure::WrongRole);
        }
        Ok(Self {
            opening: opening.take().expect("validated opening"),
            phase: Phase::AwaitingSignature(SignTag::Create),
            pending: Some(Pending {
                signed: request.transaction,
                block_hash: request.block_hash,
                updates: vec![],
            }),
            channel: None,
            client_transaction_bytes: 1 << 20,
        })
    }
    pub fn responder(opening: Accepted) -> Result<Self, Failure> {
        Self::responder_retained(&mut Some(opening))
    }
    pub fn responder_retained(opening: &mut Option<Accepted>) -> Result<Self, Failure> {
        let current = opening.as_ref().ok_or(Failure::WrongPhase)?;
        if current.negotiation().restored_channel().is_some() {
            return Err(Failure::WrongPhase);
        }
        if current.role() != Role::Responder {
            return Err(Failure::WrongRole);
        }
        Ok(Self {
            opening: opening.take().expect("validated opening"),
            phase: Phase::AwaitingCreated,
            pending: None,
            channel: None,
            client_transaction_bytes: 1 << 20,
        })
    }
    pub fn phase(&self) -> Phase {
        self.phase
    }
    pub fn with_transaction_limit(mut self, maximum: usize) -> Self {
        self.client_transaction_bytes = maximum;
        self
    }
    pub fn channel(&self) -> Option<[u8; 32]> {
        self.channel
    }
    pub fn opening(&self) -> &Accepted {
        &self.opening
    }
    pub fn replace_open_transport(
        &mut self,
        transport: crate::opening::reconnect::Transport,
    ) -> Result<crate::opening::reconnect::Transport, Failure> {
        if self.phase != Phase::Open {
            return Err(Failure::WrongPhase);
        }
        transport
            .replace(&mut self.opening, self.channel.ok_or(Failure::ChannelId)?)
            .map_err(|_| Failure::ChannelId)
    }
    // The enclosing open-channel owner authenticates and persists the update
    // before replacing the ledger. This setter is not authorization.
    pub fn replace_open_ledger(&mut self, state: Arc<State>) -> Result<(), Failure> {
        if self.phase != Phase::Open {
            return Err(Failure::WrongPhase);
        }
        self.opening.negotiation_mut().replace_ledger(state);
        Ok(())
    }
    pub fn prune_local_calls(&mut self) {
        self.opening.negotiation_mut().ledger_mut().prune_calls();
    }
    pub fn pending(&self) -> Option<&Pending> {
        self.pending.as_ref()
    }
    pub fn sign_request(&self) -> Option<(SignTag, &Pending)> {
        match self.phase {
            Phase::AwaitingSignature(tag) => {
                Some((tag, self.pending.as_ref().expect("phase has request")))
            }
            _ => None,
        }
    }
    pub async fn receive(&mut self) -> Option<session::Received> {
        self.opening.receive().await
    }
    pub fn take_postponed(&mut self) -> Option<session::Received> {
        self.opening.take_postponed()
    }
    pub async fn shutdown(self) {
        self.opening.shutdown().await;
    }
    pub fn begin_shutdown(self) -> crate::opening::Closing {
        self.opening.begin_shutdown()
    }
    fn temporary(&self) -> Result<[u8; 32], Failure> {
        self.opening
            .negotiation()
            .temporary_id()
            .ok_or(Failure::TemporaryId)
    }
    pub fn receive_created<A: NodeWriter + Clone, C: NodeWriter + Clone, O: MapOrder>(
        &mut self,
        message: &codec::Created<'_>,
        verify: &Verification<'_, '_, A, C, O>,
        policy: &PinPolicy,
        lookup: impl FnOnce(&[u8; 32]) -> Option<Block>,
        decode: Decode<'_>,
    ) -> Result<(), Error<A, C>> {
        if self.phase != Phase::AwaitingCreated {
            return Err(Failure::WrongPhase.into());
        }
        let checked = check_created(
            self.opening.negotiation().ledger(),
            &self.temporary()?,
            message,
            verify,
            policy,
            lookup,
            decode,
        )?;
        self.apply_created(checked);
        Ok(())
    }
    // The validator authenticates first, then checks the advertised pin. Both
    // may share a bounded node snapshot; the FSM publishes only after the
    // subsequent initial-state and channel-id checks have also succeeded.
    pub async fn receive_created_with<E, F: Future<Output = Result<(), E>>>(
        &mut self,
        message: &codec::Created<'_>,
        validate: impl FnOnce(Arc<Signed>) -> F,
        decode: Decode<'_>,
    ) -> Result<(), AsyncError<E>> {
        if self.phase != Phase::AwaitingCreated {
            return Err(Failure::WrongPhase.into());
        }
        let (signed, updates) = decode_created(&self.temporary()?, message, decode)?;
        let signed = Arc::new(signed);
        validate(signed.clone())
            .await
            .map_err(AsyncError::Validation)?;
        let hash = message
            .block_hash
            .try_into()
            .map_err(|_| Failure::BlockHash)?;
        let checked = finish_created(
            self.opening.negotiation().ledger(),
            Arc::unwrap_or_clone(signed),
            updates,
            hash,
        )?;
        self.apply_created(checked);
        Ok(())
    }
    fn apply_created(&mut self, checked: Created) {
        self.channel = Some(checked.channel);
        self.pending = Some(Pending {
            signed: checked.signed,
            block_hash: checked.block_hash,
            updates: checked.updates,
        });
        self.phase = Phase::AwaitingSignature(SignTag::FundingCreated);
    }
    pub fn submit_signature<A: NodeWriter + Clone, C: NodeWriter + Clone, O: MapOrder>(
        &mut self,
        tag: SignTag,
        signed: Signed,
        verify: &Verification<'_, '_, A, C, O>,
        deadline: Instant,
    ) -> Result<(), Error<A, C>> {
        let (who, encoded) = self.signature_input(tag, &signed)?;
        verify.authenticate(&signed, who)?;
        self.prepare_signature(tag, signed, encoded)?
            .commit(deadline)?;
        Ok(())
    }
    // The asynchronous owner retains the exchange and all session guards. A
    // cancelled/failed verification publishes neither a frame nor a new phase.
    pub async fn submit_signature_with<E, F: Future<Output = Result<(), E>>>(
        &mut self,
        tag: SignTag,
        signed: Signed,
        authenticate: impl FnOnce(Arc<Signed>, CreateSigners) -> F,
        deadline: Instant,
    ) -> Result<(), AsyncError<E>> {
        self.prepare_signature_with(tag, signed, authenticate)
            .await?
            .commit(deadline)?;
        Ok(())
    }
    pub async fn prepare_signature_with<E, F: Future<Output = Result<(), E>>>(
        &mut self,
        tag: SignTag,
        signed: Signed,
        authenticate: impl FnOnce(Arc<Signed>, CreateSigners) -> F,
    ) -> Result<PreparedSignature<'_>, AsyncError<E>> {
        let (who, encoded) = self.signature_input(tag, &signed)?;
        let signed = Arc::new(signed);
        authenticate(signed.clone(), who)
            .await
            .map_err(AsyncError::Authentication)?;
        Ok(self.prepare_signature(tag, Arc::unwrap_or_clone(signed), encoded)?)
    }
    fn signature_input(
        &self,
        tag: SignTag,
        signed: &Signed,
    ) -> Result<(CreateSigners, Vec<u8>), Failure> {
        if self.phase != Phase::AwaitingSignature(tag) {
            return Err(Failure::WrongPhase);
        }
        let size = signed
            .signatures()
            .len()
            .checked_mul(66)
            .and_then(|n| n.checked_add(signed.transaction().view().wire_size()))
            .ok_or(Failure::Capacity)?;
        if size > self.client_transaction_bytes {
            return Err(Failure::Capacity);
        }
        let encoded = signed.encode();
        if encoded.len() > self.client_transaction_bytes {
            return Err(Failure::Capacity);
        }
        let who = match tag {
            SignTag::Create => CreateSigners::Initiator,
            SignTag::FundingCreated => CreateSigners::Both,
        };
        Ok((who, encoded))
    }
    fn prepare_signature(
        &mut self,
        tag: SignTag,
        signed: Signed,
        encoded: Vec<u8>,
    ) -> Result<PreparedSignature<'_>, Failure> {
        self.opening
            .negotiation()
            .ledger()
            .check_initial(&signed)
            .map_err(Failure::State)?;
        let channel = match self.channel {
            Some(key) => key,
            None => channels::channel_key(&signed).map_err(Failure::Channel)?,
        };
        let temporary = self.temporary()?;
        Ok(PreparedSignature {
            exchange: self,
            tag,
            signed,
            encoded,
            temporary,
            channel,
        })
    }
    pub fn receive_signed<A: NodeWriter + Clone, C: NodeWriter + Clone, O: MapOrder>(
        &mut self,
        message: &codec::Signed<'_>,
        verify: &Verification<'_, '_, A, C, O>,
        decode: Decode<'_>,
    ) -> Result<(), Error<A, C>> {
        if self.phase != Phase::HalfSigned {
            return Err(Failure::WrongPhase.into());
        }
        let signed = check_signed(&self.temporary()?, message, verify, decode)?;
        self.pending.as_mut().expect("half-signed request").signed = signed;
        self.phase = Phase::AwaitingBroadcast;
        Ok(())
    }
    pub async fn receive_signed_with<E, F: Future<Output = Result<(), E>>>(
        &mut self,
        message: &codec::Signed<'_>,
        authenticate: impl FnOnce(Arc<Signed>, CreateSigners) -> F,
        decode: Decode<'_>,
    ) -> Result<(), AsyncError<E>> {
        if self.phase != Phase::HalfSigned {
            return Err(Failure::WrongPhase.into());
        }
        let signed = Arc::new(decode_signed(&self.temporary()?, message, decode)?);
        authenticate(signed.clone(), CreateSigners::Both)
            .await
            .map_err(AsyncError::Authentication)?;
        self.pending.as_mut().expect("half-signed request").signed = Arc::unwrap_or_clone(signed);
        self.phase = Phase::AwaitingBroadcast;
        Ok(())
    }
    pub fn broadcast_accepted(&mut self) -> Result<(), Failure> {
        if self.phase != Phase::AwaitingBroadcast {
            return Err(Failure::WrongPhase);
        }
        self.phase = Phase::AwaitingWatch;
        Ok(())
    }
    pub fn watch_installed(&mut self, deadline: Instant) -> Result<(), Failure> {
        if self.phase != Phase::AwaitingWatch {
            return Err(Failure::WrongPhase);
        }
        if self.opening.role() == Role::Responder {
            let pending = self.pending.as_ref().expect("watch request");
            let encoded = pending.signed.encode();
            self.opening
                .sender()
                .post(
                    &codec::Message::FundingSigned(codec::Signed {
                        channel_id: &self.temporary()?,
                        block_hash: &pending.block_hash,
                        tx: &encoded,
                    }),
                    deadline,
                )
                .map_err(Failure::Session)?;
        }
        self.phase = Phase::AwaitingLocked;
        Ok(())
    }

    // An on-chain close supersedes both pending locks. Retain the
    // transport and negotiation until the close is confirmed or rolled back.
    pub fn close_watch_installed(&mut self) -> Result<(), Failure> {
        if !matches!(
            self.phase,
            Phase::AwaitingLocked | Phase::Signed | Phase::Closed
        ) {
            return Err(Failure::WrongPhase);
        }
        self.phase = Phase::Closed;
        Ok(())
    }

    // Only the matching funding notification advances this operation. The
    // native callback supplies the on-chain id; the watcher binds its origin.
    pub fn minimum_depth(
        &mut self,
        channel: [u8; 32],
        transaction: Hash256,
        deadline: Instant,
    ) -> Result<bool, Failure> {
        if self.phase != Phase::AwaitingLocked
            || self
                .pending
                .as_ref()
                .is_none_or(|p| p.signed.hash() != transaction)
        {
            return Ok(false);
        }
        self.opening
            .sender()
            .post(
                &codec::Message::FundingLocked {
                    temporary_channel_id: &self.temporary()?,
                    channel_id: &channel,
                },
                deadline,
            )
            .map_err(Failure::Session)?;
        self.channel = Some(channel);
        self.phase = Phase::Signed;
        Ok(true)
    }

    pub fn check_locked(&self, temporary: &[u8], channel: &[u8]) -> Result<(), Failure> {
        if self.phase != Phase::Signed {
            return Err(Failure::WrongPhase);
        }
        if temporary != self.temporary()? {
            return Err(Failure::TemporaryId);
        }
        if self.channel.as_ref().is_none_or(|id| channel != id) {
            return Err(Failure::ChannelId);
        }
        Ok(())
    }

    // The enclosing FSM supplies the pinned execution environment after the
    // peer lock passes validation. Early locks must be postponed by its owner.
    pub fn receive_locked<O: MapOrder>(
        &mut self,
        temporary: &[u8],
        channel: &[u8],
        execution: &channels::state::Execution<'_, '_, O>,
    ) -> Result<(), Failure> {
        self.check_locked(temporary, channel)?;
        let pending = self.pending.as_ref().expect("funding operation");
        self.opening
            .negotiation_mut()
            .ledger_mut()
            .set_signed(pending.signed.clone(), &pending.updates, false, execution)
            .map_err(Failure::State)?;
        self.phase = Phase::Open;
        Ok(())
    }
    pub async fn receive_locked_with<E, F: Future<Output = Result<State, E>>>(
        &mut self,
        temporary: &[u8],
        channel: &[u8],
        execute: impl FnOnce(Locked) -> F,
    ) -> Result<(), AsyncError<E>> {
        self.receive_locked_shared_with(temporary, channel, |input| async {
            execute(input).await.map(Arc::new)
        })
        .await
    }
    pub async fn receive_locked_shared_with<E, F: Future<Output = Result<Arc<State>, E>>>(
        &mut self,
        temporary: &[u8],
        channel: &[u8],
        execute: impl FnOnce(Locked) -> F,
    ) -> Result<(), AsyncError<E>> {
        self.check_locked(temporary, channel)?;
        let pending = self.pending.as_ref().expect("funding operation");
        let state = execute(Locked {
            state: self.opening.negotiation().ledger_snapshot(),
            signed: pending.signed.clone(),
            updates: pending.updates.clone(),
            block_hash: Hash256(pending.block_hash),
            reserve: self
                .opening
                .negotiation()
                .parameters()
                .channel_reserve
                .clone(),
        })
        .await
        .map_err(AsyncError::Execution)?;
        self.opening.negotiation_mut().replace_ledger(state);
        self.phase = Phase::Open;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
