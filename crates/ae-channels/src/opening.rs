// aesc_fsm initial attachment/open/accept stages, aeternity fa2a6d7.
// Copyright (c) 2018, Aeternity Anstalt. ISC notice: LICENSE.
use crate::{
    admission,
    codec::{self, Message},
    listener::manager,
    noise::{
        self,
        connection::Connection,
        session::{self, Budget, Received, Session},
    },
    routing,
};
use ae_execution::channels::state::{Initial, State};
use ae_types::{AccountPublicKey, Unsigned};
use num_bigint::{BigInt, Sign};
use std::{collections::VecDeque, future::Future, net::SocketAddr, sync::Arc, time::Duration};
use tokio::time::{Instant, timeout_at};
mod attachment;
mod closing;
mod connecting;
pub use closing::Closing;
pub use connecting::ConnectRetry;
pub mod events;
mod listen;
pub use attachment::{AcceptedAttachment, AttachmentOutcome};
mod pending;
pub use pending::{Connecting, Pending, connect as connect_pending};
pub mod reconnect;

#[derive(Debug)]
pub enum Error {
    Admission(admission::Error),
    Listener(manager::Error),
    Routing(routing::Error),
    State(ae_execution::channels::state::Error),
    Connection(noise::connection::Error),
    Session(session::Error),
    Codec(codec::Error),
    Io(std::io::Error),
    Configuration,
    ConnectTimeout,
    Timeout,
    Closed,
    Capacity,
    Lookup,
    WrongTemporaryId,
    ChainHashMismatch,
    Protocol,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Strategy {
    Plain,
    TxFee,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttachmentError {
    ResponderKeyMismatch,
    InitiatorKeyMismatch,
    Unrecognized,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Attachment {
    Accepted,
    CheckAccount([u8; 32]),
}
pub fn check_attachment(
    initiator: routing::Initiator,
    responder: [u8; 32],
    query: routing::Query,
) -> Result<Attachment, AttachmentError> {
    let routing::Query::Open {
        initiator: peer,
        responder: other,
        ..
    } = query
    else {
        return Err(AttachmentError::Unrecognized);
    };
    if other != responder {
        return Err(AttachmentError::ResponderKeyMismatch);
    }
    match initiator {
        routing::Initiator::Any => Ok(Attachment::CheckAccount(peer)),
        routing::Initiator::Exact(expected) if expected == peer => Ok(Attachment::Accepted),
        _ => Err(AttachmentError::InitiatorKeyMismatch),
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Depth {
    pub strategy: Strategy,
    pub value: Unsigned,
}
impl Depth {
    fn default_for(strategy: Strategy) -> Self {
        Self {
            strategy,
            value: match strategy {
                Strategy::Plain => 3.into(),
                Strategy::TxFee => 10.into(),
            },
        }
    }
}
#[derive(Debug, Clone, Default)]
pub struct Preference {
    pub strategy: Option<Strategy>,
    pub value: Option<Unsigned>,
}
impl Preference {
    pub fn normalize(&self, role: noise::Role) -> Option<Depth> {
        if self.strategy.is_none() && self.value.is_none() && role == noise::Role::Initiator {
            return None;
        }
        let mut depth = Depth::default_for(self.strategy.unwrap_or(Strategy::TxFee));
        if let Some(value) = &self.value {
            depth.value = value.clone();
        }
        Some(depth)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Terms {
    pub initiator: [u8; 32],
    pub responder: [u8; 32],
    pub initiator_amount: Unsigned,
    pub responder_amount: BigInt,
    pub push_amount: Unsigned,
    pub channel_reserve: Unsigned,
    pub lock_period: Unsigned,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Parameters {
    pub initiator: [u8; 32],
    pub responder: [u8; 32],
    pub channel_reserve: Unsigned,
    pub lock_period: Unsigned,
}
impl From<&Terms> for Parameters {
    fn from(terms: &Terms) -> Self {
        Self {
            initiator: terms.initiator,
            responder: terms.responder,
            channel_reserve: terms.channel_reserve.clone(),
            lock_period: terms.lock_period.clone(),
        }
    }
}
impl Terms {
    fn initial(&self) -> Result<Initial, Error> {
        // Native admission checks effective balances. A negative nominal
        // responder deposit can be covered by push; keep that nominal term for
        // wire logging/encoding and later funding serialization.
        let initiator = self
            .initiator_amount
            .checked_sub(&self.push_amount)
            .map_err(|_| {
                Error::State(ae_execution::channels::state::Error::Native(
                    "negative_initial_balance",
                ))
            })?;
        let responder = &self.responder_amount + number(&self.push_amount);
        if responder.sign() == Sign::Minus {
            return Err(Error::State(ae_execution::channels::state::Error::Native(
                "negative_initial_balance",
            )));
        }
        Ok(Initial {
            initiator: AccountPublicKey(self.initiator),
            responder: AccountPublicKey(self.responder),
            initiator_amount: initiator,
            responder_amount: unsigned(&responder)?,
            push_amount: 0.into(),
        })
    }
}
#[derive(Debug, Clone)]
pub struct Setup {
    pub chain_hash: [u8; 32],
    pub terms: Terms,
    pub minimum_depth: Preference,
}

// These are the native opening checks, not account admission, signature
// authentication, funding validation or a declaration that the channel is open.
pub struct Negotiation {
    chain: [u8; 32],
    temporary: Option<[u8; 32]>,
    terms: Option<Terms>,
    parameters: Parameters,
    restored_channel: Option<[u8; 32]>,
    depth: Option<Depth>,
    ledger: Arc<State>,
}
impl Negotiation {
    pub fn restored(
        binding: reconnect::Binding,
        parameters: Parameters,
        depth: Option<Depth>,
        ledger: Arc<State>,
    ) -> Result<Self, Error> {
        if parameters.channel_reserve.as_bytes().len() > 4096
            || parameters.lock_period.as_bytes().len() > 4096
            || depth
                .as_ref()
                .is_some_and(|d| d.value.as_bytes().len() > 4096)
        {
            return Err(Error::Capacity);
        }
        let (_, signed) = ledger.latest_signed().map_err(Error::State)?;
        if ae_execution::channels::channel_key(signed).map_err(|_| Error::Protocol)?
            != binding.channel
        {
            return Err(Error::Protocol);
        }
        Ok(Self {
            chain: binding.chain,
            temporary: None,
            terms: None,
            parameters,
            restored_channel: Some(binding.channel),
            depth,
            ledger,
        })
    }
    pub fn new(setup: Setup, role: noise::Role) -> Result<Self, Error> {
        let ledger = State::new(&setup.terms.initial()?).map_err(Error::State)?;
        Ok(Self {
            chain: setup.chain_hash,
            temporary: None,
            parameters: Parameters::from(&setup.terms),
            terms: Some(setup.terms),
            restored_channel: None,
            depth: setup.minimum_depth.normalize(role),
            ledger: Arc::new(ledger),
        })
    }
    pub fn ledger(&self) -> &State {
        &self.ledger
    }
    pub fn chain_hash(&self) -> &[u8; 32] {
        &self.chain
    }
    pub fn ledger_mut(&mut self) -> &mut State {
        Arc::make_mut(&mut self.ledger)
    }
    pub fn ledger_snapshot(&self) -> Arc<State> {
        self.ledger.clone()
    }
    // The enclosing actor authenticates and persists a replacement before
    // calling this setter; it does not itself authorize a state transition.
    pub fn replace_ledger(&mut self, state: Arc<State>) {
        self.ledger = state;
    }
    pub fn terms(&self) -> Option<&Terms> {
        self.terms.as_ref()
    }
    pub fn parameters(&self) -> &Parameters {
        &self.parameters
    }
    pub fn restored_channel(&self) -> Option<[u8; 32]> {
        self.restored_channel
    }
    pub fn depth(&self) -> Option<&Depth> {
        self.depth.as_ref()
    }
    pub fn temporary_id(&self) -> Option<[u8; 32]> {
        self.temporary
    }
    pub fn open(&mut self, temporary: [u8; 32]) -> Result<Message<'_>, Error> {
        let terms = self.terms.as_ref().ok_or(Error::Protocol)?;
        self.temporary = Some(temporary);
        Ok(Message::ChannelOpen(codec::Open {
            chain_hash: &self.chain,
            temporary_channel_id: self.temporary.as_ref().expect("set above"),
            lock_period: number(&terms.lock_period),
            push_amount: number(&terms.push_amount),
            initiator_amount: number(&terms.initiator_amount),
            responder_amount: terms.responder_amount.clone(),
            channel_reserve: number(&terms.channel_reserve),
            initiator: &terms.initiator,
            responder: &terms.responder,
        }))
    }
    pub fn receive_open(&mut self, message: &codec::Open<'_>) -> Result<(), Error> {
        if self.restored_channel.is_some() {
            return Err(Error::Protocol);
        }
        if message.chain_hash != self.chain {
            return Err(Error::ChainHashMismatch);
        }
        let terms = Terms {
            initiator: id(message.initiator)?,
            responder: id(message.responder)?,
            initiator_amount: unsigned(&message.initiator_amount)?,
            responder_amount: message.responder_amount.clone(),
            push_amount: unsigned(&message.push_amount)?,
            channel_reserve: unsigned(&message.channel_reserve)?,
            lock_period: unsigned(&message.lock_period)?,
        };
        let temporary = id(message.temporary_channel_id)?;
        // Native check_open_msg replaces the options, but keeps the ledger
        // initialized before receipt (including wildcard initialization).
        self.parameters = Parameters::from(&terms);
        self.terms = Some(terms);
        self.temporary = Some(temporary);
        Ok(())
    }
    pub fn accept(&self) -> Result<Message<'_>, Error> {
        let terms = self.terms.as_ref().ok_or(Error::Protocol)?;
        let depth = self.depth.as_ref().ok_or(Error::Protocol)?;
        Ok(Message::ChannelAccept(codec::Accept {
            chain_hash: &self.chain,
            temporary_channel_id: self.temporary.as_ref().ok_or(Error::Protocol)?,
            minimum_depth: number(&depth.value),
            minimum_depth_strategy: Some(match depth.strategy {
                // send_channel_accept logs the local strategy before the codec
                // maps plain to byte zero and the remote side decodes undefined.
                Strategy::Plain => codec::MinimumDepthStrategy::Other("plain".into()),
                Strategy::TxFee => codec::MinimumDepthStrategy::TxFee,
            }),
            initiator_amount: number(&terms.initiator_amount),
            responder_amount: terms.responder_amount.clone(),
            channel_reserve: number(&terms.channel_reserve),
            initiator: &terms.initiator,
            responder: &terms.responder,
        }))
    }
    pub fn receive_accept(&mut self, message: &codec::Accept<'_>) -> Result<(), Error> {
        if self.restored_channel.is_some() {
            return Err(Error::Protocol);
        }
        if self.temporary.as_ref().map(|v| v.as_slice()) != Some(message.temporary_channel_id) {
            return Err(Error::WrongTemporaryId);
        }
        if message.chain_hash != self.chain {
            return Err(Error::ChainHashMismatch);
        }
        if self.depth.is_none() {
            let strategy = match message
                .minimum_depth_strategy
                .as_ref()
                .map(codec::MinimumDepthStrategy::as_str)
            {
                Some("plain") => Some(Strategy::Plain),
                Some("txfee") => Some(Strategy::TxFee),
                _ => None,
            };
            self.depth = Some(match strategy {
                Some(strategy) if message.minimum_depth.sign() != Sign::Minus => Depth {
                    strategy,
                    value: unsigned(&message.minimum_depth)?,
                },
                _ => Depth::default_for(Strategy::TxFee),
            });
        }
        // Accept amounts and participant fields are not adopted by the native
        // initiator. Later signed-transaction checks have their own boundary.
        Ok(())
    }
}
fn number(n: &Unsigned) -> BigInt {
    BigInt::from_bytes_be(Sign::Plus, n.as_bytes())
}
fn unsigned(n: &BigInt) -> Result<Unsigned, Error> {
    if n.sign() == Sign::Minus {
        return Err(Error::Protocol);
    }
    Unsigned::from_field_bytes(&n.to_bytes_be().1).map_err(|_| Error::Protocol)
}
fn id(bytes: &[u8]) -> Result<[u8; 32], Error> {
    bytes.try_into().map_err(|_| Error::Protocol)
}

#[derive(Debug, Clone)]
pub struct Config {
    // Responder attachment allowance. Outgoing handshakes use the saved
    // connection timeout property, within their enclosing owner's deadline.
    pub connect_timeout: Duration,
    pub connect_retry: ConnectRetry,
    pub accept_timeout: Duration,
    pub idle_timeout: Duration,
    pub keep_running: bool,
    pub postponed_messages: usize,
    pub prologue: Vec<u8>,
    pub codec: codec::Limits,
    pub session: session::Config,
    pub diagnostics: Option<std::sync::Arc<dyn crate::diagnostics::Output>>,
    pub socket_cleanup: Option<noise::cleanup::Handle>,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            connect_timeout: Duration::from_secs(10),
            connect_retry: ConnectRetry::default(),
            accept_timeout: Duration::from_secs(120),
            idle_timeout: Duration::from_secs(600),
            keep_running: false,
            postponed_messages: 64,
            prologue: vec![],
            codec: Default::default(),
            session: Default::default(),
            diagnostics: None,
            socket_cleanup: None,
        }
    }
}
impl Config {
    pub fn validate(&self) -> Result<(), Error> {
        if self.postponed_messages == 0
            || self.postponed_messages > 65536
            || self.prologue.len() > noise::MAX_PROLOGUE
        {
            return Err(Error::Configuration);
        }
        for duration in [self.connect_timeout, self.accept_timeout, self.idle_timeout] {
            if duration.is_zero() || Instant::now().checked_add(duration).is_none() {
                return Err(Error::Configuration);
            }
        }
        self.connect_retry.validate()?;
        self.session.validate().map_err(Error::Session)
    }
}
fn until(duration: Duration, overall: Instant) -> Instant {
    Instant::now()
        .checked_add(duration)
        .unwrap_or(overall)
        .min(overall)
}

// An Accepted value keeps all phase resources owned. Dropping the future or
// this value closes its session and releases admission/listener ownership.
pub struct Accepted {
    session: Session,
    data: Negotiation,
    postponed: VecDeque<Received>,
    role: noise::Role,
    connection_options: crate::options::Connection,
    _listener: Option<manager::Lease>,
    _admission: admission::Owner,
}
impl Accepted {
    pub fn negotiation(&self) -> &Negotiation {
        &self.data
    }
    pub fn negotiation_mut(&mut self) -> &mut Negotiation {
        &mut self.data
    }
    pub fn role(&self) -> noise::Role {
        self.role
    }
    pub fn connection_options(&self) -> &crate::options::Connection {
        &self.connection_options
    }
    pub fn handshake_hash(&self) -> [u8; 64] {
        *self.session.handshake_hash()
    }
    pub fn sender(&self) -> session::Sender {
        self.session.sender()
    }
    pub fn take_postponed(&mut self) -> Option<Received> {
        self.postponed.pop_front()
    }
    pub async fn receive(&mut self) -> Option<Received> {
        if let Some(frame) = self.take_postponed() {
            Some(frame)
        } else {
            self.session.receive().await
        }
    }
    pub async fn shutdown(self) {
        self.begin_shutdown().join().await;
    }
    pub fn begin_shutdown(self) -> Closing {
        Closing::new(self.session, self._admission, self._listener)
    }
}

pub async fn connect(
    address: SocketAddr,
    temporary: [u8; 32],
    setup: Setup,
    admission: &admission::Admission,
    budget: Budget,
    config: Config,
    deadline: Instant,
) -> Result<Accepted, Error> {
    let mut pending =
        connect_pending(address, setup, admission, budget, config.clone(), deadline).await?;
    let mut event_deadline = until(config.accept_timeout, deadline);
    pending
        .sender()
        .try_send(&pending.open(temporary)?, event_deadline)
        .map_err(Error::Session)?
        .wait()
        .await
        .map_err(Error::Session)?;
    loop {
        let frame = timeout_at(event_deadline, pending.receive())
            .await
            .map_err(|_| Error::Timeout)?
            .ok_or(Error::Closed)?;
        match frame.message().map_err(Error::Codec)? {
            Message::ChannelAccept(message) => {
                if let Err(error) = pending.check_accept(&message) {
                    if matches!(error, Error::ChainHashMismatch) {
                        let message = Message::Error(codec::Data {
                            channel_id: &temporary,
                            data: b"chain_hash_mismatch",
                        });
                        if let Ok(ticket) = pending.sender().try_send(&message, event_deadline) {
                            let _ = ticket.wait().await;
                        }
                    }
                    return Err(error);
                }
                drop(frame);
                return pending.finish();
            }
            // on_chain_id is undefined during opening, so every wire in-band
            // message fails the native channel-ID check and is ignored.
            Message::Inband { .. } => {}
            _ => {
                pending.postpone(frame)?;
            }
        }
        event_deadline = until(config.accept_timeout, deadline);
    }
}

pub struct Responder {
    registration: routing::Registration,
    lease: manager::Lease,
    owner: admission::Owner,
    setup: Setup,
    data: Option<Negotiation>,
    config: Config,
    initiator: routing::Initiator,
    connection_options: Option<crate::options::Connection>,
}
impl Responder {
    pub fn listen(
        address: SocketAddr,
        initiator: routing::Initiator,
        setup: Setup,
        admission: &admission::Admission,
        listeners: &manager::Handle,
        router: &routing::Router,
        config: Config,
    ) -> Result<Self, Error> {
        Self::listen_admitted(
            address,
            initiator,
            setup,
            admission.admit_new().map_err(Error::Admission)?,
            listeners,
            router,
            config,
        )
    }
    pub fn listen_admitted(
        address: SocketAddr,
        initiator: routing::Initiator,
        mut setup: Setup,
        admission: admission::New,
        listeners: &manager::Handle,
        router: &routing::Router,
        mut config: Config,
    ) -> Result<Self, Error> {
        let owner = admission.into_owner();
        config.validate()?;
        let lease = listen::fresh(|| listeners.acquire(address)).map_err(Error::Listener)?;
        let registration = router
            .register(routing::Key::Open {
                responder: setup.terms.responder,
                initiator,
                port: lease.local_addr().port(),
            })
            .map_err(Error::Routing)?;
        let data = match initiator {
            routing::Initiator::Exact(key) => {
                setup.terms.initiator = key;
                Some(Negotiation::new(setup.clone(), noise::Role::Responder)?)
            }
            routing::Initiator::Any => None,
        };
        // Keep one local observer for this responder across failed attachments.
        if let Some(observer) = config
            .diagnostics
            .as_ref()
            .and_then(|d| d.for_component("opening"))
        {
            config.diagnostics = Some(observer);
        }
        Ok(Self {
            registration,
            lease,
            owner,
            setup,
            data,
            config,
            initiator,
            connection_options: None,
        })
    }
    pub fn with_connection_options(
        mut self,
        options: crate::options::Connection,
    ) -> Result<Self, Error> {
        crate::options::term_map(&options.terms())
            .validate()
            .map_err(|_| Error::Capacity)?;
        self.connection_options = Some(options);
        Ok(self)
    }
    pub fn local_addr(&self) -> SocketAddr {
        self.lease.local_addr()
    }
    pub fn chain_hash(&self) -> [u8; 32] {
        self.setup.chain_hash
    }
    // The caller owns idle/event timers; each attachment attempt still has a
    // bounded lookup/handoff budget and retains all listener/admission guards.
    pub async fn attach<F, Fut>(self, account_exists: F) -> Result<Pending, Error>
    where
        F: FnMut([u8; 32]) -> Fut,
        Fut: Future<Output = Result<bool, Error>>,
    {
        self.wait_pending(account_exists, None).await
    }
    pub async fn wait<F, Fut>(self, account_exists: F, deadline: Instant) -> Result<Accepted, Error>
    where
        F: FnMut([u8; 32]) -> Fut,
        Fut: Future<Output = Result<bool, Error>>,
    {
        let mut pending = self.wait_pending(account_exists, Some(deadline)).await?;
        let frame = pending.receive().await.ok_or(Error::Closed)?;
        let Message::ChannelOpen(open) = frame.message().map_err(Error::Codec)? else {
            return Err(Error::Protocol);
        };
        pending.check_open(&open)?;
        drop(frame);
        pending
            .sender()
            .try_send(&pending.accept()?, pending.deadline)
            .map_err(Error::Session)?
            .wait()
            .await
            .map_err(Error::Session)?;
        pending.finish()
    }
    async fn wait_pending<F, Fut>(
        mut self,
        mut account_exists: F,
        deadline: Option<Instant>,
    ) -> Result<Pending, Error>
    where
        F: FnMut([u8; 32]) -> Fut,
        Fut: Future<Output = Result<bool, Error>>,
    {
        loop {
            let idle_deadline = deadline.map(|until_at| until(self.config.idle_timeout, until_at));
            let request = match idle_deadline {
                Some(end) => match timeout_at(end, self.receive_attachment()).await {
                    Ok(request) => request?,
                    Err(_)
                        if self.config.keep_running
                            && deadline.is_some_and(|d| Instant::now() < d) =>
                    {
                        continue;
                    }
                    Err(_) => return Err(Error::Timeout),
                },
                None => self.receive_attachment().await?,
            };
            let event_deadline =
                idle_deadline.unwrap_or_else(|| Instant::now() + self.config.connect_timeout);
            match self
                .attach_until(request, &mut account_exists, event_deadline)
                .await?
            {
                AttachmentOutcome::Accepted(attachment) => return attachment.receive().await,
                AttachmentOutcome::Rejected(responder) => self = *responder,
            }
        }
    }
}

#[cfg(test)]
mod tests;
