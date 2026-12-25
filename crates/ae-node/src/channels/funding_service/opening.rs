use super::*;
use ae_channels::{admission::Admission, noise::session::Budget, opening as core};
use core::events::{self, Action, Event, State, Stop};
use std::{future::Future, net::SocketAddr};

use super::super::inbox::Input as Queued;

pub struct Connect {
    pub address: SocketAddr,
    pub temporary: [u8; 32],
    pub setup: core::Setup,
    pub admission: Admission,
    pub budget: Budget,
    // Opening event timers come from funding_service::Config::timeouts.
    // accept_timeout/idle_timeout apply only to the core convenience helpers.
    // postponed_messages also bounds the owner's combined opening event queue,
    // with the service's MAILBOX limit as an upper bound.
    pub transport: core::Config,
}
pub enum Request {
    Connect(Box<Connect>),
    AdmittedConnect(Box<AdmittedConnect>),
    FreshConnect(Box<FreshConnect>),
    Accept(Box<core::Responder>),
}
// Startup may acquire admission before option normalization and initial ledger
// construction. Transfer that same admitted owner into the running service.
pub struct AdmittedConnect {
    pub address: SocketAddr,
    pub temporary: [u8; 32],
    pub connecting: core::Connecting,
    pub budget: Budget,
}
pub struct FreshConnect {
    pub host: String,
    pub port: num_bigint::BigInt,
    pub connection: ae_channels::options::Connection,
    pub temporary: [u8; 32],
    pub connecting: core::Connecting,
    pub budget: Budget,
}
pub(super) enum Start {
    Accepted(Box<Accepted>),
    Opening(Request),
}
impl Start {
    pub(super) fn participants(&self) -> Option<([u8; 32], [u8; 32])> {
        Some(match self {
            Self::Accepted(opening) => {
                let p = opening.negotiation().parameters();
                (p.initiator, p.responder)
            }
            Self::Opening(Request::Connect(c)) => {
                (c.setup.terms.initiator, c.setup.terms.responder)
            }
            Self::Opening(Request::AdmittedConnect(c)) => c.connecting.participants(),
            Self::Opening(Request::FreshConnect(c)) => c.connecting.participants(),
            Self::Opening(Request::Accept(_)) => return None,
        })
    }
    pub(super) fn role(&self) -> Role {
        match self {
            Self::Accepted(opening) => opening.role(),
            Self::Opening(
                Request::Connect(_) | Request::AdmittedConnect(_) | Request::FreshConnect(_),
            ) => Role::Initiator,
            Self::Opening(Request::Accept(_)) => Role::Responder,
        }
    }
    pub(super) fn genesis(&self) -> [u8; 32] {
        match self {
            Self::Accepted(opening) => *opening.negotiation().chain_hash(),
            Self::Opening(Request::Connect(connect)) => connect.setup.chain_hash,
            Self::Opening(Request::AdmittedConnect(connect)) => connect.connecting.chain_hash(),
            Self::Opening(Request::FreshConnect(connect)) => connect.connecting.chain_hash(),
            Self::Opening(Request::Accept(responder)) => responder.chain_hash(),
        }
    }
    pub(super) fn initial_state(&self) -> Option<&'static str> {
        match self {
            Self::Accepted(_) => None,
            Self::Opening(
                Request::Connect(_) | Request::AdmittedConnect(_) | Request::FreshConnect(_),
            ) => Some("awaiting_connect"),
            Self::Opening(Request::Accept(_)) => Some("awaiting_open"),
        }
    }
}

impl Driver {
    fn arm_opening(&mut self, state: State) -> Result<(), Error> {
        self.clock
            .arm(
                self.config
                    .timeouts
                    .action(state.name())
                    .map_err(Error::Timer)?,
            )
            .map_err(Error::Timer)
    }
    async fn stop_opening(&mut self, state: State, reason: Stop) -> Error {
        if let Err(error) = self.reports.log_opening_stop(state, reason) {
            return Error::Client(Box::new(error));
        }
        match reason {
            Stop::Protocol => Error::Opening(core::Error::Protocol),
            Stop::PeerDisconnected => Error::PeerClosed,
            Stop::ClientDisconnected => Error::ClientDisconnected,
            Stop::Timeout => match self.info("timeout").await {
                Ok(()) => Error::EventTimeout(state.name().into()),
                Err(error) => error,
            },
        }
    }
    async fn opening_timeout(&mut self, state: State) -> Result<(), Error> {
        if let Action::Stop(reason) = events::action(state, Event::Timeout, self.keep_running()) {
            return Err(self.stop_opening(state, reason).await);
        }
        self.arm_opening(state)?;
        tokio::task::yield_now().await;
        Ok(())
    }
    async fn opening_input(&mut self, state: State, input: Input) -> Result<(), Error> {
        match input {
            Input::FundingSignature(command) => self.opening_command(state, command).await,
            Input::Command(command) => {
                self.client_command(state.name(), None, command).await?;
                self.arm_opening(state)
            }
            _ => Err(Error::Configuration),
        }
    }
    async fn opening_command(&mut self, state: State, command: Command) -> Result<(), Error> {
        if command.deadline <= Instant::now() {
            let _ = command.reply.send(Err(CommandError::Timeout));
        } else {
            match events::action(state, Event::Signature, self.keep_running()) {
                Action::Postpone => self
                    .inbox
                    .events
                    .postpone(state.name(), Queued::FundingSignature(command))
                    .map_err(|_| Error::Capacity)?,
                Action::Stop(reason) => {
                    let _ = command.reply.send(Err(CommandError::Protocol));
                    return Err(self.stop_opening(state, reason).await);
                }
                Action::Keep => unreachable!("opening signature disposition"),
            }
        }
        self.arm_opening(state)
    }
    async fn wait_opening<F, T>(&mut self, state: State, future: F) -> Result<T, Error>
    where
        F: Future<Output = Result<T, core::Error>>,
    {
        tokio::pin!(future);
        loop {
            if self.clock.zero().is_some() {
                self.clock.on_event();
                self.opening_timeout(state).await?;
                continue;
            }
            tokio::select! {
                result=&mut future => {
                    self.clock.on_event();
                    return result.map_err(Error::Opening);
                },
                command=self.inbox.control.as_mut().expect("command owner").receiver.recv()=>{
                    self.clock.on_event();
                    self.opening_input(state, command.ok_or(Error::Closed)?).await?;
                },
                _=self.reports.client_closed()=>return Err(self.stop_opening(state, Stop::ClientDisconnected).await),
                _=self.clock.wait()=> {
                    self.clock.on_event();
                    self.opening_timeout(state).await?;
                },
            }
        }
    }
    async fn accept_channel(&mut self, owned: &mut Owned) -> Result<(), Error> {
        loop {
            let request = self
                .wait_opening(
                    State::AwaitingOpen,
                    owned
                        .responder
                        .as_mut()
                        .expect("responder phase")
                        .receive_attachment(),
                )
                .await?;
            let parent = self.parent.clone();
            let responder = owned.responder.take().expect("responder phase");
            let genesis = responder.chain_hash();
            let limits = self.config.inputs;
            let operation = self.config.operation_timeout;
            // Arrival cancelled the event timer. This is one native callback;
            // only the enclosing stop/runtime guard can interrupt it.
            owned.attaching = Some(Box::pin(async move {
                responder
                    .attach_request(request, move |key| {
                        let parent = parent.clone();
                        async move {
                            parent
                                .channel_account_exists(
                                    genesis,
                                    ae_types::AccountPublicKey(key),
                                    limits,
                                    Instant::now() + operation,
                                )
                                .await
                                .map_err(|_| core::Error::Lookup)
                        }
                    })
                    .await
            }));
            let outcome = owned
                .attaching
                .as_mut()
                .expect("attachment operation")
                .await;
            owned.attaching = None;
            match outcome.map_err(Error::Opening)? {
                core::AttachmentOutcome::Rejected(next) => owned.responder = Some(next),
                core::AttachmentOutcome::Accepted(attachment) => {
                    owned.receiving = Some(Box::pin(attachment.receive()))
                }
            }
            self.arm_opening(State::AwaitingOpen)?;
            // A peer forwards its first open only after the attach reply. Any
            // already-queued client command precedes that forwarding event.
            if self.clock.zero().is_none() {
                let ready = self
                    .inbox
                    .control
                    .as_ref()
                    .expect("command owner")
                    .receiver
                    .len();
                for _ in 0..ready {
                    let Ok(command) = self
                        .inbox
                        .control
                        .as_mut()
                        .expect("command owner")
                        .receiver
                        .try_recv()
                    else {
                        break;
                    };
                    self.clock.on_event();
                    self.opening_input(State::AwaitingOpen, command).await?;
                }
                if !self.reports.connected() {
                    return Err(self
                        .stop_opening(State::AwaitingOpen, Stop::ClientDisconnected)
                        .await);
                }
            }
            if let Some(receiving) = owned.receiving.as_mut() {
                owned.pending = Some(self.wait_opening(State::AwaitingOpen, receiving).await?);
                owned.receiving = None;
                return Ok(());
            }
        }
    }
    fn sent_opening(
        &mut self,
        sender: &ae_channels::noise::session::Sender,
        message: &codec::Message<'_>,
    ) -> Result<(), Error> {
        let logged = self
            .reports
            .prepare_peer(client::Direction::Sent, message)
            .map_err(|e| Error::Client(Box::new(e)))?;
        sender
            .post(message, self.deadline())
            .map_err(|e| Error::Opening(core::Error::Session(e)))?;
        self.reports.commit_history(logged);
        Ok(())
    }
    fn received_opening(&mut self, message: &codec::Message<'_>) -> Result<(), Error> {
        let logged = self
            .reports
            .prepare_peer(client::Direction::Received, message)
            .map_err(|e| Error::Client(Box::new(e)))?;
        self.reports.commit_history(logged);
        Ok(())
    }
    async fn rejected_opening(&mut self, pending: &core::Pending, error: core::Error) -> Error {
        if matches!(error, core::Error::ChainHashMismatch) {
            if let Err(e) = self.reports.begin_close_error("chain_hash_mismatch") {
                return Error::Client(Box::new(e));
            }
            if let Some(channel) = pending.temporary_id() {
                if let Err(e) = self
                    .reports
                    .report(
                        "error",
                        client::Payload::Info("chain_hash_mismatch".into()),
                        None,
                        self.deadline(),
                    )
                    .await
                {
                    return Error::Client(Box::new(e));
                }
                // Native generic errors are sent without an snd history entry.
                if let Ok(ticket) = pending.sender().try_send(
                    &codec::Message::Error(codec::Data {
                        channel_id: &channel,
                        data: b"chain_hash_mismatch",
                    }),
                    self.deadline(),
                ) {
                    let _ = ticket.wait().await;
                }
            }
        }
        Error::Opening(error)
    }
    pub(super) async fn open_channel(
        &mut self,
        owned: &mut Owned,
        request: Request,
    ) -> Result<(), Error> {
        match request {
            Request::Connect(connect) => {
                let Connect {
                    address,
                    temporary,
                    setup,
                    admission,
                    budget,
                    transport,
                } = *connect;
                let connecting =
                    core::Connecting::new(setup, &admission, transport).map_err(Error::Opening)?;
                self.open_connection(
                    owned,
                    AdmittedConnect {
                        address,
                        temporary,
                        connecting,
                        budget,
                    },
                )
                .await?;
            }
            Request::AdmittedConnect(connect) => {
                self.open_connection(owned, *connect).await?;
            }
            Request::FreshConnect(connect) => {
                let FreshConnect {
                    host,
                    port,
                    connection,
                    temporary,
                    connecting,
                    budget,
                } = *connect;
                let connecting = connecting
                    .with_socket_cleanup(self.parent.information.channel_services.socket_cleanup());
                self.inbox.events.limit(connecting.postponed_messages());
                self.opening_ledger = Some(connecting.ledger());
                let deadline = self.deadline();
                owned.connecting = Some(Box::pin(async move {
                    use num_traits::ToPrimitive;
                    let port = port.to_u16().ok_or_else(|| {
                        core::Error::Io(std::io::Error::new(
                            std::io::ErrorKind::InvalidInput,
                            "invalid channel connect port",
                        ))
                    })?;
                    connecting
                        .connect_to((host.as_str(), port), connection, budget, deadline)
                        .await
                }));
                self.finish_connection(owned, temporary).await?;
            }
            Request::Accept(responder) => {
                owned.responder = Some(responder);
                self.accept_channel(owned).await?;
            }
        }
        let pending = owned.pending.as_mut().expect("pending opening");
        let state = match self.role {
            Role::Initiator => State::Initialized,
            Role::Responder => State::AwaitingOpen,
        };
        loop {
            let input = if let Some(input) = self.inbox.events.replay(state.name()) {
                input
            } else if self.clock.zero().is_some() {
                self.clock.on_event();
                self.opening_timeout(state).await?;
                continue;
            } else {
                tokio::select! {
                    frame=pending.receive()=>match frame {
                        Some(frame)=>Queued::Peer(frame),
                        None=>return Err(self.stop_opening(state, Stop::PeerDisconnected).await),
                    },
                    command=self.inbox.control.as_mut().expect("command owner").receiver.recv()=>command.ok_or(Error::Closed)?,
                    _=self.reports.client_closed()=>return Err(self.stop_opening(state, Stop::ClientDisconnected).await),
                    _=self.clock.wait()=>{
                        self.clock.on_event();
                        self.opening_timeout(state).await?;
                        continue;
                    },
                }
            };
            self.clock.on_event();
            let frame = match input {
                Queued::FundingSignature(command) => {
                    self.opening_command(state, command).await?;
                    continue;
                }
                Queued::Command(command) => {
                    self.client_command(state.name(), None, command).await?;
                    self.arm_opening(state)?;
                    continue;
                }
                Queued::Peer(frame) => frame,
                _ => return Err(Error::Configuration),
            };
            match (self.role, frame.message().map_err(Error::Codec)?) {
                (Role::Initiator, codec::Message::ChannelAccept(message)) => {
                    if let Err(error) = pending.check_accept(&message) {
                        return Err(self.rejected_opening(pending, error).await);
                    }
                    owned.opening_history = self.opening_history();
                    self.received_opening(&codec::Message::ChannelAccept(message))?;
                    drop(frame);
                    self.register_opening(pending.negotiation())?;
                    self.info("channel_accept").await?;
                    owned.accepted = Some(
                        owned
                            .pending
                            .take()
                            .expect("validated opening")
                            .finish()
                            .map_err(Error::Opening)?,
                    );
                    return Ok(());
                }
                (Role::Responder, codec::Message::ChannelOpen(message)) => {
                    if let Err(error) = pending.check_open(&message) {
                        return Err(self.rejected_opening(pending, error).await);
                    }
                    owned.opening_history = self.opening_history();
                    self.received_opening(&codec::Message::ChannelOpen(message))?;
                    drop(frame);
                    self.info("channel_open").await?;
                    self.register_opening(pending.negotiation())?;
                    self.sent_opening(
                        &pending.sender(),
                        &pending.accept().map_err(Error::Opening)?,
                    )?;
                    owned.accepted = Some(
                        owned
                            .pending
                            .take()
                            .expect("validated opening")
                            .finish()
                            .map_err(Error::Opening)?,
                    );
                    return Ok(());
                }
                (_, codec::Message::Inband { .. }) => (),
                _ => match events::action(state, Event::OtherPeer, self.keep_running()) {
                    Action::Postpone => self
                        .inbox
                        .events
                        .postpone(state.name(), Queued::Peer(frame))
                        .map_err(|_| Error::Capacity)?,
                    Action::Stop(reason) => return Err(self.stop_opening(state, reason).await),
                    Action::Keep => unreachable!("opening peer disposition"),
                },
            }
            self.arm_opening(state)?;
        }
    }

    async fn open_connection(
        &mut self,
        owned: &mut Owned,
        connect: AdmittedConnect,
    ) -> Result<(), Error> {
        let AdmittedConnect {
            address,
            temporary,
            connecting,
            budget,
        } = connect;
        let connecting = connecting
            .with_socket_cleanup(self.parent.information.channel_services.socket_cleanup());
        self.inbox.events.limit(connecting.postponed_messages());
        self.opening_ledger = Some(connecting.ledger());
        owned.connecting = Some(Box::pin(connecting.connect(
            address,
            budget,
            self.deadline(),
        )));
        self.finish_connection(owned, temporary).await
    }
    async fn finish_connection(
        &mut self,
        owned: &mut Owned,
        temporary: [u8; 32],
    ) -> Result<(), Error> {
        owned.pending = Some(
            self.wait_opening(
                State::AwaitingConnect,
                owned.connecting.as_mut().expect("connect operation"),
            )
            .await?,
        );
        owned.connecting = None;
        let pending = owned.pending.as_mut().expect("connected opening");
        // Native Noise queues casts during connect. A fresh FSM has no
        // channel ID yet, so that queued message fails encoding on connect.
        if self.unbound_message {
            return Err(Error::PeerClosed);
        }
        let sender = pending.sender();
        self.opening_sender = Some(sender.clone());
        self.opening_channel = Some(temporary);
        self.sent_opening(&sender, &pending.open(temporary).map_err(Error::Opening)?)?;
        self.arm_opening(State::Initialized)
    }
}
