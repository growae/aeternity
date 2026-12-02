use super::*;
use ae_channels::{admission::Admission, noise::session::Budget, opening as core};
use std::{future::Future, net::SocketAddr};

pub struct Connect {
    pub address: SocketAddr,
    pub temporary: [u8; 32],
    pub setup: core::Setup,
    pub admission: Admission,
    pub budget: Budget,
    // Opening event timers come from funding_service::Config::timeouts.
    // accept_timeout/idle_timeout apply only to the core convenience helpers.
    pub transport: core::Config,
}
pub enum Request {
    Connect(Box<Connect>),
    Accept(Box<core::Responder>),
}
pub(super) enum Start {
    Accepted(Box<Accepted>),
    Opening(Request),
}
impl Start {
    pub(super) fn role(&self) -> Role {
        match self {
            Self::Accepted(opening) => opening.role(),
            Self::Opening(Request::Connect(_)) => Role::Initiator,
            Self::Opening(Request::Accept(_)) => Role::Responder,
        }
    }
    pub(super) fn genesis(&self) -> [u8; 32] {
        match self {
            Self::Accepted(opening) => *opening.negotiation().chain_hash(),
            Self::Opening(Request::Connect(connect)) => connect.setup.chain_hash,
            Self::Opening(Request::Accept(responder)) => responder.chain_hash(),
        }
    }
    pub(super) fn initial_state(&self) -> Option<&'static str> {
        match self {
            Self::Accepted(_) => None,
            Self::Opening(Request::Connect(_)) => Some("awaiting_connect"),
            Self::Opening(Request::Accept(_)) => Some("awaiting_open"),
        }
    }
}

impl Driver {
    async fn wait_opening<F>(&mut self, future: F) -> Result<core::Pending, Error>
    where
        F: Future<Output = Result<core::Pending, core::Error>>,
    {
        tokio::pin!(future);
        loop {
            tokio::select! {
                biased;
                result=&mut future => {
                    self.clock.on_event();
                    return result.map_err(Error::Opening);
                },
                _=self.reports.client_closed()=>return Err(Error::ClientDisconnected),
                state=self.clock.wait()=> {
                    let state=state.to_owned();
                    if !self.keep_running() {
                        self.info("timeout").await?;
                        return Err(Error::EventTimeout(state));
                    }
                    self.clock.on_event();
                    self.clock.arm(self.config.timeouts.action(&state).map_err(Error::Timer)?).map_err(Error::Timer)?;
                    tokio::task::yield_now().await;
                },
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
            if let Err(e) = self.reports.log_close_error("chain_hash_mismatch") {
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
    pub(super) async fn open_channel(&mut self, request: Request) -> Result<Accepted, Error> {
        let mut pending = match request {
            Request::Connect(connect) => {
                let Connect {
                    address,
                    temporary,
                    setup,
                    admission,
                    budget,
                    transport,
                } = *connect;
                let deadline = self.deadline();
                let mut pending = self
                    .wait_opening(core::connect_pending(
                        address, setup, &admission, budget, transport, deadline,
                    ))
                    .await?;
                let sender = pending.sender();
                self.sent_opening(&sender, &pending.open(temporary).map_err(Error::Opening)?)?;
                self.clock
                    .arm(
                        self.config
                            .timeouts
                            .action("initialized")
                            .map_err(Error::Timer)?,
                    )
                    .map_err(Error::Timer)?;
                pending
            }
            Request::Accept(responder) => {
                let parent = self.parent.clone();
                let genesis = responder.chain_hash();
                let limits = self.config.inputs;
                let operation = self.config.operation_timeout;
                let future = responder.attach(move |key| {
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
                });
                self.wait_opening(future).await?
            }
        };
        loop {
            let frame = tokio::select! {
                biased;
                frame=pending.receive()=>frame.ok_or(Error::PeerClosed)?,
                _=self.reports.client_closed()=>return Err(Error::ClientDisconnected),
                state=self.clock.wait()=>{
                    let state=state.to_owned();
                    self.info("timeout").await?;
                    return Err(Error::EventTimeout(state));
                },
            };
            self.clock.on_event();
            match (self.role, frame.message().map_err(Error::Codec)?) {
                (Role::Initiator, codec::Message::ChannelAccept(message)) => {
                    if let Err(error) = pending.check_accept(&message) {
                        return Err(self.rejected_opening(&pending, error).await);
                    }
                    self.received_opening(&codec::Message::ChannelAccept(message))?;
                    drop(frame);
                    self.info("channel_accept").await?;
                    return pending.finish().map_err(Error::Opening);
                }
                (Role::Responder, codec::Message::ChannelOpen(message)) => {
                    if let Err(error) = pending.check_open(&message) {
                        return Err(self.rejected_opening(&pending, error).await);
                    }
                    self.received_opening(&codec::Message::ChannelOpen(message))?;
                    drop(frame);
                    self.info("channel_open").await?;
                    self.sent_opening(
                        &pending.sender(),
                        &pending.accept().map_err(Error::Opening)?,
                    )?;
                    return pending.finish().map_err(Error::Opening);
                }
                (_, codec::Message::Inband { .. }) => (),
                (Role::Initiator, _) => pending.postpone(frame).map_err(Error::Opening)?,
                _ => return Err(Error::Opening(core::Error::Protocol)),
            }
            self.clock
                .arm(
                    self.config
                        .timeouts
                        .action("initialized")
                        .map_err(Error::Timer)?,
                )
                .map_err(Error::Timer)?;
        }
    }
}
