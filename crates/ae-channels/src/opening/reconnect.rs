// aesc_session_noise reestablish routing and restored transport ownership.
// Copyright (c) Aeternity developers. ISC notice: repository LICENSE.
use super::*;

impl Accepted {
    pub(crate) fn into_open(self, channel: [u8; 32]) -> crate::funding::exchange::Open {
        let transport = Transport {
            binding: Binding {
                chain: *self.data.chain_hash(),
                channel,
            },
            session: self.session,
            role: self.role,
            connection: self.connection_options,
            listener: self._listener,
            admission: self._admission,
        };
        crate::funding::exchange::Open {
            channel,
            negotiation: self.data,
            transport,
            postponed: self.postponed,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Binding {
    pub chain: [u8; 32],
    pub channel: [u8; 32],
}
// Establishing Noise and routing an ID do not authenticate the signed state.
// The node validates the received request/ack before admitting a live channel.
pub struct Transport {
    session: Session,
    binding: Binding,
    role: noise::Role,
    connection: crate::options::Connection,
    listener: Option<manager::Lease>,
    admission: admission::Owner,
}
impl Transport {
    pub(crate) fn replace(
        mut self,
        accepted: &mut Accepted,
        channel: [u8; 32],
    ) -> Result<Self, Error> {
        if self.binding.channel != channel
            || self.binding.chain != *accepted.negotiation().chain_hash()
            || self.role != accepted.role()
        {
            return Err(Error::Protocol);
        }
        std::mem::swap(&mut self.session, &mut accepted.session);
        std::mem::swap(&mut self.listener, &mut accepted._listener);
        std::mem::swap(&mut self.admission, &mut accepted._admission);
        accepted.postponed.clear();
        // Preserve the live negotiation, ledger and connection configuration.
        // The returned old transport owns its final shutdown and admission.
        Ok(self)
    }
    pub fn binding(&self) -> Binding {
        self.binding
    }
    pub fn role(&self) -> noise::Role {
        self.role
    }
    pub fn sender(&self) -> session::Sender {
        self.session.sender()
    }
    pub async fn receive(&mut self, deadline: Instant) -> Result<Received, Error> {
        timeout_at(deadline, self.receive_event())
            .await
            .map_err(|_| Error::Timeout)?
    }
    pub async fn receive_event(&mut self) -> Result<Received, Error> {
        self.session.receive().await.ok_or(Error::Closed)
    }
    pub async fn shutdown(self) {
        self.begin_shutdown().join().await;
    }
    pub fn begin_shutdown(self) -> Closing {
        Closing::new(self.session, self.admission, self.listener)
    }
    // The enclosing owner supplies authenticated participant metadata and the
    // recovered ledger. Opening-only amounts and a temporary ID are absent.
    pub fn into_accepted(
        self,
        parameters: Parameters,
        depth: Option<Depth>,
        state: Arc<State>,
        postponed: VecDeque<Received>,
    ) -> Result<Accepted, Error> {
        if postponed.len() > 65536 {
            return Err(Error::Capacity);
        }
        let data = Negotiation::restored(self.binding, parameters, depth, state)?;
        Ok(Accepted {
            session: self.session,
            data,
            postponed,
            role: self.role,
            connection_options: self.connection,
            _listener: self.listener,
            _admission: self.admission,
        })
    }
}
pub async fn connect(
    address: SocketAddr,
    binding: Binding,
    admission: &admission::Admission,
    budget: Budget,
    config: Config,
    deadline: Instant,
) -> Result<Transport, Error> {
    let options =
        crate::options::Connection::for_socket(address, noise::Role::Initiator, &config.prologue);
    Connecting::new(binding, admission, config)?
        .connect_to(address, options, budget, deadline)
        .await
}
// Returning admission belongs to initialization, before recovery and before
// the asynchronous connection attempt. This owner survives those stages.
pub struct Connecting {
    binding: Binding,
    owner: admission::Owner,
    config: Config,
}
impl Connecting {
    pub fn with_socket_cleanup(mut self, cleanup: noise::cleanup::Handle) -> Self {
        self.config.socket_cleanup = Some(cleanup);
        self
    }
    pub fn new(
        binding: Binding,
        admission: &admission::Admission,
        config: Config,
    ) -> Result<Self, Error> {
        Self::from_admitted(
            binding,
            admission.admit_returning().map_err(Error::Admission)?,
            config,
        )
    }
    pub fn from_admitted(
        binding: Binding,
        admission: admission::Returning,
        config: Config,
    ) -> Result<Self, Error> {
        let owner = admission.into_owner();
        config.validate()?;
        Ok(Self {
            binding,
            owner,
            config,
        })
    }
    pub fn binding(&self) -> Binding {
        self.binding
    }
    pub async fn connect_to(
        self,
        address: impl tokio::net::ToSocketAddrs,
        options: crate::options::Connection,
        budget: Budget,
        deadline: Instant,
    ) -> Result<Transport, Error> {
        crate::options::term_map(&options.terms())
            .validate()
            .map_err(|_| Error::Capacity)?;
        let Self {
            binding,
            owner,
            config,
        } = self;
        let connection = connecting::connect(address, &config, &options, deadline).await?;
        let session = Session::spawn(connection, budget, config.session).map_err(Error::Session)?;
        Ok(Transport {
            session,
            binding,
            role: noise::Role::Initiator,
            connection: options,
            listener: None,
            admission: owner,
        })
    }
}
pub struct Listener {
    binding: Binding,
    registration: routing::Registration,
    lease: manager::Lease,
    owner: admission::Owner,
    connection: Option<crate::options::Connection>,
}
pub enum AttachmentOutcome {
    Accepted(Box<AcceptedAttachment>),
    Rejected(Box<Listener>),
}
pub struct AcceptedAttachment {
    listener: Listener,
    transfer: routing::PendingAttachment,
    deadline: Instant,
}
impl Listener {
    // A live responder already owns admission and the exact listening socket.
    // Reserve its channel route before moving either guard. No new-channel or
    // returning admission is registered, and any preflight failure retains the
    // original transport. The caller must retain and join the old Noise owner.
    pub fn from_disconnected(retained: &mut Option<Transport>) -> Result<(Self, Session), Error> {
        let peer = retained.as_ref().ok_or(Error::Protocol)?;
        if peer.role != noise::Role::Responder || peer.session.sender().is_running() {
            return Err(Error::Protocol);
        }
        let lease = peer.listener.as_ref().ok_or(Error::Protocol)?;
        if !lease.is_live() {
            return Err(Error::Closed);
        }
        let registration = lease
            .router()
            .register(routing::Key::Reestablish {
                chain: peer.binding.chain,
                channel: peer.binding.channel,
                port: lease.local_addr().port(),
            })
            .map_err(Error::Routing)?;
        let Transport {
            session,
            binding,
            connection,
            listener,
            admission,
            ..
        } = retained.take().expect("validated retained transport");
        Ok((
            Self {
                binding,
                registration,
                lease: listener.expect("validated listener ownership"),
                owner: admission,
                connection: Some(connection),
            },
            session,
        ))
    }
    pub fn binding(&self) -> Binding {
        self.binding
    }
    pub fn listen(
        address: SocketAddr,
        binding: Binding,
        admission: &admission::Admission,
        listeners: &manager::Handle,
        router: &routing::Router,
    ) -> Result<Self, Error> {
        Self::listen_admitted(
            address,
            binding,
            admission.admit_returning().map_err(Error::Admission)?,
            listeners,
            router,
        )
    }
    pub fn listen_admitted(
        address: SocketAddr,
        binding: Binding,
        admission: admission::Returning,
        listeners: &manager::Handle,
        router: &routing::Router,
    ) -> Result<Self, Error> {
        let owner = admission.into_owner();
        let lease = listeners.acquire(address).map_err(Error::Listener)?;
        Self::registered(binding, owner, lease, router)
    }
    // Cached native responders keep retrying listen errors. Keep the admission
    // owner while waiting, but allow the caller's deadline and cancellation to
    // retire the attempt without a detached task or a busy loop.
    pub async fn listen_admitted_until(
        address: SocketAddr,
        binding: Binding,
        admission: admission::Returning,
        listeners: &manager::Handle,
        router: &routing::Router,
        deadline: Instant,
    ) -> Result<Self, Error> {
        let owner = admission.into_owner();
        let lease = listen::cached(|| listeners.acquire(address), deadline).await?;
        Self::registered(binding, owner, lease, router)
    }
    fn registered(
        binding: Binding,
        owner: admission::Owner,
        lease: manager::Lease,
        router: &routing::Router,
    ) -> Result<Self, Error> {
        let registration = router
            .register(routing::Key::Reestablish {
                chain: binding.chain,
                channel: binding.channel,
                port: lease.local_addr().port(),
            })
            .map_err(Error::Routing)?;
        Ok(Self {
            binding,
            registration,
            lease,
            owner,
            connection: None,
        })
    }
    pub fn with_connection_options(
        mut self,
        options: crate::options::Connection,
    ) -> Result<Self, Error> {
        crate::options::term_map(&options.terms())
            .validate()
            .map_err(|_| Error::Capacity)?;
        self.connection = Some(options);
        Ok(self)
    }
    pub fn local_addr(&self) -> SocketAddr {
        self.lease.local_addr()
    }
    pub async fn receive_attachment(&mut self) -> Result<routing::Request, Error> {
        tokio::select! {
            _ = self.lease.closed() => Err(Error::Closed),
            request = self.registration.receive() => request.ok_or(Error::Closed),
        }
    }
    pub fn attach_request(
        mut self,
        request: routing::Request,
        deadline: Instant,
    ) -> Result<AttachmentOutcome, Error> {
        let expected = routing::Query::Reestablish {
            chain: self.binding.chain,
            channel: self.binding.channel,
            port: self.local_addr().port(),
        };
        if request.query() != expected {
            request.reject(routing::Rejection::InvalidAttach);
            return Ok(AttachmentOutcome::Rejected(Box::new(self)));
        }
        let transfer = match self.registration.accept(request) {
            Ok(transfer) => transfer,
            // A postponed request may have expired or belong to a retired
            // registration. Reject that attempt without losing our live route.
            // A closed router or a consumed registration is still terminal.
            Err(routing::Error::WrongOwner | routing::Error::Closed)
                if self.registration.is_live() && self.lease.is_live() =>
            {
                return Ok(AttachmentOutcome::Rejected(Box::new(self)));
            }
            Err(error) => return Err(Error::Routing(error)),
        };
        Ok(AttachmentOutcome::Accepted(Box::new(AcceptedAttachment {
            listener: self,
            transfer,
            deadline,
        })))
    }
    pub async fn wait(mut self, deadline: Instant) -> Result<(Transport, Received), Error> {
        loop {
            let request = timeout_at(deadline, self.receive_attachment())
                .await
                .map_err(|_| Error::Timeout)??;
            match self.attach_request(request, deadline)? {
                AttachmentOutcome::Accepted(attachment) => return attachment.receive().await,
                AttachmentOutcome::Rejected(listener) => self = *listener,
            }
        }
    }
}
impl AcceptedAttachment {
    pub async fn receive(self) -> Result<(Transport, Received), Error> {
        let attached = timeout_at(self.deadline, self.transfer.wait())
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(Error::Routing)?;
        let listener = self.listener;
        let connection = listener.connection.clone().unwrap_or_else(|| {
            crate::options::Connection::for_socket(
                listener.local_addr(),
                noise::Role::Responder,
                listener.lease.prologue(),
            )
        });
        Ok((
            Transport {
                session: attached.session,
                binding: listener.binding,
                role: noise::Role::Responder,
                connection,
                listener: Some(listener.lease),
                admission: listener.owner,
            },
            attached.first,
        ))
    }
}
