// aesc_session_noise reestablish routing and restored transport ownership.
// Copyright (c) Aeternity developers. ISC notice: repository LICENSE.
use super::*;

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
        timeout_at(deadline, self.session.receive())
            .await
            .map_err(|_| Error::Timeout)?
            .ok_or(Error::Closed)
    }
    pub async fn shutdown(self) {
        self.session.shutdown().await;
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
        if parameters.channel_reserve.as_bytes().len() > 4096
            || parameters.lock_period.as_bytes().len() > 4096
            || depth
                .as_ref()
                .is_some_and(|d| d.value.as_bytes().len() > 4096)
            || postponed.len() > 65536
        {
            return Err(Error::Capacity);
        }
        let (_, signed) = state.latest_signed().map_err(Error::State)?;
        if ae_execution::channels::channel_key(signed).map_err(|_| Error::Protocol)?
            != self.binding.channel
        {
            return Err(Error::Protocol);
        }
        Ok(Accepted {
            session: self.session,
            data: Negotiation {
                chain: self.binding.chain,
                temporary: None,
                terms: None,
                parameters,
                restored_channel: Some(self.binding.channel),
                depth,
                ledger: state,
            },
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
    let owner = admit(admission)?;
    config.validate()?;
    let deadline = until(config.connect_timeout, deadline);
    let socket = timeout_at(deadline, TcpStream::connect(address))
        .await
        .map_err(|_| Error::Timeout)?
        .map_err(Error::Io)?;
    let connection = Connection::handshake(
        socket,
        noise::Role::Initiator,
        &config.prologue,
        config.codec,
        deadline,
    )
    .await
    .map_err(Error::Connection)?;
    let session = Session::spawn(connection, budget, config.session).map_err(Error::Session)?;
    Ok(Transport {
        session,
        binding,
        role: noise::Role::Initiator,
        connection: crate::options::Connection::for_socket(
            address,
            noise::Role::Initiator,
            &config.prologue,
        ),
        listener: None,
        admission: owner,
    })
}
pub struct Listener {
    binding: Binding,
    registration: routing::Registration,
    lease: manager::Lease,
    owner: admission::Owner,
}
impl Listener {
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
        let owner = admit(admission)?;
        let lease = listeners.acquire(address).map_err(Error::Listener)?;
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
        })
    }
    pub fn local_addr(&self) -> SocketAddr {
        self.lease.local_addr()
    }
    pub async fn wait(mut self, deadline: Instant) -> Result<(Transport, Received), Error> {
        let request = tokio::select! {
            _ = self.lease.closed() => return Err(Error::Closed),
            request = timeout_at(deadline, self.registration.receive()) => {
                request.map_err(|_| Error::Timeout)?.ok_or(Error::Closed)?
            }
        };
        let expected = routing::Query::Reestablish {
            chain: self.binding.chain,
            channel: self.binding.channel,
            port: self.local_addr().port(),
        };
        if request.query() != expected {
            request.reject(routing::Rejection::InvalidAttach);
            return Err(Error::Protocol);
        }
        let attached = timeout_at(
            deadline,
            self.registration
                .accept(request)
                .map_err(Error::Routing)?
                .wait(),
        )
        .await
        .map_err(|_| Error::Timeout)?
        .map_err(Error::Routing)?;
        let connection = crate::options::Connection::for_socket(
            self.local_addr(),
            noise::Role::Responder,
            self.lease.prologue(),
        );
        Ok((
            Transport {
                session: attached.session,
                binding: self.binding,
                role: noise::Role::Responder,
                connection,
                listener: Some(self.lease),
                admission: self.owner,
            },
            attached.first,
        ))
    }
}
