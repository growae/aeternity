use super::*;

// A live transport whose opening messages have not yet been validated. This
// lets an enclosing owner report/log each original callback before handoff.
pub struct Pending {
    pub(super) channel: Accepted,
    pub(super) first: Option<Received>,
    pub(super) checked: bool,
    pub(super) deadline: Instant,
    pub(super) maximum: usize,
}
impl Pending {
    pub fn negotiation(&self) -> &Negotiation {
        self.channel.negotiation()
    }
    pub async fn shutdown(self) {
        let Self { channel, first, .. } = self;
        drop(first);
        channel.shutdown().await;
    }
    pub fn sender(&self) -> session::Sender {
        self.channel.sender()
    }
    pub fn temporary_id(&self) -> Option<[u8; 32]> {
        self.channel.data.temporary_id()
    }
    pub fn open(&mut self, temporary: [u8; 32]) -> Result<Message<'_>, Error> {
        if self.channel.role != noise::Role::Initiator || self.checked {
            return Err(Error::Protocol);
        }
        self.channel.data.open(temporary)
    }
    pub fn accept(&self) -> Result<Message<'_>, Error> {
        if self.channel.role != noise::Role::Responder || !self.checked {
            return Err(Error::Protocol);
        }
        self.channel.data.accept()
    }
    pub fn check_open(&mut self, message: &codec::Open<'_>) -> Result<(), Error> {
        if self.channel.role != noise::Role::Responder || self.checked {
            return Err(Error::Protocol);
        }
        self.channel.data.receive_open(message)?;
        self.checked = true;
        Ok(())
    }
    pub fn check_accept(&mut self, message: &codec::Accept<'_>) -> Result<(), Error> {
        if self.channel.role != noise::Role::Initiator || self.checked {
            return Err(Error::Protocol);
        }
        self.channel.data.receive_accept(message)?;
        self.checked = true;
        Ok(())
    }
    pub async fn receive(&mut self) -> Option<Received> {
        if let Some(first) = self.first.take() {
            Some(first)
        } else {
            self.channel.session.receive().await
        }
    }
    pub fn postpone(&mut self, frame: Received) -> Result<(), Error> {
        if self.channel.postponed.len() >= self.maximum {
            return Err(Error::Capacity);
        }
        self.channel.postponed.push_back(frame);
        Ok(())
    }
    pub fn finish(self) -> Result<Accepted, Error> {
        if !self.checked {
            return Err(Error::Protocol);
        }
        Ok(self.channel)
    }
}

pub async fn connect(
    address: SocketAddr,
    setup: Setup,
    admission: &admission::Admission,
    budget: Budget,
    config: Config,
    deadline: Instant,
) -> Result<Pending, Error> {
    Connecting::new(setup, admission, config)?
        .connect(address, budget, deadline)
        .await
}
pub struct Connecting {
    owner: admission::Owner,
    config: Config,
    data: Negotiation,
}
impl Connecting {
    pub fn participants(&self) -> ([u8; 32], [u8; 32]) {
        (
            self.data.parameters.initiator,
            self.data.parameters.responder,
        )
    }
    pub fn new(
        setup: Setup,
        admission: &admission::Admission,
        config: Config,
    ) -> Result<Self, Error> {
        Self::from_admitted(
            setup,
            admission.admit_new().map_err(Error::Admission)?,
            config,
        )
    }
    pub fn from_admitted(
        setup: Setup,
        admission: admission::New,
        config: Config,
    ) -> Result<Self, Error> {
        let owner = admission.into_owner();
        config.validate()?;
        let data = Negotiation::new(setup, noise::Role::Initiator)?;
        Ok(Self {
            owner,
            config,
            data,
        })
    }
    pub fn ledger(&self) -> Arc<State> {
        self.data.ledger_snapshot()
    }
    pub fn chain_hash(&self) -> [u8; 32] {
        *self.data.chain_hash()
    }
    pub fn postponed_messages(&self) -> usize {
        self.config.postponed_messages
    }
    pub async fn connect(
        self,
        address: SocketAddr,
        budget: Budget,
        deadline: Instant,
    ) -> Result<Pending, Error> {
        let options = crate::options::Connection::for_socket(
            address,
            noise::Role::Initiator,
            &self.config.prologue,
        );
        self.connect_to(address, options, budget, deadline).await
    }
    // Keep the original host/port/noise terms through opening and cache. Host
    // resolution runs inside the owned connection operation, after FSM init.
    pub async fn connect_to(
        self,
        address: impl tokio::net::ToSocketAddrs,
        options: crate::options::Connection,
        budget: Budget,
        deadline: Instant,
    ) -> Result<Pending, Error> {
        crate::options::term_map(&options.terms())
            .validate()
            .map_err(|_| Error::Capacity)?;
        let Self {
            owner,
            config,
            data,
        } = self;
        let connect_deadline = until(config.connect_timeout, deadline);
        let socket = timeout_at(connect_deadline, TcpStream::connect(address))
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(Error::Io)?;
        let connection = Connection::handshake(
            socket,
            noise::Role::Initiator,
            &config.prologue,
            config.codec,
            connect_deadline,
        )
        .await
        .map_err(Error::Connection)?;
        let session = Session::spawn(connection, budget, config.session).map_err(Error::Session)?;
        Ok(Pending {
            first: None,
            checked: false,
            deadline,
            maximum: config.postponed_messages,
            channel: Accepted {
                session,
                data,
                postponed: VecDeque::new(),
                role: noise::Role::Initiator,
                connection_options: options,
                _listener: None,
                _admission: owner,
            },
        })
    }
}
