use super::*;

pub(super) fn pool<'a>(
    parent: &runtime::Handle,
    source: &'a mut Option<worker::Client>,
) -> Result<&'a worker::Client, Error> {
    if source.is_none() {
        *source = Some(
            parent
                .worker_bindings()
                .and_then(|b| b.admission.current())
                .ok_or(Error::Node(watch::Error::Unavailable))?
                .client,
        );
    }
    check_pool(parent, source)?;
    Ok(source.as_ref().unwrap())
}
pub(super) fn check_pool(
    parent: &runtime::Handle,
    source: &Option<worker::Client>,
) -> Result<(), Error> {
    if let Some(source) = source
        && parent
            .worker_bindings()
            .and_then(|b| b.admission.current())
            .is_none_or(|p| !p.client.same_worker(source))
    {
        return Err(Error::Node(watch::Error::Unavailable));
    }
    Ok(())
}

pub(in crate::channels) struct Dependencies {
    parent: runtime::Handle,
    expected: std::sync::Weak<ae_sync::chain::Importer>,
    source: Option<worker::Client>,
    genesis: [u8; 32],
    limits: Limits,
    deadline: Instant,
}
impl Dependencies {
    pub(in crate::channels) fn new(
        parent: &runtime::Handle,
        genesis: [u8; 32],
        limits: Limits,
        deadline: Instant,
    ) -> Result<Self, Error> {
        limits.weight()?;
        let parent = parent.clone().without_http();
        let importer = parent
            .importer()
            .ok_or(Error::Node(watch::Error::Unavailable))?;
        let this = Self {
            parent,
            expected: Arc::downgrade(&importer),
            source: None,
            genesis,
            limits,
            deadline,
        };
        this.check()?;
        Ok(this)
    }
    pub(in crate::channels) fn check(&self) -> Result<(), Error> {
        watch::live(&self.parent, &self.expected).map_err(Error::Node)?;
        check_pool(&self.parent, &self.source)?;
        if self.deadline <= Instant::now() {
            return Err(Error::Timeout);
        }
        Ok(())
    }
    pub(in crate::channels) async fn nonce(
        &mut self,
        owner: AccountPublicKey,
    ) -> Result<funding::NextNonce, Error> {
        nonce::resolve(self, owner).await
    }
    pub(super) async fn account(
        &self,
        owner: AccountPublicKey,
    ) -> Result<ae_state::accounts::Account, Error> {
        self.check()?;
        let account = self
            .parent
            .channel_account(self.genesis, owner, self.limits, self.deadline)
            .await?;
        self.check()?;
        Ok(account)
    }
    pub(super) async fn pool_nonce(
        &mut self,
        owner: AccountPublicKey,
        state: Unsigned,
    ) -> Result<Unsigned, Error> {
        self.check()?;
        let pending = pool(&self.parent, &mut self.source)?
            .account_nonce(owner, state, Strategy::Max, self.limits.pool)
            .map_err(Error::Pool)?;
        let value = timeout_at(self.deadline, pending)
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(Error::Pool)?
            .value;
        self.check()?;
        Ok(value)
    }
    pub(in crate::channels) async fn pool_price(&mut self) -> Result<Unsigned, Error> {
        self.check()?;
        let pending = pool(&self.parent, &mut self.source)?
            .bounded_miner_gas_price(self.limits.create.integer_bytes)
            .map_err(Error::Pool)?;
        let value = timeout_at(self.deadline, pending)
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(Error::Pool)?
            .value;
        self.check()?;
        Ok(value)
    }
    pub(in crate::channels) async fn capture(
        &self,
        block: updates::Block,
    ) -> Result<Inputs, Error> {
        self.check()?;
        let captured = self
            .parent
            .capture_channel_inputs(
                Capture {
                    genesis: self.genesis,
                    block,
                },
                self.limits,
                self.deadline,
            )
            .await?;
        self.check()?;
        Ok(captured)
    }
    async fn read(&self, requested: Read) -> Result<ReadReply, Error> {
        self.check()?;
        let bound = self.parent.information.channel_watches.clone();
        if self.genesis != bound.identity.genesis.0 {
            return Err(Error::Genesis);
        }
        let database = bound
            .database
            .upgrade()
            .ok_or(Error::Node(watch::Error::Unavailable))?;
        let limits = self.limits.reads;
        self.work(move || {
            let view = database
                .view()
                .map_err(|e| Error::Node(watch::Error::Storage(e)))?;
            if view.identity() != &bound.identity {
                return Err(Error::Node(watch::Error::Unavailable));
            }
            let reader = preparation::Reader::new(&view, limits).map_err(Error::Read)?;
            match requested {
                Read::Current => reader
                    .current()
                    .map(ReadReply::Current)
                    .map_err(Error::Read),
                Read::Channel(channel) => reader
                    .channel(channel)
                    .map(|c| ReadReply::Round(c.map(|c| c.round)))
                    .map_err(Error::Read),
            }
        })
        .await?
    }
    pub(in crate::channels) async fn current(&self) -> Result<preparation::Block, Error> {
        match self.read(Read::Current).await? {
            ReadReply::Current(block) => Ok(block),
            _ => unreachable!(),
        }
    }
    pub(in crate::channels) async fn ttl(
        &self,
        progress: ae_channels::unilateral::ttl::Progress,
    ) -> Result<ae_channels::unilateral::RawTtl, Error> {
        use ae_channels::unilateral::ttl::Progress;
        match progress {
            Progress::Ready(value) => Ok(value),
            Progress::Height(next) => next
                .resume(&self.current().await?.height.into())
                .map_err(Error::Create),
        }
    }
    pub(in crate::channels) async fn channel_round(
        &self,
        channel: [u8; 32],
    ) -> Result<Option<Unsigned>, Error> {
        match self.read(Read::Channel(channel)).await? {
            ReadReply::Round(round) => Ok(round),
            _ => unreachable!(),
        }
    }
    // Constructors, proofs, iteration rebuilds and final serialization stay on
    // the bounded blocking executor. Each result is fenced before reuse.
    pub(in crate::channels) async fn work<T: Send + 'static>(
        &self,
        operation: impl FnOnce() -> T + Send + 'static,
    ) -> Result<T, Error> {
        self.check()?;
        let importer = self
            .expected
            .upgrade()
            .ok_or(Error::Node(watch::Error::Unavailable))?;
        let work = timeout_at(self.deadline, importer.service_work_wait(64 << 20))
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(|e| Error::Node(watch::Error::Importer(e)))?;
        let pending = work
            .submit(operation)
            .map_err(|e| Error::Node(watch::Error::Importer(e)))?;
        let result = timeout_at(self.deadline, pending.wait())
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(|e| Error::Node(watch::Error::Importer(e)))?;
        self.check()?;
        Ok(result)
    }
    pub(in crate::channels) async fn price(
        &mut self,
        mut progress: funding::pricing::Progress,
    ) -> Result<ae_tx::Transaction, Error> {
        loop {
            self.check()?;
            progress = match progress {
                funding::pricing::Progress::Complete(tx) => return Ok(*tx),
                funding::pricing::Progress::Price(pricing) => {
                    let before = self.current().await?;
                    let value = self.pool_price().await?;
                    // Native also reads the top for its fee-gas divisor after
                    // the pool reply, even though plain transactions do not use
                    // the resulting update gas price. Preserve read failures.
                    self.current().await?;
                    self.work(move || {
                        pricing.resume_at(&value, &before.height.into(), before.protocol)
                    })
                    .await?
                    .map_err(Error::Create)?
                }
            };
        }
    }
}

enum Read {
    Current,
    Channel([u8; 32]),
}
enum ReadReply {
    Current(preparation::Block),
    Round(Option<Unsigned>),
}
