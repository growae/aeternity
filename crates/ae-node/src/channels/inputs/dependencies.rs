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
        self.check()?;
        let account = self
            .parent
            .channel_account(self.genesis, owner, self.limits, self.deadline)
            .await?;
        self.check()?;
        if account.authorization().is_some() {
            return Ok(funding::NextNonce::Generalized);
        }
        let pending = pool(&self.parent, &mut self.source)?
            .account_nonce(
                owner,
                account.nonce().clone(),
                Strategy::Max,
                self.limits.pool,
            )
            .map_err(Error::Pool)?;
        let value = timeout_at(self.deadline, pending)
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(Error::Pool)?
            .value;
        self.check()?;
        Ok(funding::NextNonce::Basic(value))
    }
    pub(in crate::channels) async fn capture(
        &self,
        block: updates::Block,
        channel: Option<[u8; 32]>,
    ) -> Result<Inputs, Error> {
        self.check()?;
        let captured = self
            .parent
            .capture_channel_inputs(
                Capture {
                    genesis: self.genesis,
                    owner: AccountPublicKey([0; 32]),
                    need_nonce: false,
                    need_price: false,
                    block,
                    channel,
                },
                self.limits,
                self.deadline,
            )
            .await?;
        self.check()?;
        Ok(captured)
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
                    let pending = pool(&self.parent, &mut self.source)?
                        .bounded_miner_gas_price(self.limits.create.integer_bytes)
                        .map_err(Error::Pool)?;
                    let value = timeout_at(self.deadline, pending)
                        .await
                        .map_err(|_| Error::Timeout)?
                        .map_err(Error::Pool)?
                        .value;
                    self.check()?;
                    self.work(move || pricing.resume(&value))
                        .await?
                        .map_err(Error::Create)?
                }
            };
        }
    }
}
