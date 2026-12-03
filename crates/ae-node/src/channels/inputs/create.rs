use super::*;

impl runtime::Handle {
    pub async fn prepare_channel_create_raw(
        &self,
        opening: &Accepted,
        options: &funding::RawOptions,
        policy: &funding::pin::Policy,
        limits: Limits,
        deadline: Instant,
    ) -> Result<funding::CreateRequest, Error> {
        if deadline <= Instant::now() {
            return Err(Error::Timeout);
        }
        if opening.role() != Role::Initiator {
            return Err(Error::Create(funding::Error::WrongRole));
        }
        limits.weight()?;
        policy.normalize().map_err(Error::Pin)?;
        let parent = self.clone().without_http();
        let importer = parent
            .importer()
            .ok_or(Error::Node(watch::Error::Unavailable))?;
        let expected = Arc::downgrade(&importer);
        watch::live(&parent, &expected).map_err(Error::Node)?;
        let genesis = *opening.negotiation().chain_hash();
        let owner = AccountPublicKey(opening.negotiation().parameters().initiator);
        let mut source = None;
        // Native tx_defaults selects the account nonce before pick_onchain_env.
        // An explicit nonce bypasses both the account and the pool index read.
        let nonce = if options.nonce.is_none() {
            let account = parent
                .channel_account(genesis, owner, limits, deadline)
                .await?;
            watch::live(&parent, &expected).map_err(Error::Node)?;
            Some(if account.authorization().is_some() {
                funding::NextNonce::Generalized
            } else {
                let request = pool(&parent, &mut source)?
                    .account_nonce(owner, account.nonce().clone(), Strategy::Max, limits.pool)
                    .map_err(Error::Pool)?;
                let value = timeout_at(deadline, request)
                    .await
                    .map_err(|_| Error::Timeout)?
                    .map_err(Error::Pool)?
                    .value;
                check_pool(&parent, &source)?;
                funding::NextNonce::Basic(value)
            })
        } else {
            None
        };
        watch::live(&parent, &expected).map_err(Error::Node)?;
        let captured = parent
            .capture_channel_inputs(
                Capture {
                    genesis,
                    owner,
                    need_nonce: false,
                    need_price: false,
                    block: updates::Block::Policy(policy.clone()),
                    channel: None,
                },
                limits,
                deadline,
            )
            .await?;
        watch::live(&parent, &expected).map_err(Error::Node)?;
        check_pool(&parent, &source)?;
        let mut progress = funding::prepare_raw(
            opening.negotiation(),
            options,
            &captured.context,
            |_| nonce.ok_or(funding::Error::NonceUnavailable),
            limits.create,
        )
        .map_err(Error::Create)?;
        loop {
            watch::live(&parent, &expected).map_err(Error::Node)?;
            check_pool(&parent, &source)?;
            if deadline <= Instant::now() {
                return Err(Error::Timeout);
            }
            progress = match progress {
                funding::CreateProgress::Complete(request) => return Ok(*request),
                funding::CreateProgress::Price(pricing) => {
                    let request = pool(&parent, &mut source)?
                        .bounded_miner_gas_price(limits.create.integer_bytes)
                        .map_err(Error::Pool)?;
                    let price = timeout_at(deadline, request)
                        .await
                        .map_err(|_| Error::Timeout)?
                        .map_err(Error::Pool)?
                        .value;
                    watch::live(&parent, &expected).map_err(Error::Node)?;
                    check_pool(&parent, &source)?;
                    pricing.resume(&price).map_err(Error::Create)?
                }
            };
        }
    }
}
