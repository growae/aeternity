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
        let genesis = *opening.negotiation().chain_hash();
        let owner = AccountPublicKey(opening.negotiation().parameters().initiator);
        let mut dependencies = Dependencies::new(self, genesis, limits, deadline)?;
        let nonce = if options.nonce.is_none() {
            Some(dependencies.nonce(owner).await?)
        } else {
            None
        };
        let captured = dependencies
            .capture(updates::Block::Policy(policy.clone()), None)
            .await?;
        let mut progress = funding::prepare_raw(
            opening.negotiation(),
            options,
            &captured.context,
            |_| nonce.ok_or(funding::Error::NonceUnavailable),
            limits.create,
        )
        .map_err(Error::Create)?;
        loop {
            dependencies.check()?;
            progress = match progress {
                funding::CreateProgress::Complete(request) => return Ok(*request),
                funding::CreateProgress::Price(pricing) => {
                    let price = dependencies.pool_price().await?;
                    pricing.resume(&price).map_err(Error::Create)?
                }
            };
        }
    }
}
