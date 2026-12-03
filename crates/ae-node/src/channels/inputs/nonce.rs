// aesc_fsm:get_nonce followed by aec_next_nonce:pick_for_account(max).
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
use super::*;
use ae_state::accounts::Account;
use std::future::Future;

trait Source: Send {
    fn account(&mut self) -> impl Future<Output = Result<Account, Error>> + Send;
    fn pool(&mut self, state: Unsigned) -> impl Future<Output = Result<Unsigned, Error>> + Send;
}
async fn select(source: &mut impl Source) -> Result<funding::NextNonce, Error> {
    let account = source.account().await?;
    if account.authorization().is_some() {
        return Ok(funding::NextNonce::Generalized);
    }
    // The next-nonce helper reads the account again, independently of the
    // FSM's type check. Its missing-account failure has a different meaning.
    let account = source.account().await.map_err(|error| match error {
        Error::Read(preparation::Error::Account(ae_chain::account::Error::AccountNotFound)) => {
            Error::NonceAccountNotFound
        }
        other => other,
    })?;
    if account.authorization().is_some() {
        return Ok(funding::NextNonce::Generalized);
    }
    source
        .pool(account.nonce().clone())
        .await
        .map(funding::NextNonce::Basic)
}
struct Bound<'a> {
    dependencies: &'a mut Dependencies,
    owner: AccountPublicKey,
}
impl Source for Bound<'_> {
    async fn account(&mut self) -> Result<Account, Error> {
        self.dependencies.account(self.owner).await
    }
    async fn pool(&mut self, state: Unsigned) -> Result<Unsigned, Error> {
        self.dependencies.pool_nonce(self.owner, state).await
    }
}
pub(super) async fn resolve(
    dependencies: &mut Dependencies,
    owner: AccountPublicKey,
) -> Result<funding::NextNonce, Error> {
    select(&mut Bound {
        dependencies,
        owner,
    })
    .await
}

#[cfg(test)]
mod tests;
