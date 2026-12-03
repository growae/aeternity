use super::*;
use crate::channels::inputs;
use ae_channels::startup::init::{self, CheckError, Ports};

#[derive(Debug)]
pub enum Fault {
    Route,
    Unavailable,
    Timeout,
    Account(inputs::Error),
}
pub type Error = CheckError<Fault>;

struct Context<'a> {
    parent: &'a runtime::Handle,
    expected: &'a Weak<chain::Importer>,
    ports: &'a Ports,
    limits: inputs::Limits,
    deadline: Instant,
}
impl init::Context for Context<'_> {
    type Fault = Fault;
    async fn account(&mut self, key: [u8; 32]) -> Result<bool, Fault> {
        current(self.parent, self.expected).ok_or(Fault::Unavailable)?;
        let exists = self
            .parent
            .channel_account_exists(
                self.parent.information.channel_watches.identity.genesis.0,
                AccountPublicKey(key),
                self.limits,
                self.deadline,
            )
            .await
            .map_err(Fault::Account)?;
        current(self.parent, self.expected).ok_or(Fault::Unavailable)?;
        Ok(exists)
    }
    async fn port(&mut self, port: &BigInt) -> Result<bool, Fault> {
        current(self.parent, self.expected).ok_or(Fault::Unavailable)?;
        Ok(self.ports.allows(port))
    }
}

impl<L> Prepared<L> {
    // Reestablishment and a live actor have different native entry paths. This
    // checks only a fresh query, retaining this owner's admission lease while
    // account reads run on the node's bounded executor. Each lookup uses current
    // chain state, just as the sequential native get_account calls do.
    pub async fn check_fresh(
        &self,
        ports: &Ports,
        limits: inputs::Limits,
        deadline: Instant,
    ) -> Result<(), Error> {
        if !matches!(self.target, Target::Fresh) {
            return Err(CheckError::Context(Fault::Route));
        }
        if deadline <= Instant::now() {
            return Err(CheckError::Context(Fault::Timeout));
        }
        if !self.is_current() {
            return Err(CheckError::Context(Fault::Unavailable));
        }
        let mut context = Context {
            parent: &self.parent,
            expected: &self.importer,
            ports,
            limits,
            deadline,
        };
        let mut observed = self.parent.clone().without_http();
        let checked = init::check(
            &self.parsed.options,
            &self.parsed.handler.port,
            &mut context,
        );
        tokio::pin!(checked);
        loop {
            tokio::select! {
                biased;
                result = &mut checked => {
                    result?;
                    if !self.is_current() { return Err(CheckError::Context(Fault::Unavailable)); }
                    return Ok(());
                },
                _ = sleep_until(deadline) => return Err(CheckError::Context(Fault::Timeout)),
                changed = observed.changed() => {
                    if changed.is_err() || !self.is_current() { return Err(CheckError::Context(Fault::Unavailable)); }
                }
            }
        }
    }
}
