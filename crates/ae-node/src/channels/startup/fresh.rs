use super::*;
use crate::channels::inputs;
use ae_channels::startup::init::{self, CheckError, Ports};
use ae_channels::{admission, options};

pub(super) mod start;
pub use start::{Settings, StartError, Started};

#[derive(Debug)]
pub enum Fault {
    Route,
    Unavailable,
    Timeout,
    Account(inputs::Error),
}
pub type Error = CheckError<Fault>;

#[derive(Debug)]
pub enum AdmissionError {
    Check(Error),
    Admission(admission::Error),
    Normalization(init::Error),
}
pub struct Admitted<L> {
    startup: Prepared<L>,
    options: options::Map,
    admission: admission::New,
}
pub struct Parts<L> {
    pub startup: Prepared<L>,
    pub options: options::Map,
    pub admission: admission::New,
}
impl<L> Admitted<L> {
    pub fn options(&self) -> &options::Map {
        &self.options
    }
    // Keep startup through FSM initialization. The admitted owner is transferred
    // into Connecting::from_admitted or Responder::listen_admitted, then retained
    // by the running channel service. Neither transfer repeats admission.
    pub fn into_parts(self) -> Parts<L> {
        Parts {
            startup: self.startup,
            options: self.options,
            admission: self.admission,
        }
    }
}

struct Context<'a> {
    parent: &'a runtime::Handle,
    expected: &'a Weak<chain::Importer>,
    ports: &'a Ports,
    configuration: Option<&'a crate::configuration::channels::Live>,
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
        let live = self
            .configuration
            .and_then(crate::configuration::channels::Live::client)
            .map(|c| c.channel_policy())
            .transpose()
            .map_err(|_| Fault::Unavailable)?;
        Ok(live.as_ref().map_or(self.ports, |p| &p.ports).allows(port))
    }
}

impl<L> Prepared<L> {
    pub async fn admit_fresh(
        self,
        ports: &Ports,
        admission: &admission::Admission,
        limits: inputs::Limits,
        deadline: Instant,
    ) -> Result<Admitted<L>, AdmissionError> {
        self.admit_fresh_configured(ports, admission, limits, deadline, None)
            .await
    }
    pub(super) async fn admit_fresh_configured(
        self,
        ports: &Ports,
        admission: &admission::Admission,
        limits: inputs::Limits,
        deadline: Instant,
        configuration: Option<&crate::configuration::channels::Live>,
    ) -> Result<Admitted<L>, AdmissionError> {
        self.check_fresh_configured(ports, limits, deadline, configuration)
            .await
            .map_err(AdmissionError::Check)?;
        let admitted = match configuration.and_then(crate::configuration::channels::Live::client) {
            Some(c) => {
                let policy = c
                    .channel_policy()
                    .map_err(|_| AdmissionError::Check(CheckError::Context(Fault::Unavailable)))?;
                admission.admit_new_with_limit(policy.limit())
            }
            None => admission.admit_new(),
        }
        .map_err(AdmissionError::Admission)?;
        let options =
            init::normalize(&self.parsed.options).map_err(AdmissionError::Normalization)?;
        if !self.is_current() {
            return Err(AdmissionError::Check(CheckError::Context(
                Fault::Unavailable,
            )));
        }
        if deadline <= Instant::now() {
            return Err(AdmissionError::Check(CheckError::Context(Fault::Timeout)));
        }
        Ok(Admitted {
            startup: self,
            options,
            admission: admitted,
        })
    }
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
        self.check_fresh_configured(ports, limits, deadline, None)
            .await
    }
    async fn check_fresh_configured(
        &self,
        ports: &Ports,
        limits: inputs::Limits,
        deadline: Instant,
        configuration: Option<&crate::configuration::channels::Live>,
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
            configuration,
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
