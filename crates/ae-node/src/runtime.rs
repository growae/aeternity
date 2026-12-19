// Checked family dispatch composes the actual owners. It neither reopens the
// database nor rebuilds the historical execution configuration during launch.
use crate::configuration::resolution::ApplicationMode;
use crate::{
    bootstrap::configured::{self, hyperchain as hc, pow as configured_pow},
    configuration::consensus::Kind,
    http, hyperchain, pow,
};
use ae_protocol::{ConsensusAlgorithm, ConsensusType};
use ae_sync::{
    chain::{
        self,
        hyperchain::conductor,
        pow::{generator, group},
    },
    observe,
    runtime::connection,
};
use ae_vm_fate::maps::order::Otp26;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
mod configuration;
mod launch;
mod metrics;
pub(crate) struct Information {
    pub network: ae_protocol::NetworkProfile,
    pub channel_services: crate::channels::application::Handle,
    pub monitoring: Option<crate::monitor::Handle>,
    pub monitoring_log: Option<crate::operational_log::Handle>,
    pub development: Option<crate::dev_mode::Handle>,
    pub channel_registry: Arc<crate::channels::registry::Hub>,
    pub channel_authentication: Arc<crate::channels::authentication::Bound>,
    pub channel_watches: Arc<crate::channels::watch::Bound>,
    pub channel_cache: Arc<crate::channels::cache::Hub>,
    pub configuration: Option<crate::configuration::updates::Client>,
    pub peer_analytics_enabled: Result<bool, crate::configuration::resolution::Error>,
    pub construction: http::construction::service::Bound,
    pub dry_run: Arc<http::dry_run::service::Bound>,
    pub http_cache: Arc<crate::configuration::http::cache::Policy>,
    pub http_specification: http::specification::Cache,
    pub gas_reporting: Result<
        Arc<crate::configuration::http::GasReporting>,
        crate::configuration::resolution::Error,
    >,
    pub gas_cache: Arc<chain::query::gas_prices::Cache>,
    pub protocol_parameters: http::parameters::Bound,
    pub hyperchain_contracts: Option<ae_hyperchain::consensus_contract::Contracts>,
    pub block_gas_limit: ae_types::Unsigned,
    pub started: std::time::Instant,
    pub build: ae_sync::peer::info::Metadata,
    pub expected_mine_rate: crate::configuration::chain::mine_rate::Input,
    pub order: Otp26,
    pub currency:
        Result<Arc<crate::configuration::currency::Plan>, crate::configuration::currency::Error>,
}
pub use launch::{Automatic, Cuckoo, Hyperchain, OnDemand, Settings, StartError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Family {
    Cuckoo,
    OnDemand,
    Hyperchain,
}
impl Family {
    fn from_algorithm(algorithm: ConsensusAlgorithm) -> Self {
        match algorithm {
            ConsensusAlgorithm::Cuckoo => Self::Cuckoo,
            ConsensusAlgorithm::OnDemand => Self::OnDemand,
            ConsensusAlgorithm::Hyperchain => Self::Hyperchain,
        }
    }
}
#[derive(Clone, Default)]
pub struct PowPreparation {
    // None uses the resolved governance setting. Some is an explicit embedding
    // override; the active rule, not the unused configuration, is reported.
    pub micro_cycle_ms: Option<u64>,
    pub body: ae_chain::admission::Limits,
    // Some supplies the complete checked rule policy. Otherwise micro_cycle_ms
    // and body select the defaults derived from this exact opened chain.
    pub rules: Option<ae_chain::key::Rules>,
    pub importer: chain::Config,
    pub snapshots: ae_storage::snapshots::Config,
}
#[derive(Clone, Default)]
pub struct Preparation {
    pub pow: PowPreparation,
    pub hyperchain: hc::Limits,
}
#[derive(Debug)]
pub enum PrepareError {
    Binding,
    UnsupportedSchedule,
    Pow(configured_pow::Error),
    Hyperchain(hc::Error),
}
pub struct PrepareFailure {
    pub error: PrepareError,
    pub open: configured::Open,
}
impl std::fmt::Debug for PrepareFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FamilyPrepareFailure")
            .field("error", &self.error)
            .finish_non_exhaustive()
    }
}
enum PreparedInner {
    Pow(Box<configured_pow::Prepared>),
    Hyperchain(Box<hc::Prepared>),
}
pub struct Prepared(
    PreparedInner,
    Option<metrics::Settings>,
    Option<crate::configuration::updates::Client>,
    Option<crate::dev_mode::Config>,
    Option<crate::operational_log::Handle>,
    Option<crate::operational_log::Handle>,
);
impl Prepared {
    // Optional application composition is explicit for embedded core runtimes.
    // Full application assembly always calls this, including joined reload.
    pub fn configure_development_emitter(
        &mut self,
    ) -> Result<(), crate::configuration::resolution::Error> {
        self.configure_development_emitter_with_clock(Arc::new(crate::dev_mode::SystemClock))
    }
    pub fn configure_development_emitter_with_clock(
        &mut self,
        clock: Arc<dyn crate::dev_mode::Clock>,
    ) -> Result<(), crate::configuration::resolution::Error> {
        self.3 = self
            .configured()
            .dry_run()
            .development_emitter()?
            .map(|settings| {
                let mut config = crate::dev_mode::Config::new(settings);
                config.clock(clock);
                config
            });
        Ok(())
    }
    pub fn configure_development_logging(
        &mut self,
        logging: Option<crate::operational_log::Handle>,
    ) {
        if let Some(config) = &mut self.3 {
            config.logging(logging);
        }
    }
    // An embedded runtime may share an existing output owner. This handle
    // never owns a logger thread or changes metric reporting policy.
    pub fn configure_monitor_logging(&mut self, logging: Option<crate::operational_log::Handle>) {
        self.4 = logging;
    }
    pub fn configure_channel_logging(&mut self, logging: Option<crate::operational_log::Handle>) {
        self.5 = logging;
    }
    pub(crate) fn retain_http_configuration(
        &mut self,
        client: crate::configuration::updates::Client,
    ) {
        self.2 = Some(client);
    }
    pub fn new(open: configured::Open, config: Preparation) -> Result<Self, Box<PrepareFailure>> {
        if !crate::bootstrap::supports_runtime_schedule(open.chain().settings()) {
            return Err(Box::new(PrepareFailure {
                error: PrepareError::UnsupportedSchedule,
                open,
            }));
        }
        let family = Family::from_algorithm(open.chain().identity().algorithm);
        let (kind, consensus) = match family {
            Family::Cuckoo => (Kind::PowCuckoo, ConsensusType::Pow),
            Family::OnDemand => (Kind::OnDemand, ConsensusType::Pow),
            Family::Hyperchain => (Kind::Hyperchain, ConsensusType::Pos),
        };
        if open.chain().settings().consensus().genesis().kind() != kind
            || open.execution().execution().consensus() != consensus
            || open.execution().fingerprint() != open.chain().identity().execution_profile
        {
            return Err(Box::new(PrepareFailure {
                error: PrepareError::Binding,
                open,
            }));
        }
        match family {
            Family::Cuckoo | Family::OnDemand => {
                let p = config.pow;
                let rules = p.rules.unwrap_or_else(|| {
                    open.pow_rules(
                        p.micro_cycle_ms
                            .unwrap_or(open.chain().settings().micro_cycle_ms()),
                        p.body,
                    )
                });
                configured_pow::Prepared::try_new(open, rules, p.importer, p.snapshots)
                    .map(|p| {
                        Self(
                            PreparedInner::Pow(Box::new(p)),
                            None,
                            None,
                            None,
                            None,
                            None,
                        )
                    })
                    .map_err(|f| {
                        Box::new(PrepareFailure {
                            error: PrepareError::Pow(f.error),
                            open: f.open,
                        })
                    })
            }
            Family::Hyperchain => hc::Prepared::new(open, config.hyperchain)
                .map(|p| {
                    Self(
                        PreparedInner::Hyperchain(Box::new(p)),
                        None,
                        None,
                        None,
                        None,
                        None,
                    )
                })
                .map_err(|f| {
                    Box::new(PrepareFailure {
                        error: PrepareError::Hyperchain(f.error),
                        open: f.open,
                    })
                }),
        }
    }
    pub fn configured(&self) -> &configured::Open {
        match &self.0 {
            PreparedInner::Pow(p) => p.configured(),
            PreparedInner::Hyperchain(p) => p.configured(),
        }
    }
    pub fn family(&self) -> Family {
        Family::from_algorithm(self.configured().chain().identity().algorithm)
    }
    pub fn pow(&self) -> Option<&configured_pow::Prepared> {
        match &self.0 {
            PreparedInner::Pow(p) => Some(p),
            _ => None,
        }
    }
    pub fn hyperchain(&self) -> Option<&hc::Prepared> {
        match &self.0 {
            PreparedInner::Hyperchain(p) => Some(p),
            _ => None,
        }
    }
    pub fn into_open(self) -> configured::Open {
        match self.0 {
            PreparedInner::Pow(p) => p.into_open(),
            PreparedInner::Hyperchain(p) => p.into_open(),
        }
    }
}

// The pool returns the same rejection atoms to all three local push callers.
// Capacity, transport and internal errors have no such native reason.
pub(crate) fn pool_push_reason(error: &ae_mempool::pool::Error) -> Option<&'static str> {
    use ae_mempool::pool::Error as E;
    if error.is_operational() {
        return None;
    }
    Some(match error {
        E::AlreadyKnown => "already_known",
        E::AlreadyAccepted => "already_accepted",
        E::NoOrigin => "no_origin",
        E::NonceTooLow => "nonce_too_low",
        E::NonceTooHigh => "nonce_too_high",
        E::GeneralizedAccount => "generalized_account_cant_sign_non_meta_tx",
        E::TooMuchAuthGas => "too_much_gas_for_auth_function",
        E::InvalidAtProtocol => "invalid_at_protocol",
        E::Signature(_) => "signature_check_failed",
        E::TooLowFee => "too_low_fee",
        E::TooLowGasPrice => "too_low_gas_price",
        E::TooLowMinerGasPrice => "too_low_gas_price_for_miner",
        E::NotPayable => "account_is_not_payable",
        E::UnresolvedRecipient => "could_not_resolve_recipient",
        E::TtlExpired => "ttl_expired",
        _ => return None,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    Family {
        configured: Family,
        requested: Family,
    },
    UnsupportedControl,
    Metrics(observe::Error),
    MetricProbes(crate::configuration::metrics::probes::Failure),
    Monitoring(crate::monitor::Error),
    Development(crate::dev_mode::Error),
    MonitoringConfiguration(crate::configuration::resolution::Error),
    Http(http::Error),
    ChannelCache(crate::channels::cache::Failure),
    Channels(crate::channels::application::Error),
    Pow(Box<pow::Error>),
    Hyperchain(Box<hyperchain::Error>),
}
#[derive(Debug, Clone)]
pub enum Details {
    Cuckoo(Box<pow::Status>),
    OnDemand(Box<pow::Status>),
    Hyperchain(Box<hyperchain::Status>),
}
#[derive(Debug, Clone)]
pub struct Status {
    pub family: Family,
    // The family stays bound to genesis. None means no live consensus owner.
    pub active_consensus: Option<ConsensusAlgorithm>,
    pub metrics: Option<observe::SinkInfo>,
    pub metrics_error: Option<observe::Error>,
    pub http: Option<http::Status>,
    pub running: bool,
    pub ready: bool,
    pub joined: bool,
    pub failure: Option<Error>,
    pub details: Details,
}
impl Status {
    fn pow(status: pow::Status, family: Family) -> Self {
        Self {
            family,
            active_consensus: status.active_consensus,
            metrics: None,
            metrics_error: None,
            http: None,
            running: status.running,
            ready: status.ready,
            joined: status.joined,
            failure: status
                .failure
                .clone()
                .map(|error| Error::Pow(Box::new(error))),
            details: if family == Family::Cuckoo {
                Details::Cuckoo(Box::new(status))
            } else {
                Details::OnDemand(Box::new(status))
            },
        }
    }
    fn hyperchain(status: hyperchain::Status) -> Self {
        Self {
            family: Family::Hyperchain,
            active_consensus: status.ready.then_some(ConsensusAlgorithm::Hyperchain),
            metrics: None,
            metrics_error: None,
            http: None,
            running: status.running,
            ready: status.ready,
            joined: status.joined,
            failure: status
                .failure
                .clone()
                .map(|error| Error::Hyperchain(Box::new(error))),
            details: Details::Hyperchain(Box::new(status)),
        }
    }
}
pub enum Output {
    Cuckoo(pow::Output),
    OnDemand(pow::Output),
    Hyperchain(Box<conductor::Output>),
    HyperchainProduction(conductor::runtime::supervision::Notice),
}
pub enum Exit {
    Channels {
        inner: Box<Exit>,
        error: crate::channels::application::Error,
    },
    Http {
        inner: Box<Exit>,
        status: http::Status,
    },
    Application {
        inner: Box<Exit>,
        metrics: observe::SinkInfo,
        error: Option<observe::Error>,
    },
    Cuckoo(Box<pow::Exit>),
    OnDemand(Box<pow::Exit>),
    Hyperchain(Box<hyperchain::Exit<Otp26>>),
}
impl Exit {
    fn channels(self, error: Option<crate::channels::application::Error>) -> Self {
        match error {
            Some(error) => Self::Channels {
                inner: Box::new(self),
                error,
            },
            None => self,
        }
    }
    pub fn status(&self) -> Status {
        match self {
            Self::Channels { inner, error } => {
                let mut status = inner.status();
                status.ready = false;
                status.failure = Some(Error::Channels(error.clone()));
                status
            }
            Self::Http { inner, status } => apply_http(inner.status(), status.clone()),
            Self::Application {
                inner,
                metrics,
                error,
            } => {
                let mut status = inner.status();
                status.joined &= metrics.joined;
                status.metrics = Some(metrics.clone());
                if let Some(error) = error {
                    status.metrics_error = Some(error.clone());
                }
                status
            }
            Self::Cuckoo(e) => Status::pow(e.status.clone(), Family::Cuckoo),
            Self::OnDemand(e) => Status::pow(e.status.clone(), Family::OnDemand),
            Self::Hyperchain(e) => Status::hyperchain(e.status.clone()),
        }
    }
    pub fn configured(&self) -> Option<&configured::Open> {
        match self {
            Self::Channels { inner, .. } => inner.configured(),
            Self::Http { inner, .. } => inner.configured(),
            Self::Application { inner, .. } => inner.configured(),
            Self::Cuckoo(e) | Self::OnDemand(e) => e
                .services
                .as_ref()
                .map(|s| s.configured())
                .or_else(|| e.prepared.as_ref().map(|p| p.configured())),
            Self::Hyperchain(e) => e.configured.as_ref(),
        }
    }
}
#[derive(Clone)]
enum HandleInner {
    Cuckoo(pow::Handle),
    OnDemand(pow::Handle),
    Hyperchain(hyperchain::Handle<Otp26>),
}
#[derive(Clone)]
pub struct Handle {
    inner: HandleInner,
    mode: ApplicationMode,
    metrics: Option<metrics::View>,
    http: Option<tokio::sync::watch::Receiver<Option<http::Handle>>>,
    http_updates: Option<http::Handle>,
    channel_updates: crate::channels::application::Updates,
    notice_next: Arc<AtomicBool>,
    development_updates: Option<crate::dev_mode::Handle>,
    pub(crate) information: Arc<Information>,
}
impl Handle {
    pub(crate) fn channel_live_policy(&self, enabled: bool) {
        self.information.channel_services.live_policy(enabled);
    }
    pub(crate) fn runtime_running(&self) -> bool {
        match &self.inner {
            HandleInner::Cuckoo(h) | HandleInner::OnDemand(h) => h.status().running,
            HandleInner::Hyperchain(h) => h.status().running,
        }
    }
    pub(crate) fn without_http(mut self) -> Self {
        self.http = None;
        self.http_updates = None;
        self
    }
    pub fn mode(&self) -> ApplicationMode {
        self.mode
    }
    fn base_status(&self) -> Status {
        let status = match &self.inner {
            HandleInner::Cuckoo(h) => Status::pow(h.status(), Family::Cuckoo),
            HandleInner::OnDemand(h) => Status::pow(h.status(), Family::OnDemand),
            HandleInner::Hyperchain(h) => Status::hyperchain(h.status()),
        };
        let mut status = match &self.metrics {
            Some(metrics) => metrics.apply(status),
            None => status,
        };
        if let Some(development) = &self.information.development {
            let development = development.status();
            // Prepared-owner readiness does not wait for a candidate permit.
            // Bootstrap completion is a separate post-activation status.
            status.ready &= development.running && development.failure.is_none();
            status.running |= development.running;
            status.joined &= development.joined;
            if let Some(error) = development.failure {
                status.failure = Some(Error::Development(error));
            }
        }
        if let Some(monitor) = &self.information.monitoring {
            let monitoring = monitor.status();
            status.ready &= monitoring.running && monitoring.failure.is_none();
            status.running |= monitoring.running;
            status.joined &= monitoring.joined;
            if let Some(error) = monitoring.failure {
                status.failure = Some(Error::Monitoring(error));
            }
        }
        status.joined &= self.information.channel_services.joined()
            && self.information.channel_cache.finished()
            && self.information.channel_watches.hub.finished();
        match self.http() {
            Some(http) => apply_http(status, http.status()),
            None => status,
        }
    }
    pub(crate) fn channel_work_ready(&self) -> bool {
        // A temporarily unavailable listening socket must not retire existing
        // FSMs or their chain watches. Fatal owner loss still fences all work.
        self.base_status().ready
            && matches!(
                self.information.channel_services.readiness(),
                Ok(true)
                    | Err(crate::channels::application::Error::Listeners(
                        ae_channels::listener::manager::Error::Unavailable
                    ))
            )
    }
    pub fn status(&self) -> Status {
        let mut status = self.base_status();
        match self.information.channel_services.readiness() {
            Ok(ready) => status.ready &= ready,
            Err(error) => {
                status.ready = false;
                status.failure = Some(Error::Channels(error));
            }
        }
        status
    }
    pub fn metrics(&self) -> Option<observe::statsd::Client> {
        self.metrics.as_ref().map(|m| m.client.clone())
    }
    pub fn process_metrics(&self) -> Option<observe::process::Client> {
        self.metrics.as_ref().and_then(|m| m.process.clone())
    }
    pub fn development_emitter(&self) -> Option<crate::dev_mode::Handle> {
        self.information.development.clone()
    }
    pub(crate) fn monitoring_log(&self) -> Option<crate::operational_log::Handle> {
        self.information.monitoring_log.clone()
    }
    pub fn monitoring(&self) -> Option<crate::monitor::Handle> {
        self.information.monitoring.clone()
    }
    pub fn http(&self) -> Option<http::Handle> {
        self.http.as_ref().and_then(|slot| slot.borrow().clone())
    }
    pub async fn changed(&mut self) -> Result<Status, Error> {
        if !self.runtime_running()
            && (!self.information.channel_services.joined()
                || !self.information.channel_cache.finished()
                || !self.information.channel_watches.hub.finished())
        {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            return Ok(self.status());
        }
        // Retain both channel-owner watch cursors. Cloning the published handle on
        // every wait replays its old unseen status and can starve HTTP work.
        if self.http_updates.is_none() {
            self.http_updates = self.http();
        }
        let changed = async {
            match &mut self.inner {
                HandleInner::Cuckoo(h) | HandleInner::OnDemand(h) => {
                    h.changed()
                        .await
                        .map_err(|error| Error::Pow(Box::new(error)))?;
                }
                HandleInner::Hyperchain(h) => {
                    h.changed()
                        .await
                        .map_err(|error| Error::Hyperchain(Box::new(error)))?;
                }
            }
            Ok::<_, Error>(())
        };
        tokio::select! {
            result = changed => result?,
            _ = self.channel_updates.changed() => (),
            _ = async { self.development_updates.as_mut().expect("development updates").changed().await }, if self.development_updates.is_some() => (),
            _ = async { self.metrics.as_mut().expect("configured metrics").changed().await }, if self.metrics.is_some() => (),
            _ = async { self.http.as_mut().expect("HTTP ownership subscription").changed().await }, if self.http.as_ref().is_some_and(|slot| slot.has_changed().is_ok()) => { self.http_updates = self.http(); },
            result = async { self.http_updates.as_mut().expect("configured HTTP").changed().await }, if self.http_updates.as_ref().is_some_and(|h| !h.status().joined) => { result.map_err(Error::Http)?; },
        }
        Ok(self.status())
    }
    pub fn request_shutdown(&self) {
        if let Some(development) = &self.information.development {
            development.close();
        }
        if let Some(monitor) = &self.information.monitoring {
            monitor.close();
        }
        self.information.channel_services.close();
        self.information.channel_registry.close();
        self.information.channel_cache.close();
        self.information.channel_watches.hub.close();
        self.information.gas_cache.close();
        if let Some(http) = self.http() {
            http.request_shutdown();
        }
        if let Some(metrics) = &self.metrics {
            metrics.stop();
            if !metrics.done() {
                return;
            }
        }
        match &self.inner {
            HandleInner::Cuckoo(h) | HandleInner::OnDemand(h) => h.request_shutdown(),
            HandleInner::Hyperchain(h) => h.request_shutdown(),
        }
    }
    pub fn importer(&self) -> Option<Arc<chain::Importer>> {
        match &self.inner {
            HandleInner::Cuckoo(h) | HandleInner::OnDemand(h) => h.importer(),
            HandleInner::Hyperchain(h) => h.importer(),
        }
    }
    pub fn pending_key(&self) -> Option<chain::pending::service::Client> {
        match &self.inner {
            HandleInner::Cuckoo(h) | HandleInner::OnDemand(h) => h.pending_key(),
            HandleInner::Hyperchain(h) => h.pending_key(),
        }
    }
    pub fn connections(&self) -> Option<connection::Handle> {
        match &self.inner {
            HandleInner::Cuckoo(h) | HandleInner::OnDemand(h) => h.connections(),
            HandleInner::Hyperchain(h) => h.connections(),
        }
    }
    pub(crate) fn worker_bindings(&self) -> Option<ae_sync::runtime::workers::Bindings> {
        match &self.inner {
            HandleInner::Cuckoo(h) | HandleInner::OnDemand(h) => h.workers().map(|w| w.bindings()),
            HandleInner::Hyperchain(h) => h.workers().map(|w| w.bindings()),
        }
    }
    pub fn pow(&self) -> Option<pow::Handle> {
        match &self.inner {
            HandleInner::Cuckoo(h) | HandleInner::OnDemand(h) => Some(h.clone()),
            _ => None,
        }
    }
    pub fn hyperchain(&self) -> Option<hyperchain::Handle<Otp26>> {
        match &self.inner {
            HandleInner::Hyperchain(h) => Some(h.clone()),
            _ => None,
        }
    }
    pub fn commands(&self) -> Option<pow::CommandGeneration> {
        match &self.inner {
            HandleInner::Cuckoo(h) | HandleInner::OnDemand(h) => h.commands(),
            _ => None,
        }
    }
    pub fn set_producing(&self, enabled: bool) -> Result<(), Error> {
        match &self.inner {
            HandleInner::Cuckoo(h) => h
                .set_enabled(enabled)
                .map_err(|error| Error::Pow(Box::new(error))),
            HandleInner::OnDemand(h) => h.set_enabled(enabled).map_err(|error| match error {
                pow::Error::UnsupportedControl => Error::UnsupportedControl,
                error => Error::Pow(Box::new(error)),
            }),
            HandleInner::Hyperchain(h) => if enabled {
                h.start_production()
            } else {
                h.stop_production()
            }
            .map_err(|error| Error::Hyperchain(Box::new(error))),
        }
    }
    // No forwarding task or extra queue: consume exactly one original output.
    // Alternation prevents a continuous HC block stream from starving the
    // bounded supervision notices required to make replacement progress.
    pub fn try_output(&self) -> Option<Output> {
        match &self.inner {
            HandleInner::Cuckoo(h) => h.try_output().map(Output::Cuckoo),
            HandleInner::OnDemand(h) => h.try_output().map(Output::OnDemand),
            HandleInner::Hyperchain(h) => {
                let block = || h.try_output().map(|o| Output::Hyperchain(Box::new(o)));
                let notice = || h.try_production_notice().map(Output::HyperchainProduction);
                if self.notice_next.fetch_xor(true, Ordering::Relaxed) {
                    notice().or_else(block)
                } else {
                    block().or_else(notice)
                }
            }
        }
    }
    pub fn take_exit(&self) -> Option<Exit> {
        if self
            .information
            .development
            .as_ref()
            .is_some_and(|owner| !owner.status().joined)
        {
            return None;
        }
        if !self.information.channel_services.joined()
            || !self.information.channel_cache.finished()
            || !self.information.channel_watches.hub.finished()
        {
            return None;
        }
        let http = self.http();
        if http.as_ref().is_some_and(|h| !h.status().joined) {
            return None;
        }
        if self.metrics.as_ref().is_some_and(|m| !m.done()) {
            return None;
        }
        let exit = match &self.inner {
            HandleInner::Cuckoo(h) => h.take_exit().map(|e| Exit::Cuckoo(Box::new(e))),
            HandleInner::OnDemand(h) => h.take_exit().map(|e| Exit::OnDemand(Box::new(e))),
            HandleInner::Hyperchain(h) => h.take_exit().map(|e| Exit::Hyperchain(Box::new(e))),
        }?;
        let exit = match &self.metrics {
            Some(m) => m.exit(exit),
            None => exit,
        };
        // Internal handles can deliberately omit the HTTP ownership slot.
        // Only a full runtime handle has observed every frontend join here.
        if self.http.is_some() {
            self.information
                .channel_services
                .recording()
                .finish_close(crate::channels::recording::Completion::Joined);
        }
        Some(
            (match &http {
                Some(http) => Exit::Http {
                    inner: Box::new(exit),
                    status: http.status(),
                },
                None => exit,
            })
            .channels(self.information.channel_services.failure()),
        )
    }
}
enum RunningInner {
    Cuckoo(pow::Running),
    OnDemand(pow::Running),
    Hyperchain(hyperchain::Running<Otp26>),
}
pub struct Running {
    development_owner: Option<crate::dev_mode::Owner>,
    monitoring_owner: Option<crate::monitor::Owner>,
    channel_services_owner: crate::channels::application::Owner,
    channel_registry_owner: crate::channels::registry::Owner,
    http_handle: tokio::sync::watch::Sender<Option<http::Handle>>,
    gas_cache_owner: http::gas::Owner,
    channel_watcher_owner: crate::channels::watcher::Owner,
    channel_cache_owner: crate::channels::cache::Owner,
    inner: RunningInner,
    mode: ApplicationMode,
    metrics: Option<metrics::Owner>,
    http: Option<http::Running>,
    notice_next: Arc<AtomicBool>,
    information: Arc<Information>,
}
impl Running {
    // Resolve from this generation's immutable startup snapshot. A caller may
    // supply service budgets, but cannot substitute another node's settings.
    pub async fn listen_configured_http(
        &mut self,
        limits: http::ConfiguredLimits,
        dry_run: Option<http::DryRunConfig>,
    ) -> Result<Vec<http::Handle>, http::Error> {
        if self.http.is_some() {
            return Err(http::Error::AlreadyListening);
        }
        let startup = self
            .information
            .dry_run
            .http_startup()
            .map_err(|_| http::Error::Configuration)?;
        let mut configs = startup.configs(&limits)?;
        configs.push(
            self.information
                .dry_run
                .channel_startup()
                .map_err(|_| http::Error::Configuration)?
                .config(&limits)?,
        );
        self.listen_http_group(configs, dry_run).await
    }
    pub async fn listen_http_group(
        &mut self,
        configs: Vec<http::Config>,
        dry_run: Option<http::DryRunConfig>,
    ) -> Result<Vec<http::Handle>, http::Error> {
        if self.http.is_some() {
            return Err(http::Error::AlreadyListening);
        }
        let server = http::Running::start_group(self.handle(), configs, dry_run).await?;
        let handles = server.listener_handles();
        self.http_handle.send_replace(Some(server.handle()));
        self.http = Some(server);
        Ok(handles)
    }
    pub async fn listen_http(&mut self, config: http::Config) -> Result<http::Handle, http::Error> {
        if self.http.is_some() {
            return Err(http::Error::AlreadyListening);
        }
        let server = http::Running::start(self.handle(), config).await?;
        let handle = server.handle();
        self.http_handle.send_replace(Some(handle.clone()));
        self.http = Some(server);
        Ok(handle)
    }
    pub fn handle(&self) -> Handle {
        Handle {
            mode: self.mode,
            information: self.information.clone(),
            inner: match &self.inner {
                RunningInner::Cuckoo(r) => HandleInner::Cuckoo(r.handle()),
                RunningInner::OnDemand(r) => HandleInner::OnDemand(r.handle()),
                RunningInner::Hyperchain(r) => HandleInner::Hyperchain(r.handle()),
            },
            notice_next: self.notice_next.clone(),
            development_updates: self.information.development.clone(),
            metrics: self.metrics.as_ref().map(metrics::Owner::view),
            http: Some(self.http_handle.subscribe()),
            http_updates: None,
            channel_updates: self.information.channel_services.subscribe(),
        }
    }
    pub async fn wait(self) -> Result<Exit, Error> {
        let development_owner = self.development_owner;
        let monitoring_owner = self.monitoring_owner;
        let channel_services_owner = self.channel_services_owner;
        // This guard also closes the cache if the waiting future is dropped.
        let _channel_registry_owner = self.channel_registry_owner;
        let _gas_cache_owner = self.gas_cache_owner;
        let _channel_watcher_owner = self.channel_watcher_owner;
        let _channel_cache_owner = self.channel_cache_owner;
        let mut metrics = self.metrics;
        let http = self.http;
        let exit = match self.inner {
            RunningInner::Cuckoo(r) => r
                .wait()
                .await
                .map(|e| Exit::Cuckoo(Box::new(e)))
                .map_err(|error| Error::Pow(Box::new(error))),
            RunningInner::OnDemand(r) => r
                .wait()
                .await
                .map(|e| Exit::OnDemand(Box::new(e)))
                .map_err(|error| Error::Pow(Box::new(error))),
            RunningInner::Hyperchain(r) => r
                .wait()
                .await
                .map(|e| Exit::Hyperchain(Box::new(e)))
                .map_err(|error| Error::Hyperchain(Box::new(error))),
        };
        // Command workers retire before the emitter consumes its last receipt;
        // accepted commands retain their exact terminal reports through close.
        let development = match development_owner {
            Some(owner) => owner.finish().await,
            None => Ok(()),
        };
        // The family owner has joined its pool first. A monitoring publication
        // already accepted by that pool retains its completion receipt during
        // shutdown; joining the monitor before the pool could strand it.
        let monitoring = match monitoring_owner {
            Some(owner) => owner.finish().await,
            None => Ok(()),
        };
        self.information.channel_services.close();
        self.information.gas_cache.close();
        self.information.channel_registry.finish().await;
        let cache = self.information.channel_cache.finish().await;
        self.information.channel_watches.hub.finish().await;
        if let Some(metrics) = &mut metrics {
            metrics.finish().await;
        }
        let exit = exit.map(|e| match &metrics {
            Some(m) => m.view().exit(e),
            None => e,
        });
        let http = match http {
            Some(http) => Some(http.finish().await),
            None => None,
        };
        channel_services_owner
            .finish(http.as_ref().is_none_or(|status| status.joined))
            .await;
        cache.map_err(Error::ChannelCache)?;
        monitoring.map_err(Error::Monitoring)?;
        development.map_err(Error::Development)?;
        exit.map(|inner| match http {
            Some(status) => Exit::Http {
                inner: Box::new(inner),
                status,
            },
            None => inner,
        })
        .map(|exit| exit.channels(self.information.channel_services.failure()))
    }
    pub async fn shutdown(self) -> Result<Exit, Error> {
        self.handle().request_shutdown();
        self.wait().await
    }
    #[cfg(test)]
    pub(crate) fn channel_supervisor(&mut self) -> &mut crate::channels::application::Owner {
        &mut self.channel_services_owner
    }
}

impl Handle {
    pub fn channels(
        &self,
    ) -> Result<crate::channels::application::Status, crate::channels::application::Error> {
        self.information.channel_services.status()
    }
}

fn apply_http(mut status: Status, http: http::Status) -> Status {
    status.ready &= http.running;
    status.joined &= http.joined;
    status.running |= http.running;
    if let Some(error) = &http.failure {
        status.failure = Some(Error::Http(error.clone()));
    }
    status.http = Some(http);
    status
}
