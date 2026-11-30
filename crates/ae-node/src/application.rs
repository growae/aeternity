// Application assembly owns the immutable configuration used by every service.
// Embedding callers may still use the lower-level runtime APIs independently.
use crate::{
    bootstrap,
    configuration::{
        self, Configuration,
        execution::Specification,
        resolution::{Context, Snapshot},
    },
    http, runtime,
};
use std::{path::PathBuf, sync::Arc};

pub mod command;
pub mod import;
mod plan;
mod production;
mod storage;
pub use plan::{Plan, Rebind};
pub use storage::Storage;

#[derive(Debug)]
pub struct Error {
    pub phase: &'static str,
    detail: String,
}
impl Error {
    fn at(phase: &'static str, error: impl std::fmt::Debug) -> Self {
        Self {
            phase,
            detail: format!("{error:?}"),
        }
    }
    pub fn detail(&self) -> &str {
        &self.detail
    }
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "node startup failed during {}", self.phase)
    }
}
impl std::error::Error for Error {}

#[derive(Clone)]
pub struct Options {
    pub cwd: PathBuf,
    pub database: PathBuf,
    pub network: Option<Vec<u8>>,
    pub execution: configuration::execution::Resources,
    pub storage: bootstrap::Config,
    pub preparation: runtime::Preparation,
    pub miner_directories: ae_sync::chain::pow::configuration::Directories,
    pub stratum_rewards: Option<configuration::stratum::Rewards>,
    pub http: http::ConfiguredLimits,
    pub dry_run: http::DryRunConfig,
}
impl Options {
    pub fn new(cwd: PathBuf, database: PathBuf, dry_run: http::DryRunConfig) -> Self {
        Self {
            cwd,
            database,
            dry_run,
            network: None,
            execution: Default::default(),
            storage: Default::default(),
            preparation: Default::default(),
            miner_directories: Default::default(),
            stratum_rewards: None,
            http: Default::default(),
        }
    }
}
pub struct Prepared {
    cache_inputs: Option<(Configuration, Arc<Context>)>,
    node: runtime::Prepared,
    storage: Storage,
    settings: runtime::Settings,
    http: http::ConfiguredLimits,
    dry_run: http::DryRunConfig,
}
impl Prepared {
    pub fn load(
        configuration: &Configuration,
        context: Arc<Context>,
        specification: &Specification,
        options: Options,
    ) -> Result<Self, Error> {
        Plan::load(configuration, context, specification, options)?.open()
    }
    pub fn configured(&self) -> &bootstrap::configured::Open {
        self.node.configured()
    }
    pub fn storage(&self) -> &Storage {
        &self.storage
    }
    pub fn launch(self) -> Result<Running, Error> {
        let node = self
            .node
            .launch(self.settings, || Ok(Default::default()))
            .map_err(|e| {
                let phase = match &e.error {
                    runtime::Error::Pow(error)
                        if **error == crate::pow::Error::BeneficiaryNotConfigured =>
                    {
                        "autostart: beneficiary not configured"
                    }
                    _ => "runtime launch",
                };
                Error::at(phase, e.error)
            })?;
        Ok(Running {
            cache_inputs: self.cache_inputs,
            node,
            storage: self.storage,
            http: self.http,
            dry_run: Some(self.dry_run),
        })
    }
}
pub struct Running {
    cache_inputs: Option<(Configuration, Arc<Context>)>,
    node: runtime::Running,
    storage: Storage,
    http: http::ConfiguredLimits,
    dry_run: Option<http::DryRunConfig>,
}
impl Running {
    pub fn storage(&self) -> &Storage {
        &self.storage
    }
    pub fn handle(&self) -> runtime::Handle {
        self.node.handle()
    }
    // The caller retains this owner while awaiting startup. Cancelling this
    // future does not detach ownership; shutdown still joins every service.
    pub async fn start_http(&mut self) -> Result<Vec<http::Handle>, Error> {
        let mut handle = self.handle();
        while !handle.status().ready {
            let status = handle.status();
            if !status.running || status.failure.is_some() {
                return Err(Error::at("runtime readiness", status.failure));
            }
            handle
                .changed()
                .await
                .map_err(|e| Error::at("runtime readiness", e))?;
        }
        let listeners = self
            .node
            .listen_configured_http(self.http.clone(), self.dry_run.clone())
            .await
            .map_err(|e| Error::at("HTTP bind", e))?;
        if let Some((configuration, context)) = &self.cache_inputs {
            self.storage
                .install_service_inputs(configuration.clone(), context.clone())?;
            // A failed installation must remain pending if readiness is retried.
            self.cache_inputs = None;
        }
        Ok(listeners)
    }
    pub async fn shutdown(self) -> Result<runtime::Exit, Error> {
        self.node
            .shutdown()
            .await
            .map_err(|e| Error::at("joined shutdown", e))
    }
}
