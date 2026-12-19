use super::*;
use std::path::Path;

// Retain the actual database, not a filename to reopen. This keeps in-memory
// blocks, pending transactions and database-lifetime operational overrides.
// Its policy parent outlives replaceable services, retaining the actual sync
// state and configuration source through joined runtime transitions.
#[derive(Clone)]
pub struct Storage(Arc<Inner>);
struct Inner {
    chain: bootstrap::Opened,
    path: PathBuf,
    configuration: configuration::updates::Owner,
    resilience: ae_sync::resilience::Parent,
    initial_pool: Arc<ae_mempool::pool::Config>,
    monitoring: crate::monitor::continuity::Parent,
}
impl Storage {
    pub(super) fn new(
        chain: &bootstrap::Opened,
        path: PathBuf,
        initial: ae_chain::resilience::Config,
        configuration: Configuration,
        context: Arc<Context>,
    ) -> Result<Self, Error> {
        let resilience = ae_sync::resilience::Parent::new(
            chain.database().clone(),
            ae_sync::resilience::Config {
                initial,
                ..Default::default()
            },
        )
        .map_err(|e| Error::at("policy parent", e))?;
        let configuration =
            configuration::updates::Owner::new(configuration, context, resilience.source())
                .map_err(|e| Error::at("configuration owner", e))?;
        let initial_pool = ae_storage::pool::ConfigurationSource::read(&configuration.client())
            .map_err(|e| Error::at("pool configuration owner", e))?;
        chain
            .database()
            .bind_pool_configuration(Arc::new(configuration.client()))
            .map_err(|e| Error::at("pool configuration owner", e))?;
        Ok(Self(Arc::new(Inner {
            chain: chain.clone(),
            path,
            resilience,
            configuration,
            initial_pool,
            monitoring: Default::default(),
        })))
    }
    pub(super) fn monitoring(&self) -> crate::monitor::continuity::Parent {
        self.0.monitoring.clone()
    }
    pub(super) fn parent(&self) -> &ae_sync::resilience::Parent {
        &self.0.resilience
    }
    pub(super) fn initial_pool(&self) -> &ae_mempool::pool::Config {
        &self.0.initial_pool
    }
    pub fn resilience(&self) -> ae_sync::resilience::Source {
        self.0.resilience.source()
    }
    pub fn configuration(&self) -> configuration::updates::Client {
        self.0.configuration.client()
    }
    pub(super) fn install_service_inputs(
        &self,
        configuration: Configuration,
        context: Arc<Context>,
    ) -> Result<(), Error> {
        self.0
            .configuration
            .install_service_inputs(configuration, context)
            .map_err(|e| Error::at("configuration publication", e))
    }
    pub(super) fn opened(&self) -> &bootstrap::Opened {
        &self.0.chain
    }
    pub fn path(&self) -> &Path {
        &self.0.path
    }
    pub fn logical_backend(&self) -> bootstrap::configured::LogicalBackend {
        bootstrap::configured::LogicalBackend::from_database(self.database())
    }
    pub fn database(&self) -> &Arc<ae_storage::Database> {
        self.0.chain.database()
    }
    pub fn identity(&self) -> &ae_chain::repository::Identity {
        self.0.chain.identity()
    }
}
