use super::{Database, Failure, Unsigned};
use ae_mempool::pool as policy;
use std::sync::Arc;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfigurationError {
    Closed,
    Busy,
    Conflict,
    Invalid,
}

// Operational inputs only. Implementations must not mutate consensus rules or
// chain state. A source is bound before workers start and lives with this DB.
pub trait ConfigurationSource: Send + Sync {
    fn read(&self) -> Result<Arc<policy::Config>, ConfigurationError>;
    // Some binds an immutable application-lifetime snapshot. None preserves
    // caller-owned failure settings for standalone service embeddings.
    fn failure_settings(&self) -> Result<Option<Arc<policy::FailureSettings>>, ConfigurationError> {
        Ok(None)
    }
    fn set_miner_gas_price(&self, price: Unsigned) -> Result<u64, ConfigurationError>;
}

impl Database {
    pub fn bind_pool_configuration(
        &self,
        source: Arc<dyn ConfigurationSource>,
    ) -> Result<(), Failure> {
        let owner = self.pool_owner.lock().map_err(|_| super::backend_lock())?;
        let mut current = self
            .pool_operational
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if owner.upgrade().is_some() || current.source.is_some() || current.price.is_some() {
            return Err(Failure::AlreadyRunning);
        }
        current.source = Some(source);
        Ok(())
    }
    pub(super) fn pool_configuration(&self) -> Option<Arc<dyn ConfigurationSource>> {
        self.pool_operational
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .source
            .clone()
    }
    pub(super) fn pool_policy(&self, fallback: &policy::Config) -> Result<policy::Config, Failure> {
        if let Some(source) = self.pool_configuration() {
            return Ok((*source.read().map_err(Failure::Configuration)?).clone());
        }
        let mut policy = fallback.clone();
        if let Some(price) = &self
            .pool_operational
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .price
        {
            policy.minimum_miner_gas_price = price.clone();
        }
        Ok(policy)
    }
    pub(super) fn pool_failures(
        &self,
        fallback: &policy::FailureSettings,
    ) -> Result<policy::FailureSettings, Failure> {
        if let Some(source) = self.pool_configuration()
            && let Some(settings) = source.failure_settings().map_err(Failure::Configuration)?
        {
            return Ok((*settings).clone());
        }
        Ok(fallback.clone())
    }
}
