use super::*;
use crate::configuration::discovery::quota::Policy;
use ae_sync::quota::{ReadError, Selection, Source};

pub(super) fn project(
    configuration: &Configuration,
    context: &resolution::Context,
) -> Result<Arc<Policy>, Error> {
    let r = configuration
        .resolve(context)
        .map_err(|e| Error::Publication(PublishError::Resolution(e)))?;
    Policy::resolve(&r)
        .map(Arc::new)
        .map_err(|e| Error::Publication(PublishError::Discovery(e)))
}
pub(super) fn reflect(
    configuration: Configuration,
    context: &resolution::Context,
    value: &Policy,
) -> Result<Configuration, Error> {
    if *project(&configuration, context)? == *value {
        return Ok(configuration);
    }
    // Do not erase captured origin or an invalid/deferred expression by
    // manufacturing an ordinary JSON override during context replacement.
    let n = value
        .legacy()
        .ok_or(Error::Publication(PublishError::Resolution(
            resolution::Error::Setup("gossip quota requires coherent context replacement"),
        )))?;
    let patch = Configuration::from_value(serde_json::json!({"sync":{"max_gossip":n}}))
        .map_err(Error::Configuration)?;
    configuration
        .update(patch, false)
        .map(Update::into_configuration)
        .map_err(Error::Configuration)
}
impl Source for Client {
    fn read(&self) -> Result<Selection, ReadError> {
        let policy = {
            let shared = self.0.upgrade().ok_or(ReadError::Unavailable)?;
            let state = shared.lock().map_err(|_| ReadError::Unavailable)?;
            state.quota.clone()
        };
        // Expansion is bounded and pure, and runs outside the cache mutex.
        policy.read()
    }
}
