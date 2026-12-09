use super::*;
use ae_mempool::gossip::{Capacity, CapacityReadError, CapacitySource, CapacityUnavailable};
use num_bigint::BigInt;

pub(super) fn project(
    configuration: &Configuration,
    context: &resolution::Context,
) -> Result<Arc<runtime::GossipPolicy>, Error> {
    let resolved = configuration
        .resolve(context)
        .map_err(|e| Error::Publication(PublishError::Resolution(e)))?;
    runtime::GossipPolicy::resolve(&resolved)
        .map(Arc::new)
        .map_err(|e| Error::Publication(PublishError::Policy(e)))
}
pub(super) fn reflect(
    configuration: Configuration,
    context: &resolution::Context,
    value: &runtime::GossipPolicy,
) -> Result<Configuration, Error> {
    if *project(&configuration, context)? == *value {
        return Ok(configuration);
    }
    // An unchanged captured input is retained without manufacturing a JSON
    // field. A changed noninteger/error cannot be published as a lossy override.
    let integer = value.integer().map_err(|_| {
        Error::Publication(PublishError::Resolution(resolution::Error::Setup(
            "gossip cache input requires coherent context replacement",
        )))
    })?;
    let number: serde_json::Number = integer.to_string().parse().expect("canonical integer");
    let patch = Configuration::from_value(serde_json::json!({"mempool":{"cache_size":number}}))
        .map_err(Error::Configuration)?;
    configuration
        .update(patch, false)
        .map(Update::into_configuration)
        .map_err(Error::Configuration)
}
impl Client {
    fn gossip_input(&self) -> Result<Arc<runtime::GossipPolicy>, CapacityUnavailable> {
        let shared = self.0.upgrade().ok_or(CapacityUnavailable)?;
        let state = shared.lock().map_err(|_| CapacityUnavailable)?;
        Ok(state.gossip.clone())
    }
}
impl CapacitySource for Client {
    fn capacity(&self) -> Result<Arc<BigInt>, CapacityUnavailable> {
        self.gossip_input()?.capacity()
    }
    fn threshold(&self) -> Result<Arc<Capacity>, CapacityReadError> {
        // Release the configuration lock before each selected expansion.
        self.gossip_input()
            .map_err(|_| CapacityReadError::Unavailable)?
            .threshold()
    }
}
