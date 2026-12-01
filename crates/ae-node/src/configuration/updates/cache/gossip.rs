use super::*;
use ae_mempool::gossip::{CapacitySource, CapacityUnavailable};
use num_bigint::BigInt;

pub(super) fn project(
    configuration: &Configuration,
    context: &resolution::Context,
) -> Result<Arc<BigInt>, Error> {
    let resolved = configuration
        .resolve(context)
        .map_err(|e| Error::Publication(PublishError::Resolution(e)))?;
    runtime::gossip_capacity(&resolved)
        .map(Arc::new)
        .map_err(|e| Error::Publication(PublishError::Policy(e)))
}
pub(super) fn reflect(
    configuration: Configuration,
    context: &resolution::Context,
    value: &BigInt,
) -> Result<Configuration, Error> {
    if *project(&configuration, context)? == *value {
        return Ok(configuration);
    }
    let number: serde_json::Number = value.to_string().parse().expect("canonical integer");
    let patch = Configuration::from_value(serde_json::json!({"mempool":{"cache_size":number}}))
        .map_err(Error::Configuration)?;
    configuration
        .update(patch, false)
        .map(Update::into_configuration)
        .map_err(Error::Configuration)
}
impl CapacitySource for Client {
    fn capacity(&self) -> Result<Arc<BigInt>, CapacityUnavailable> {
        let shared = self.0.upgrade().ok_or(CapacityUnavailable)?;
        let state = shared.lock().map_err(|_| CapacityUnavailable)?;
        Ok(state.gossip.clone())
    }
}
