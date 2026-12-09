use super::*;
use crate::configuration::discovery::height::Policy;
use ae_chain::gossip::height::{Binding, Numeric, ReadError, Source};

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
            resolution::Error::Setup("gossip height requires coherent context replacement"),
        )))?;
    let patch =
        Configuration::from_value(serde_json::json!({"sync":{"gossip_allowed_height_from_top":n}}))
            .map_err(Error::Configuration)?;
    configuration
        .update(patch, false)
        .map(Update::into_configuration)
        .map_err(Error::Configuration)
}
struct Reader(Client);
impl Source for Reader {
    fn read(&self) -> Result<Numeric, ReadError> {
        let policy = {
            let shared = self.0.0.upgrade().ok_or(ReadError::Unavailable)?;
            let state = shared.lock().map_err(|_| ReadError::Unavailable)?;
            state.height.clone()
        };
        // Expansion is bounded and pure, and runs outside the cache mutex.
        policy.read()
    }
}

impl Client {
    pub fn gossip_height(&self) -> Result<Binding, ReadError> {
        let shared = self.0.upgrade().ok_or(ReadError::Unavailable)?;
        drop(shared.lock().map_err(|_| ReadError::Unavailable)?);
        Ok(Binding::with_identity(
            shared.height_identity.clone(),
            Arc::new(Reader(self.clone())),
        ))
    }
}
