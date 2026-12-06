use super::*;
use crate::configuration::monitor::Policy;

pub(super) fn project(
    configuration: &Configuration,
    context: &resolution::Context,
) -> Result<Arc<Policy>, Error> {
    let resolved = configuration
        .resolve(context)
        .map_err(|e| Error::Publication(PublishError::Resolution(e)))?;
    // Field failures remain lazy, including unused interval/application terms.
    Ok(Arc::new(Policy::resolve(&resolved)))
}
impl Client {
    pub(crate) fn monitoring_policy(&self) -> Result<Arc<Policy>, Error> {
        let shared = self.0.upgrade().ok_or(Error::Closed)?;
        let state = shared.lock()?;
        Ok(state.monitoring.clone())
    }
}
