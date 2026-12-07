use super::*;
use crate::configuration::http::cache::Policy;

pub(super) fn project(
    configuration: &Configuration,
    context: &resolution::Context,
) -> Result<Arc<Policy>, Error> {
    let resolved = configuration
        .resolve(context)
        .map_err(|e| Error::Publication(PublishError::Resolution(e)))?;
    Ok(Arc::new(Policy::resolve(&resolved)))
}
impl Client {
    pub(crate) fn http_cache_policy(&self) -> Result<Arc<Policy>, Error> {
        let shared = self.0.upgrade().ok_or(Error::Closed)?;
        let state = shared.lock()?;
        Ok(state.http_cache.clone())
    }
}
