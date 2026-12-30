use super::*;
use crate::configuration::monitor::{Policy, PublisherIdentity};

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
    pub(crate) fn monitoring_publisher_autostart(&self) -> Result<bool, Error> {
        let shared = self.0.upgrade().ok_or(Error::Closed)?;
        let state = shared.lock()?;
        state
            .configuration
            .resolve(&state.context)
            .and_then(|resolved| {
                Ok(
                    crate::configuration::monitor::publisher_autostart(&resolved)?
                        && PublisherIdentity::resolve(&resolved)?.secret.is_some(),
                )
            })
            .map_err(|e| Error::Publication(PublishError::Resolution(e)))
    }

    pub(crate) fn monitoring_statistics_account(
        &self,
    ) -> Result<Option<ae_types::AccountPublicKey>, Error> {
        let shared = self.0.upgrade().ok_or(Error::Closed)?;
        let state = shared.lock()?;
        state
            .configuration
            .resolve(&state.context)
            .and_then(|resolved| crate::configuration::monitor::statistics_account(&resolved))
            .map_err(|e| Error::Publication(PublishError::Resolution(e)))
    }

    pub(crate) fn monitoring_identity(&self) -> Result<Arc<PublisherIdentity>, Error> {
        let shared = self.0.upgrade().ok_or(Error::Closed)?;
        let state = shared.lock()?;
        // Resolve both fields under one accepted cache revision. Intermediate
        // key patches remain stored; validation errors belong to the next job,
        // not to the general configuration-update API. No wait crosses this lock.
        let resolved = state
            .configuration
            .resolve(&state.context)
            .map_err(|e| Error::Publication(PublishError::Resolution(e)))?;
        PublisherIdentity::resolve(&resolved)
            .map(Arc::new)
            .map_err(|e| Error::Publication(PublishError::Resolution(e)))
    }

    pub(crate) fn monitoring_policy(&self) -> Result<Arc<Policy>, Error> {
        let shared = self.0.upgrade().ok_or(Error::Closed)?;
        let state = shared.lock()?;
        Ok(state.monitoring.clone())
    }
}
