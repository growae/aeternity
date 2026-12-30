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

    // An observer shares a coordinator with independent workers. A cache
    // commit can run a callback under its lock. Retry on a later owner tick
    // without retaining the lock or resolving a stale configuration.
    pub(crate) fn poll_monitoring_statistics_account(
        &self,
    ) -> std::task::Poll<Result<Option<ae_types::AccountPublicKey>, Error>> {
        self.poll_monitor(Self::statistics_account)
    }

    pub(crate) fn poll_monitoring_publisher_ready(&self) -> std::task::Poll<Result<bool, Error>> {
        self.poll_monitor(|state| Ok(Self::publisher_identity(state)?.secret.is_some()))
    }

    fn poll_monitor<T>(
        &self,
        read: impl FnOnce(&State) -> Result<T, Error>,
    ) -> std::task::Poll<Result<T, Error>> {
        use std::{sync::TryLockError, task::Poll};
        let shared = self.0.upgrade().ok_or(Error::Closed)?;
        let state = match shared.state.try_lock() {
            Ok(state) if !state.closed => state,
            Err(TryLockError::WouldBlock) => return Poll::Pending,
            Ok(_) | Err(TryLockError::Poisoned(_)) => return Poll::Ready(Err(Error::Closed)),
        };
        Poll::Ready(read(&state))
    }

    #[cfg(all(test, feature = "test-support"))]
    pub(crate) fn monitoring_statistics_account(
        &self,
    ) -> Result<Option<ae_types::AccountPublicKey>, Error> {
        let shared = self.0.upgrade().ok_or(Error::Closed)?;
        let state = shared.lock()?;
        Self::statistics_account(&state)
    }

    fn statistics_account(state: &State) -> Result<Option<ae_types::AccountPublicKey>, Error> {
        state
            .configuration
            .resolve(&state.context)
            .and_then(|resolved| crate::configuration::monitor::statistics_account(&resolved))
            .map_err(|e| Error::Publication(PublishError::Resolution(e)))
    }

    pub(crate) fn monitoring_identity(&self) -> Result<Arc<PublisherIdentity>, Error> {
        let shared = self.0.upgrade().ok_or(Error::Closed)?;
        let state = shared.lock()?;
        Self::publisher_identity(&state).map(Arc::new)
    }

    fn publisher_identity(state: &State) -> Result<PublisherIdentity, Error> {
        // Resolve both fields under one accepted cache revision. Intermediate
        // key patches remain stored; validation errors belong to the next job,
        // not to the general configuration-update API. No wait crosses this lock.
        let resolved = state
            .configuration
            .resolve(&state.context)
            .map_err(|e| Error::Publication(PublishError::Resolution(e)))?;
        PublisherIdentity::resolve(&resolved)
            .map_err(|e| Error::Publication(PublishError::Resolution(e)))
    }

    pub(crate) fn poll_monitoring_policy(&self) -> std::task::Poll<Result<Arc<Policy>, Error>> {
        self.poll_monitor(|state| Ok(state.monitoring.clone()))
    }

    pub(crate) fn monitoring_policy(&self) -> Result<Arc<Policy>, Error> {
        let shared = self.0.upgrade().ok_or(Error::Closed)?;
        let state = shared.lock()?;
        Ok(state.monitoring.clone())
    }
}
