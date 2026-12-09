// aeu_env:update_config stores a recursively merged map but publishes only
// the supplied patch. Full-cache publication is a separate operation.
use super::{Configuration, Error, budget, merge, resolution, runtime};
use ae_sync::resilience;

pub(crate) struct FilePolicies<'a> {
    pub core: &'a runtime::Core,
    pub quota: &'a super::discovery::quota::Policy,
    pub height: &'a super::discovery::height::Policy,
    pub interval: &'a super::network::interval::Policy,
    pub peers: &'a super::network::registry::Policy,
    pub connection: &'a super::network::connection::Policy,
    pub monitoring: &'a super::monitor::Policy,
    pub http_cache: &'a super::http::cache::Policy,
}

mod cache;
pub(crate) mod publication;
pub use cache::{Accepted, Client, Error as CacheError, Owner, Snapshot, Transition};

#[derive(Clone, Debug)]
pub struct Update {
    before: Option<Configuration>,
    configuration: Configuration,
    notification: Option<Configuration>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PublishError {
    Resolution(resolution::Error),
    Policy(runtime::Error),
    Network(super::network::Error),
    Discovery(super::discovery::Error),
    Source(resilience::Error),
}
impl std::fmt::Display for PublishError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "configuration publication error: {self:?}")
    }
}
impl std::error::Error for PublishError {}

impl Configuration {
    // The patch is independently validated at construction, as in the native
    // update_config entry point. Validation/merge do not mutate a live cache.
    pub fn update(&self, patch: Self, notify: bool) -> Result<Update, Error> {
        let mut value = self.value.clone();
        merge(&mut value, patch.value.clone())?;
        budget(&value)?;
        Ok(Update {
            before: Some(self.clone()),
            configuration: Self { value },
            notification: notify.then_some(patch),
        })
    }

    // Use only when the owner intends to replace the full cache, rather than
    // overlay a patch. A notification then contains the entire replacement.
    pub fn replacement(self, notify: bool) -> Update {
        Update {
            before: None,
            notification: notify.then(|| self.clone()),
            configuration: self,
        }
    }
}
impl Update {
    pub fn configuration(&self) -> &Configuration {
        &self.configuration
    }
    pub fn notification(&self) -> Option<&Configuration> {
        self.notification.as_ref()
    }
    pub fn into_configuration(self) -> Configuration {
        self.configuration
    }
    // Publish the resilience projection into its actual retained source. The
    // owner must retain the resulting full configuration after acceptance,
    // including when the notification is unavailable or its callback fails.
    // Other runtime consumers and service replacement remain owner operations.
    pub fn publish_resilience(
        &self,
        context: &resolution::Context,
        source: &resilience::Source,
        expected: resilience::Configuration,
    ) -> Result<resilience::Publication, PublishError> {
        let policy = |configuration: &Configuration| {
            let resolved = configuration
                .resolve(context)
                .map_err(PublishError::Resolution)?;
            runtime::resilience(&resolved).map_err(PublishError::Policy)
        };
        if let Some(before) = &self.before
            && policy(before)? != expected.value
        {
            return Err(PublishError::Source(resilience::Error::Conflict));
        }
        let value = policy(&self.configuration)?;
        let notify = self.notification.as_ref().is_some_and(|patch| {
            patch
                .get(&["sync", "sync_allowed_height_from_top"])
                .is_some()
        });
        source
            .publish(expected, value, notify)
            .map_err(PublishError::Source)
    }
}
