use super::*;
use std::sync::{Arc, Mutex, MutexGuard, Weak};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    Closed,
    Busy,
    Conflict,
    Revision,
    Configuration(super::super::Error),
    Publication(PublishError),
    Source(resilience::Error),
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "configuration cache error: {self:?}")
    }
}
impl std::error::Error for Error {}

struct State {
    configuration: Configuration,
    context: Arc<resolution::Context>,
    source: resilience::Configuration,
    revision: u64,
    closed: bool,
    transitioning: bool,
    pool: Arc<ae_mempool::pool::Config>,
    gossip: Arc<runtime::GossipPolicy>,
    quota: Arc<super::super::discovery::quota::Policy>,
    height: Arc<super::super::discovery::height::Policy>,
    interval: Arc<super::super::network::interval::Policy>,
    peers: crate::configuration::network::registry::Policy,
    connection: crate::configuration::network::connection::Policy,
    monitoring: Arc<crate::configuration::monitor::Policy>,
    http: http::Policies,
}
struct Shared {
    height_identity: ae_chain::gossip::height::Identity,
    source: resilience::Source,
    failures: Arc<ae_mempool::pool::FailureSettings>,
    state: Mutex<State>,
}
pub struct Owner(Arc<Shared>);
// A client cannot keep the application cache or policy parent alive.
#[derive(Clone)]
pub struct Client(Weak<Shared>);
mod connection;
mod gossip;
mod height;
mod http;
mod interval;
mod monitor;
#[cfg(test)]
mod parents;
mod peers;
mod pool;
mod quota;
mod transition;

pub struct Transition {
    publication: super::publication::Issuer,
    shared: Arc<Shared>,
    previous: Option<(Configuration, Arc<resolution::Context>)>,
    expected: resilience::Configuration,
    applied: Option<transition::Applied>,
    installed: bool,
    notify_recovery: bool,
}

#[derive(Clone, Debug)]
pub struct Snapshot {
    pub configuration: Configuration,
    pub revision: u64,
    pub source: resilience::Configuration,
    pub policy: ae_chain::resilience::Snapshot,
    pub transitioning: bool,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Accepted {
    pub revision: u64,
    pub publication: resilience::Publication,
}
fn policy(
    configuration: &Configuration,
    context: &resolution::Context,
) -> Result<ae_chain::resilience::Config, Error> {
    let resolved = configuration
        .resolve(context)
        .map_err(|e| Error::Publication(PublishError::Resolution(e)))?;
    runtime::resilience(&resolved).map_err(|e| Error::Publication(PublishError::Policy(e)))
}
// Lower-level embedding clients can also write the retained policy source.
// Reflect only fields they changed; do not synthesize absent default keys.
fn reflect(
    configuration: Configuration,
    context: &resolution::Context,
    value: ae_chain::resilience::Config,
) -> Result<Configuration, Error> {
    let before = policy(&configuration, context)?;
    let mut sync = serde_json::Map::new();
    if before.depth != value.depth {
        sync.insert("sync_allowed_height_from_top".into(), value.depth.into());
    }
    if before.from_start != value.from_start {
        sync.insert("resist_forks_from_start".into(), value.from_start.into());
    }
    if sync.is_empty() {
        return Ok(configuration);
    }
    let patch = Configuration::from_value(serde_json::json!({"sync":sync}))
        .map_err(Error::Configuration)?;
    configuration
        .update(patch, false)
        .map(Update::into_configuration)
        .map_err(Error::Configuration)
}
impl Shared {
    fn lock(&self) -> Result<MutexGuard<'_, State>, Error> {
        let state = self.state.lock().map_err(|_| Error::Closed)?;
        if state.closed {
            return Err(Error::Closed);
        }
        Ok(state)
    }
    fn refresh(&self, state: &mut State) -> Result<(), Error> {
        let source = self.source.configuration().map_err(Error::Source)?;
        if source != state.source {
            let revision = state.revision.checked_add(1).ok_or(Error::Revision)?;
            let configuration = reflect(state.configuration.clone(), &state.context, source.value)?;
            state.configuration = configuration;
            state.source = source;
            state.revision = revision;
        }
        Ok(())
    }
}
impl Owner {
    pub fn new(
        configuration: Configuration,
        context: Arc<resolution::Context>,
        source: resilience::Source,
    ) -> Result<Self, Error> {
        let current = source.configuration().map_err(Error::Source)?;
        if policy(&configuration, &context)? != current.value {
            return Err(Error::Conflict);
        }
        let pool = pool::project(&configuration, &context)?;
        let gossip = gossip::project(&configuration, &context)?;
        let quota = quota::project(&configuration, &context)?;
        let height = height::project(&configuration, &context)?;
        let interval = interval::project(&configuration, &context)?;
        let peers = peers::project(&configuration, &context)?;
        let connection = connection::project(&configuration, &context)?;
        let monitoring = monitor::project(&configuration, &context)?;
        let http = http::project(&configuration, &context, None)?;
        // Native aeutils_app claims the failure-settings table during startup.
        // Configuration publication and service replacement retain this owner.
        let resolved = configuration
            .resolve(&context)
            .map_err(|e| Error::Publication(PublishError::Resolution(e)))?;
        let failures = Arc::new(
            runtime::failure_settings(&resolved)
                .map_err(|e| Error::Publication(PublishError::Policy(e)))?,
        );
        Ok(Self(Arc::new(Shared {
            height_identity: Default::default(),
            source,
            failures,
            state: Mutex::new(State {
                configuration,
                context,
                source: current,
                revision: 0,
                closed: false,
                transitioning: false,
                pool,
                gossip,
                quota,
                height,
                interval,
                peers,
                connection,
                monitoring,
                http,
            }),
        })))
    }
    pub fn client(&self) -> Client {
        Client(Arc::downgrade(&self.0))
    }
    // Called only after replacement services reach readiness. File inputs
    // replace service configuration, while database-lifetime policy overrides
    // remain authoritative. This does not publish a new policy notification.
    pub(crate) fn install_service_inputs(
        &self,
        configuration: Configuration,
        context: Arc<resolution::Context>,
    ) -> Result<(), Error> {
        let mut state = self.0.lock()?;
        let source = self.0.source.configuration().map_err(Error::Source)?;
        let revision = state.revision.checked_add(1).ok_or(Error::Revision)?;
        let configuration = reflect(configuration, &context, source.value)?;
        let configuration = pool::reflect(configuration, &context, &state.pool)?;
        let configuration = gossip::reflect(configuration, &context, &state.gossip)?;
        let configuration = quota::reflect(configuration, &context, &state.quota)?;
        let configuration = height::reflect(configuration, &context, &state.height)?;
        let configuration = interval::reflect(configuration, &context, &state.interval)?;
        let configuration = peers::reflect(configuration, &context, &state.peers)?;
        let configuration = state.connection.reflect(configuration, &context)?;
        let configuration = state.monitoring.reflect(configuration, &context)?;
        let configuration = state.http.cache.reflect(configuration, &context)?;
        let http = http::project(&configuration, &context, Some(state.http.cache.clone()))?;
        state.http = http;
        state.configuration = configuration;
        state.context = context;
        state.source = source;
        state.revision = revision;
        Ok(())
    }
}
impl Drop for Owner {
    fn drop(&mut self) {
        self.0
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .closed = true;
    }
}
impl Client {
    pub(crate) fn channel_policy(&self) -> Result<crate::configuration::channels::Policy, Error> {
        let shared = self.0.upgrade().ok_or(Error::Closed)?;
        let state = shared.lock()?;
        crate::configuration::channels::Policy::from_user(state.configuration.user_map())
            .map_err(|_| Error::Configuration(super::super::Error::Format))
    }
    pub(crate) fn peer_analytics_enabled(&self) -> Result<bool, Error> {
        let shared = self.0.upgrade().ok_or(Error::Closed)?;
        let state = shared.lock()?;
        // This schema-validated boolean cannot contain setup variables. Read
        // only its user/schema value, without cloning or expanding the entire
        // configuration, or falling back to application environment settings.
        Ok(state
            .configuration
            .get_or_schema_default(&["sync", "peer_analytics"])
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false))
    }
    // Reserve the cache through validation, joined replacement and recovery.
    // Already accepted patches precede this fence; later patches are rejected.
    pub fn begin_transition(&self) -> Result<Transition, Error> {
        let shared = self.0.upgrade().ok_or(Error::Closed)?;
        let mut state = shared.lock()?;
        shared.refresh(&mut state)?;
        if state.transitioning {
            return Err(Error::Busy);
        }
        let previous = (state.configuration.clone(), state.context.clone());
        let expected = state.source;
        state.transitioning = true;
        drop(state);
        Ok(Transition {
            publication: super::publication::Issuer::default(),
            shared,
            previous: Some(previous),
            expected,
            applied: None,
            installed: false,
            notify_recovery: false,
        })
    }
    pub fn snapshot(&self) -> Result<Snapshot, Error> {
        let shared = self.0.upgrade().ok_or(Error::Closed)?;
        let mut state = shared.lock()?;
        shared.refresh(&mut state)?;
        Ok(Snapshot {
            configuration: state.configuration.clone(),
            revision: state.revision,
            source: state.source,
            policy: shared.source.snapshot().map_err(Error::Source)?,
            transitioning: state.transitioning,
        })
    }
    // The caller executes bounded preparation outside the async runtime and
    // supplies its acceptance fence. Accepted writes survive caller disconnect.
    pub fn update(
        &self,
        patch: Configuration,
        notify: bool,
        expected_revision: Option<u64>,
        accepting: impl FnOnce() -> bool,
    ) -> Result<Accepted, Error> {
        let shared = self.0.upgrade().ok_or(Error::Closed)?;
        let mut state = shared.lock()?;
        if state.transitioning {
            return Err(Error::Busy);
        }
        shared.refresh(&mut state)?;
        if expected_revision.is_some_and(|expected| expected != state.revision) {
            return Err(Error::Conflict);
        }
        shared.apply(&mut state, patch, notify, accepting)
    }
    // Atomic absence check and ordinary schema/projection publication. No
    // request can observe absence and then overwrite a concurrent user update.
    pub(crate) fn suggest<E: From<Error>>(
        &self,
        path: &[&str],
        patch: impl FnOnce() -> Result<Configuration, E>,
        accepting: impl FnOnce() -> bool,
    ) -> Result<bool, E> {
        let shared = self.0.upgrade().ok_or(Error::Closed)?;
        let mut state = shared.lock()?;
        if state.transitioning {
            return Err(Error::Busy.into());
        }
        shared.refresh(&mut state)?;
        if state.configuration.get(path).is_some() {
            return Ok(false);
        }
        // Only absent keys need a proposed value. A configured value wins
        // even if the unused proposal would fail schema validation.
        shared.apply(&mut state, patch()?, false, accepting)?;
        Ok(true)
    }
}

impl Shared {
    fn apply(
        &self,
        state: &mut State,
        patch: Configuration,
        notify: bool,
        accepting: impl FnOnce() -> bool,
    ) -> Result<Accepted, Error> {
        let revision = state.revision.checked_add(1).ok_or(Error::Revision)?;
        let updates_cors = patch.get(&["http", "cors"]).is_some();
        let update = state
            .configuration
            .update(patch, notify)
            .map_err(Error::Configuration)?;
        // Prepare every connected lazy consumer before accepting any source
        // publication. The shared lock makes the cache and projection one read.
        let pool = pool::project(update.configuration(), &state.context)?;
        let gossip = gossip::project(update.configuration(), &state.context)?;
        let quota = quota::project(update.configuration(), &state.context)?;
        let height = height::project(update.configuration(), &state.context)?;
        let interval = interval::project(update.configuration(), &state.context)?;
        let peers = peers::project(update.configuration(), &state.context)?;
        let connection = connection::project(update.configuration(), &state.context)?;
        let monitoring = monitor::project(update.configuration(), &state.context)?;
        let http = http::project(update.configuration(), &state.context, None)?;
        if updates_cors {
            http.cors()?;
        }
        if !accepting() {
            return Err(Error::Closed);
        }
        let publication = update
            .publish_resilience(&state.context, &self.source, state.source)
            .map_err(Error::Publication)?;
        // A rejected/unavailable notification does not undo the stored value.
        state.configuration = update.into_configuration();
        state.pool = pool;
        state.gossip = gossip;
        state.quota = quota;
        state.height = height;
        state.interval = interval;
        state.peers = peers;
        state.connection = connection;
        state.monitoring = monitoring;
        state.http = http;
        state.source = publication.configuration;
        state.revision = revision;
        Ok(Accepted {
            revision,
            publication,
        })
    }
}
