use super::*;

#[derive(Clone, Copy)]
pub(super) struct Applied {
    before: resilience::Configuration,
    after: resilience::Configuration,
    depth_changed: bool,
}
fn delivered(delivery: resilience::Delivery) -> Result<(), Error> {
    match delivery {
        resilience::Delivery::Accepted | resilience::Delivery::Coalesced => Ok(()),
        resilience::Delivery::Unavailable => Err(Error::Source(resilience::Error::Closed)),
        resilience::Delivery::Rejected(error) => Err(Error::Source(error)),
    }
}
impl Transition {
    pub(crate) fn epoch(&self) -> super::super::publication::EpochId {
        self.publication.identity()
    }
    pub(crate) fn owns_epoch(&self, id: &super::super::publication::EpochId) -> bool {
        id.matches(&self.publication)
    }
    pub(crate) fn bind_publication(
        &self,
        client: &Client,
    ) -> Result<super::super::publication::Permit, Error> {
        self.check_owner(client)?;
        self.publication.bind()
    }
    pub(crate) fn publication_pending(
        &self,
        permit: &super::super::publication::Permit,
        recovery: bool,
    ) -> Result<(), Error> {
        let state = self.shared.lock()?;
        if !state.transitioning || self.previous.is_none() {
            return Err(Error::Conflict);
        }
        self.publication.pending(permit, recovery)
    }
    pub(crate) fn publication_ready(
        &self,
        permit: &super::super::publication::Permit,
    ) -> Result<(), Error> {
        // The application calls this only after accepted inputs and settlement.
        let state = self.shared.lock()?;
        if !state.transitioning || self.previous.is_none() {
            return Err(Error::Conflict);
        }
        self.publication.ready(permit)
    }

    pub(crate) fn check_owner(&self, client: &Client) -> Result<(), Error> {
        let shared = client.0.upgrade().ok_or(Error::Closed)?;
        if !Arc::ptr_eq(&shared, &self.shared) || self.previous.is_none() {
            return Err(Error::Conflict);
        }
        if !shared.lock()?.transitioning {
            return Err(Error::Conflict);
        }
        Ok(())
    }
    // Only changed file-policy fields supersede existing operational overrides.
    // A concurrent lower-level writer wins over this captured transition.
    pub(crate) fn install(
        &mut self,
        configuration: Configuration,
        context: Arc<resolution::Context>,
        before_file: FilePolicies<'_>,
        after_file: FilePolicies<'_>,
    ) -> Result<(), Error> {
        let before_core = before_file.core;
        let after_core = after_file.core;
        let before = before_core.resilience;
        let after = after_core.resilience;
        let mut state = self.shared.lock()?;
        if !state.transitioning || self.installed {
            return Err(Error::Conflict);
        }
        let revision = state.revision.checked_add(1).ok_or(Error::Revision)?;
        let changed = before != after;
        let expected = if changed {
            self.expected
        } else {
            self.shared.source.configuration().map_err(Error::Source)?
        };
        let mut value = expected.value;
        if before.depth != after.depth {
            value.depth = after.depth;
        }
        if before.from_start != after.from_start {
            value.from_start = after.from_start;
        }
        let configuration = reflect(configuration, &context, value)?;
        let pool = pool::file_changes(&before_core.pool, &after_core.pool, &state.pool);
        let configuration = pool::reflect(configuration, &context, &pool)?;
        let gossip = if before_core.cache_size != after_core.cache_size {
            Arc::new(after_core.cache_size.clone())
        } else {
            state.gossip.clone()
        };
        let configuration = gossip::reflect(configuration, &context, &gossip)?;
        let quota = if before_file.quota != after_file.quota {
            Arc::new(after_file.quota.clone())
        } else {
            state.quota.clone()
        };
        let configuration = quota::reflect(configuration, &context, &quota)?;
        let height = if before_file.height != after_file.height {
            Arc::new(after_file.height.clone())
        } else {
            state.height.clone()
        };
        let configuration = height::reflect(configuration, &context, &height)?;
        let interval = if before_file.interval != after_file.interval {
            Arc::new(after_file.interval.clone())
        } else {
            state.interval.clone()
        };
        let configuration = interval::reflect(configuration, &context, &interval)?;
        let peers = peers::file_changes(before_file.peers, after_file.peers, &state.peers);
        let configuration = peers::reflect(configuration, &context, &peers)?;
        let connection = crate::configuration::network::connection::Policy::file_changes(
            before_file.connection,
            after_file.connection,
            &state.connection,
        );
        let configuration = connection.reflect(configuration, &context)?;
        let monitoring = crate::configuration::monitor::Policy::file_changes(
            before_file.monitoring,
            after_file.monitoring,
            &state.monitoring,
        );
        let configuration = monitoring.reflect(configuration, &context)?;
        let http_cache = crate::configuration::http::cache::Policy::file_changes(
            before_file.http_cache,
            after_file.http_cache,
            &state.http.cache,
        );
        let configuration = http_cache.reflect(configuration, &context)?;
        let http = http::project(&configuration, &context, Some(Arc::new(http_cache)))?;
        let publication = if changed {
            Some(
                self.shared
                    .source
                    .publish(expected, value, before.depth != after.depth)
                    .map_err(Error::Source)?,
            )
        } else {
            None
        };
        let source = publication.as_ref().map_or(expected, |p| p.configuration);
        if changed {
            self.applied = Some(Applied {
                before: expected,
                after: source,
                depth_changed: before.depth != after.depth,
            });
        }
        state.configuration = configuration;
        state.pool = Arc::new(pool);
        state.gossip = gossip;
        state.quota = quota;
        state.height = height;
        state.interval = interval;
        state.peers = peers;
        state.connection = connection;
        state.monitoring = Arc::new(monitoring);
        state.http = http;
        state.context = context;
        state.source = source;
        state.revision = revision;
        self.installed = true;
        // Failure to deliver does not erase the accepted publication. The
        // guard retains its revision for joined recovery or drop compensation.
        if let Some(delivery) = publication.and_then(|p| p.delivery) {
            delivered(delivery)?;
        }
        Ok(())
    }
    // Restore sources before recovery startup: resilience must not activate a
    // failed from-start setting, and pool replay must use the old TTL policy.
    // Never overwrite a newer resilience writer, even with an identical value.
    pub fn prepare_rollback(&mut self) -> Result<(), Error> {
        self.publication.recovery()?;
        self.restore_inputs()
    }
    fn restore_inputs(&mut self) -> Result<(), Error> {
        let mut state = self.shared.lock()?;
        if let Some(applied) = self.applied {
            match self
                .shared
                .source
                .publish(applied.after, applied.before.value, false)
            {
                Ok(_) => {
                    self.notify_recovery |= applied.depth_changed;
                    self.applied = None;
                }
                Err(resilience::Error::Conflict) => self.applied = None,
                Err(error) => return Err(Error::Source(error)),
            }
        }
        if let Some((configuration, context)) = &self.previous {
            let source = self.shared.source.configuration().map_err(Error::Source)?;
            let revision = state.revision.checked_add(1).ok_or(Error::Revision)?;
            let configuration = reflect(configuration.clone(), context, source.value)?;
            let pool = pool::project(&configuration, context)?;
            let gossip = gossip::project(&configuration, context)?;
            let quota = quota::project(&configuration, context)?;
            let height = height::project(&configuration, context)?;
            let interval = interval::project(&configuration, context)?;
            let peers = peers::project(&configuration, context)?;
            let connection = connection::project(&configuration, context)?;
            let monitoring = monitor::project(&configuration, context)?;
            let http = http::project(&configuration, context, None)?;
            state.configuration = configuration;
            state.pool = pool;
            state.gossip = gossip;
            state.quota = quota;
            state.height = height;
            state.interval = interval;
            state.peers = peers;
            state.connection = connection;
            state.monitoring = monitoring;
            state.http = http;
            state.context = context.clone();
            state.source = source;
            state.revision = revision;
        }
        Ok(())
    }
    // The recovered worker is now ready. Restore the complete old cache and
    // reissue a compensated depth event against the actual current source.
    // Keep the fence until its callback barrier and readiness report succeed.
    pub fn recover(&mut self) -> Result<(), Error> {
        self.restore(false)
    }
    pub fn commit(mut self) -> Result<(), Error> {
        {
            // Accepted cache then epoch: no waits or callbacks under either.
            let mut state = self.shared.lock()?;
            self.publication.commit()?;
            state.transitioning = false;
        }
        self.previous.take();
        Ok(())
    }
    pub fn rollback(mut self) -> Result<(), Error> {
        self.publication.discard();
        self.restore(true)?;
        self.previous.take();
        Ok(())
    }
    fn restore(&mut self, release: bool) -> Result<(), Error> {
        if release {
            self.restore_inputs()?;
        } else {
            self.prepare_rollback()?;
        }
        let mut state = self.shared.lock()?;
        if self.notify_recovery {
            delivered(self.shared.source.notify_depth_changed())?;
            self.notify_recovery = false;
        }
        state.transitioning = !release;
        Ok(())
    }
}
impl Drop for Transition {
    fn drop(&mut self) {
        if self.previous.is_some() {
            self.publication.discard();
        }
        if self.previous.is_some() && self.restore(true).is_err() {
            self.shared
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .closed = true;
        }
    }
}
