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
        before: ae_chain::resilience::Config,
        after: ae_chain::resilience::Config,
    ) -> Result<(), Error> {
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
    // Restore the source before starting recovery services, so startup cannot
    // activate a failed candidate's from-start setting. Never overwrite a
    // newer writer, even when that writer happened to publish the same value.
    pub fn prepare_rollback(&mut self) -> Result<(), Error> {
        let _state = self.shared.lock()?;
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
        Ok(())
    }
    // The recovered worker is now ready. Restore the complete old cache and
    // reissue a compensated depth event against the actual current source.
    // Keep the fence until its callback barrier and readiness report succeed.
    pub fn recover(&mut self) -> Result<(), Error> {
        self.restore(false)
    }
    pub fn commit(mut self) -> Result<(), Error> {
        self.shared.lock()?.transitioning = false;
        self.previous.take();
        Ok(())
    }
    pub fn rollback(mut self) -> Result<(), Error> {
        self.restore(true)?;
        self.previous.take();
        Ok(())
    }
    fn restore(&mut self, release: bool) -> Result<(), Error> {
        self.prepare_rollback()?;
        let Some((configuration, context)) = &self.previous else {
            return Ok(());
        };
        let mut state = self.shared.lock()?;
        let source = self.shared.source.configuration().map_err(Error::Source)?;
        let revision = state.revision.checked_add(1).ok_or(Error::Revision)?;
        let configuration = reflect(configuration.clone(), context, source.value)?;
        state.configuration = configuration;
        state.context = context.clone();
        state.source = source;
        state.revision = revision;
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
        if self.previous.is_some() && self.restore(true).is_err() {
            self.shared
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .closed = true;
        }
    }
}
