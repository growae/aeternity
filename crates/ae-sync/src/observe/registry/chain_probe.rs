use super::sampled_probe::{Input, Kind as ProbeKind};
use super::*;
use crate::observe::{chain_probe as chain, pool};
use ae_storage::Database;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChainProbeOptions {
    pub sampling: pool::worker::Options,
    pub enabled: bool,
    pub cache_ms: u64,
}
impl Default for ChainProbeOptions {
    fn default() -> Self {
        Self {
            sampling: chain::default_options(),
            enabled: true,
            cache_ms: 0,
        }
    }
}
impl From<PoolProbeOptions> for ChainProbeOptions {
    fn from(value: PoolProbeOptions) -> Self {
        Self {
            sampling: value.sampling,
            enabled: value.enabled,
            cache_ms: value.cache_ms,
        }
    }
}
impl From<&ChainProbeOptions> for PoolProbeOptions {
    fn from(value: &ChainProbeOptions) -> Self {
        Self {
            sampling: value.sampling.clone(),
            enabled: value.enabled,
            cache_ms: value.cache_ms,
        }
    }
}
pub type ChainProbeSettings = PoolProbeSettings;
impl Store {
    pub fn install_chain_probe(
        &self,
        database: &Arc<Database>,
        options: &ChainProbeOptions,
    ) -> Result<(), Error> {
        self.install_sampled_probe(
            ProbeKind::Chain,
            Input::Chain(chain::Input::new(database)),
            &options.into(),
        )
    }
    pub fn sample_chain_probe(&self) -> Result<u64, Error> {
        self.sample_probe(ProbeKind::Chain)
    }
    pub fn chain_probe_info(&self) -> Result<Option<pool::worker::Info>, Error> {
        self.sampled_info(ProbeKind::Chain)
    }
    pub fn chain_probe_options(&self) -> Result<ChainProbeOptions, Error> {
        self.sampled_options(ProbeKind::Chain).map(Into::into)
    }
    pub fn set_chain_probe(&self, settings: ChainProbeSettings) -> Result<(), Error> {
        let _control = self.control();
        self.sampled_settings_locked(ProbeKind::Chain, settings)
    }
    pub(super) fn chain_event(
        &self,
        event: chain::Event,
        time: chain::Timestamp,
    ) -> Result<bool, Error> {
        let mut s = self.lock();
        if !s.chain_events_owned {
            return Ok(false);
        }
        if s.closed {
            return Ok(true);
        }
        let Some(entry) = s.entries.get_mut(&ProbeKind::Chain.name()) else {
            return Ok(true);
        };
        if !entry.metric.entry.enabled {
            return Ok(true);
        }
        let Some(probe) = entry.sampled_probe.as_mut() else {
            return Ok(true);
        };
        if probe.owner.is_none() {
            return Ok(true);
        }
        let elapsed = probe
            .intervals
            .event(event, time, self.limits.report)
            .map_err(sampled_probe::error)?;
        // Clock advancement and bounded histogram admission share the registry
        // lock. Disable/delete cannot return before an accepted event delivers
        // its interval, and an old event cannot leak into a fresh probe owner.
        if let Some(elapsed) = elapsed {
            self.update_locked(
                &mut s,
                &predefined::name(event.suffix()),
                &Value::Integer(elapsed),
            )?;
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests;
