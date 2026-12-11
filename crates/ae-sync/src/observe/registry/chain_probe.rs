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
        self.install_chain_probe_at(&ProbeKind::Chain.name(), database, options)
    }
    pub fn install_chain_probe_at(
        &self,
        name: &Name,
        database: &Arc<Database>,
        options: &ChainProbeOptions,
    ) -> Result<(), Error> {
        self.install_sampled_probe(
            name,
            ProbeKind::Chain,
            Input::Chain(chain::Input::new(database)),
            &options.into(),
        )
    }
    pub fn sample_chain_probe(&self) -> Result<u64, Error> {
        self.sample_chain_probe_at(&ProbeKind::Chain.name())
    }
    pub fn sample_chain_probe_at(&self, name: &Name) -> Result<u64, Error> {
        self.sample_probe(name, ProbeKind::Chain)
    }
    pub fn chain_probe_info(&self) -> Result<Option<pool::worker::Info>, Error> {
        self.chain_probe_info_at(&ProbeKind::Chain.name())
    }
    pub fn chain_probe_info_at(&self, name: &Name) -> Result<Option<pool::worker::Info>, Error> {
        self.sampled_info(name, ProbeKind::Chain)
    }
    pub fn chain_probe_options(&self) -> Result<ChainProbeOptions, Error> {
        self.chain_probe_options_at(&ProbeKind::Chain.name())
    }
    pub fn chain_probe_options_at(&self, name: &Name) -> Result<ChainProbeOptions, Error> {
        self.sampled_options(name, ProbeKind::Chain).map(Into::into)
    }
    pub fn set_chain_probe(&self, settings: ChainProbeSettings) -> Result<(), Error> {
        self.set_chain_probe_at(&ProbeKind::Chain.name(), settings)
    }
    pub fn set_chain_probe_at(
        &self,
        name: &Name,
        settings: ChainProbeSettings,
    ) -> Result<(), Error> {
        let _control = self.control();
        self.sampled_settings_locked(name, ProbeKind::Chain, settings)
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
        // Each registered callback has its own event clock and writes to the
        // original fixed histogram names, regardless of its registration name.
        // This deterministic traversal does not prescribe native actor order.
        let names: Vec<_> = s
            .entries
            .iter()
            .filter_map(|(name, entry)| {
                entry
                    .sampled_probe
                    .as_ref()
                    .filter(|probe| {
                        probe.kind == ProbeKind::Chain
                            && probe.owner.is_some()
                            && entry.metric.entry.enabled
                    })
                    .map(|_| name.clone())
            })
            .collect();
        for name in names {
            let entry = s.entries.get_mut(&name).expect("locked chain entry");
            let probe = entry.sampled_probe.as_mut().expect("chain callback");
            let elapsed = probe
                .intervals
                .event(event, time.clone(), self.limits.report)
                .map_err(sampled_probe::error)?;
            // Clock advancement and histogram admission share the registry
            // lock, so an event cannot leak into a replacement callback owner.
            if let Some(elapsed) = elapsed {
                self.update_locked(
                    &mut s,
                    &predefined::name(event.suffix()),
                    &Value::Integer(elapsed),
                )?;
            }
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests;
