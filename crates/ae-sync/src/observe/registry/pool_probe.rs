use super::sampled_probe::{Input, Kind as ProbeKind};
use super::*;
use crate::{bindings, observe::pool};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PoolProbeOptions {
    pub sampling: pool::worker::Options,
    pub enabled: bool,
    pub cache_ms: u64,
}
impl Default for PoolProbeOptions {
    fn default() -> Self {
        Self {
            sampling: Default::default(),
            enabled: true,
            cache_ms: 0,
        }
    }
}
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PoolProbeSettings {
    pub sampling: Option<pool::worker::Options>,
    pub enabled: Option<bool>,
    pub cache_ms: Option<u64>,
}
impl Store {
    pub fn install_pool_probe(&self, options: &PoolProbeOptions) -> Result<(), Error> {
        self.install_pool_probe_at(&ProbeKind::Pool.name(), options)
    }
    pub fn install_pool_probe_at(
        &self,
        name: &Name,
        options: &PoolProbeOptions,
    ) -> Result<(), Error> {
        self.install_sampled_probe(
            name,
            ProbeKind::Pool,
            Input::Pool(Default::default()),
            options,
        )
    }
    pub fn bind_pool_probe(&self, admission: bindings::Admission) -> Result<(), Error> {
        self.bind_pool_probe_at(&ProbeKind::Pool.name(), admission)
    }
    pub fn bind_pool_probe_at(
        &self,
        name: &Name,
        admission: bindings::Admission,
    ) -> Result<(), Error> {
        let s = self.lock();
        s.open()?;
        let probe = s
            .entries
            .get(name)
            .ok_or(Error::NotFound)?
            .sampled_probe
            .as_ref()
            .ok_or(Error::TypeMismatch)?;
        let Input::Pool(input) = &probe.input else {
            return Err(Error::TypeMismatch);
        };
        input.bind(admission);
        Ok(())
    }
    /// Binds every currently registered pool probe, including disabled entries.
    /// Later registrations require another binding. An empty selection is valid.
    pub fn bind_pool_probes(&self, admission: bindings::Admission) -> Result<usize, Error> {
        let s = self.lock();
        s.open()?;
        let mut count = 0;
        for entry in s.entries.values() {
            if let Some(probe) = &entry.sampled_probe
                && let Input::Pool(input) = &probe.input
            {
                input.bind(admission.clone());
                count += 1;
            }
        }
        Ok(count)
    }
    pub fn sample_pool_probe(&self) -> Result<u64, Error> {
        self.sample_pool_probe_at(&ProbeKind::Pool.name())
    }
    pub fn sample_pool_probe_at(&self, name: &Name) -> Result<u64, Error> {
        self.sample_probe(name, ProbeKind::Pool)
    }
    pub fn pool_probe_info(&self) -> Result<Option<pool::worker::Info>, Error> {
        self.pool_probe_info_at(&ProbeKind::Pool.name())
    }
    pub fn pool_probe_info_at(&self, name: &Name) -> Result<Option<pool::worker::Info>, Error> {
        self.sampled_info(name, ProbeKind::Pool)
    }
    pub fn pool_probe_options(&self) -> Result<PoolProbeOptions, Error> {
        self.pool_probe_options_at(&ProbeKind::Pool.name())
    }
    pub fn pool_probe_options_at(&self, name: &Name) -> Result<PoolProbeOptions, Error> {
        self.sampled_options(name, ProbeKind::Pool)
    }
    pub fn set_pool_probe(&self, settings: PoolProbeSettings) -> Result<(), Error> {
        self.set_pool_probe_at(&ProbeKind::Pool.name(), settings)
    }
    pub fn set_pool_probe_at(&self, name: &Name, settings: PoolProbeSettings) -> Result<(), Error> {
        let _control = self.control();
        self.sampled_settings_locked(name, ProbeKind::Pool, settings)
    }
}
#[cfg(test)]
mod tests;
