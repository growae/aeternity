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
        self.install_sampled_probe(ProbeKind::Pool, Input::Pool(Default::default()), options)
    }
    pub fn bind_pool_probe(&self, admission: bindings::Admission) -> Result<(), Error> {
        let s = self.lock();
        s.open()?;
        let probe = s
            .entries
            .get(&ProbeKind::Pool.name())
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
    pub fn sample_pool_probe(&self) -> Result<u64, Error> {
        self.sample_probe(ProbeKind::Pool)
    }
    pub fn pool_probe_info(&self) -> Result<Option<pool::worker::Info>, Error> {
        self.sampled_info(ProbeKind::Pool)
    }
    pub fn pool_probe_options(&self) -> Result<PoolProbeOptions, Error> {
        self.sampled_options(ProbeKind::Pool)
    }
    pub fn set_pool_probe(&self, settings: PoolProbeSettings) -> Result<(), Error> {
        let _control = self.control();
        self.sampled_settings_locked(ProbeKind::Pool, settings)
    }
}
#[cfg(test)]
mod tests;
