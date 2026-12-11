use super::*;
use sampled_probe::{Input, Kind as ProbeKind};

/// Resolved Rust provider specifications. Provider evaluation happens before
/// ensure checks the requested ad_hoc type, as in exometer_admin.
#[derive(Clone)]
pub enum Specification {
    Scalar {
        kind: Kind,
        enabled: bool,
        cache_ms: u64,
    },
    Histogram(HistogramOptions),
    Pool(PoolProbeOptions),
    Chain {
        database: Arc<ae_storage::Database>,
        options: ChainProbeOptions,
    },
    Runtime {
        source: Option<Arc<dyn crate::observe::runtime_probe::worker::Source>>,
        options: RuntimeProbeOptions,
    },
}
impl Store {
    /// The caller has selected an explicit probe catalog, even if empty.
    /// Observer snapshots and fallback interval events must not recreate the
    /// canonical probes that this catalog omits or subsequently deletes.
    pub fn configure_probe_catalog(&self) -> Result<(), Error> {
        let _control = self.control();
        let mut s = self.lock();
        s.open()?;
        if !s.owned {
            return Err(Error::Closed);
        }
        s.chain_events_owned = true;
        s.pool_probe_owned = true;
        s.runtime_probe_owned = true;
        Ok(())
    }
    pub fn ensure_ad_hoc(
        self: &Arc<Self>,
        name: &Name,
        specification: Specification,
    ) -> Result<(), Error> {
        let _control = self.control();
        self.scalar_name(name)?;
        let s = self.lock();
        s.open()?;
        if let Some(entry) = s.entries.get(name) {
            // Compare with the requested type, not the resolved provider type.
            return if entry.metric.entry.kind == "ad_hoc" {
                Ok(())
            } else {
                Err(Error::TypeMismatch)
            };
        }
        drop(s);
        match specification {
            Specification::Scalar {
                kind,
                enabled,
                cache_ms,
            } => self.register_cached_locked(name, kind, enabled, false, cache_ms),
            Specification::Histogram(options) => {
                self.register_histogram_locked(name, &options, false)
            }
            Specification::Pool(options) => self.install_sampled_probe_locked(
                name,
                ProbeKind::Pool,
                Input::Pool(Default::default()),
                &options,
            ),
            Specification::Chain { database, options } => self.install_sampled_probe_locked(
                name,
                ProbeKind::Chain,
                Input::Chain(crate::observe::chain_probe::Input::new(&database)),
                &(&options).into(),
            ),
            Specification::Runtime { source, options } => self.install_runtime_probe_locked(
                name,
                source.ok_or(Error::SourceUnavailable)?,
                &options,
            ),
        }
    }
}
#[cfg(test)]
mod tests;
