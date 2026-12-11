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
pub(super) struct Registered {
    sampling: pool::worker::Options,
    input: pool::worker::Input,
    pub(super) owner: Option<pool::worker::Owner>,
}
impl Registered {
    pub(super) fn client(&self) -> Result<pool::worker::Client, Error> {
        self.owner
            .as_ref()
            .map(pool::worker::Owner::client)
            .ok_or(Error::Closed)
    }
    pub(super) fn points(&self) -> Vec<Part> {
        self.owner.as_ref().map_or_else(
            || self.sampling.datapoints.clone(),
            |owner| owner.client().options().datapoints,
        )
    }
}
pub(super) fn error(error: pool::Error) -> Error {
    match error {
        pool::Error::Limit => Error::Limit,
        pool::Error::Sequence => Error::Sequence,
        pool::Error::Closed => Error::Closed,
        pool::Error::Busy => Error::Busy,
        pool::Error::Spawn => Error::Spawn,
        pool::Error::Source => Error::Panicked,
        pool::Error::UnsupportedUpdate => Error::InvalidValue,
    }
}
impl Store {
    fn pool_sampling(&self, sampling: &pool::worker::Options) -> Result<(), Error> {
        let probe = pool::Probe::new(&sampling.datapoints, self.limits.report).map_err(error)?;
        if 128usize
            .saturating_add(probe.retained_bytes())
            .saturating_add(self.limits.report.bytes)
            > self.limits.pending_bytes
        {
            return Err(Error::Limit);
        }
        Ok(())
    }
    /// One native aecore transaction-pool probe per application registry.
    /// The initial sample can precede worker startup and then observes zero.
    pub fn install_pool_probe(&self, options: &PoolProbeOptions) -> Result<(), Error> {
        let _control = self.control();
        let name = predefined::name("tx_pool");
        self.pool_sampling(&options.sampling)?;
        cache::ttl(options.cache_ms)?;
        // Reserve all bounded callback requests plus saved/live options and
        // cached probe data. Only one such owner can exist in this registry.
        let bytes = 512usize
            .saturating_add(self.scalar_name(&name)?.saturating_mul(2))
            .saturating_add(self.limits.pending_bytes)
            .saturating_add(self.limits.report.bytes.saturating_mul(3));
        let s = self.lock();
        s.open()?;
        if !s.owned {
            return Err(Error::Closed);
        }
        if s.entries.contains_key(&name) {
            return Err(Error::Exists);
        }
        if s.entries.len() >= self.limits.subscriptions
            || s.bytes.saturating_add(bytes) > self.limits.retained_bytes
        {
            return Err(Error::Limit);
        }
        drop(s);
        let input = pool::worker::Input::default();
        let owner = if options.enabled {
            Some(
                pool::worker::Owner::with_input(
                    input.clone(),
                    options.sampling.clone(),
                    self.limits,
                )
                .map_err(error)?,
            )
        } else {
            None
        };
        let mut s = self.lock();
        s.open()?;
        if s.bytes.saturating_add(bytes) > self.limits.retained_bytes {
            return Err(Error::Limit);
        }
        let version = s.revision.checked_add(1).ok_or(Error::Sequence)?;
        s.entries.insert(
            name.clone(),
            Stored {
                metric: Metric {
                    entry: Entry {
                        name,
                        kind: "probe".into(),
                        enabled: options.enabled,
                    },
                    values: vec![],
                },
                scalar: None,
                histogram: None,
                pool_probe: Some(Registered {
                    sampling: options.sampling.clone(),
                    input,
                    owner,
                }),
                read_epoch: 0,
                version,
                bytes,
                cache_ms: options.cache_ms,
            },
        );
        s.bytes += bytes;
        s.revision = version;
        for signal in &s.signals {
            signal.notify();
        }
        Ok(())
    }
    pub fn bind_pool_probe(&self, admission: bindings::Admission) -> Result<(), Error> {
        let s = self.lock();
        s.open()?;
        s.entries
            .get(&predefined::name("tx_pool"))
            .ok_or(Error::NotFound)?
            .pool_probe
            .as_ref()
            .ok_or(Error::TypeMismatch)?
            .input
            .bind(admission);
        Ok(())
    }
    pub fn sample_pool_probe(&self) -> Result<u64, Error> {
        let s = self.lock();
        s.open()?;
        let entry = s
            .entries
            .get(&predefined::name("tx_pool"))
            .ok_or(Error::NotFound)?;
        if !entry.metric.entry.enabled {
            return Err(Error::Disabled);
        }
        entry
            .pool_probe
            .as_ref()
            .ok_or(Error::TypeMismatch)?
            .client()?
            .sample()
            .map_err(error)
    }
    pub fn pool_probe_info(&self) -> Result<Option<pool::worker::Info>, Error> {
        let s = self.lock();
        s.open()?;
        let probe = s
            .entries
            .get(&predefined::name("tx_pool"))
            .ok_or(Error::NotFound)?
            .pool_probe
            .as_ref()
            .ok_or(Error::TypeMismatch)?;
        Ok(probe.owner.as_ref().map(|owner| owner.client().info()))
    }
    pub fn pool_probe_options(&self) -> Result<PoolProbeOptions, Error> {
        let s = self.lock();
        s.open()?;
        let entry = s
            .entries
            .get(&predefined::name("tx_pool"))
            .ok_or(Error::NotFound)?;
        Ok(PoolProbeOptions {
            sampling: entry
                .pool_probe
                .as_ref()
                .ok_or(Error::TypeMismatch)?
                .sampling
                .clone(),
            enabled: entry.metric.entry.enabled,
            cache_ms: entry.cache_ms,
        })
    }
    pub fn set_pool_probe(&self, settings: PoolProbeSettings) -> Result<(), Error> {
        let _control = self.control();
        self.pool_settings_locked(settings)
    }
    pub(super) fn pool_settings_locked(&self, settings: PoolProbeSettings) -> Result<(), Error> {
        if let Some(sampling) = &settings.sampling {
            self.pool_sampling(sampling)?;
        }
        if let Some(ttl) = settings.cache_ms {
            cache::ttl(ttl)?;
        }
        let name = predefined::name("tx_pool");
        let s = self.lock();
        s.open()?;
        let entry = s.entries.get(&name).ok_or(Error::NotFound)?;
        let probe = entry.pool_probe.as_ref().ok_or(Error::TypeMismatch)?;
        let was_enabled = entry.metric.entry.enabled;
        let enabled = settings.enabled.unwrap_or(was_enabled);
        if !was_enabled && !enabled {
            return Err(if settings.enabled.is_some() {
                Error::InvalidStatus
            } else {
                Error::Disabled
            });
        }
        let version = s.revision.checked_add(1).ok_or(Error::Sequence)?;
        let old_sampling = probe.sampling.clone();
        let input = probe.input.clone();
        drop(s);
        // exometer:module_setopts starts from the *old* entry on enable. Public
        // exometer_probe:setopts is an ignored cast, so do not configure the live
        // callback here. Newly saved options apply on its next enable/restart.
        let mut fresh = if enabled && !was_enabled {
            Some(pool::worker::Owner::with_input(input, old_sampling, self.limits).map_err(error)?)
        } else {
            None
        };
        let mut s = self.lock();
        let entry = s.entries.get_mut(&name).expect("serialized registration");
        let epoch = entry.read_epoch.checked_add(1).ok_or(Error::Sequence)?;
        let probe = entry.pool_probe.as_mut().expect("pool probe checked");
        let retired = if !enabled { probe.owner.take() } else { None };
        if fresh.is_some() {
            probe.owner = fresh.take();
        }
        if let Some(sampling) = settings.sampling {
            probe.sampling = sampling;
        }
        if let Some(ttl) = settings.cache_ms {
            entry.cache_ms = ttl;
        }
        entry.read_epoch = epoch;
        entry.metric.entry.enabled = enabled;
        if was_enabled != enabled {
            entry.version = version;
            s.revision = version;
            for signal in &s.signals {
                signal.notify();
            }
        }
        if !enabled {
            s.clear_cache_name(&name);
        }
        drop(s);
        drop(retired);
        Ok(())
    }
    pub(super) fn pool_read(
        &self,
        s: &mut State,
        name: &Name,
        points: &Points,
        time: reporter::Time,
    ) -> Result<Reading, Error> {
        let entry = s.entries.get(name).ok_or(Error::NotFound)?;
        if !entry.metric.entry.enabled {
            return Ok(Reading::Disabled);
        }
        let probe = entry.pool_probe.as_ref().ok_or(Error::TypeMismatch)?;
        let client = probe.client()?;
        if entry.cache_ms == 0 {
            return Ok(Reading::Values(
                client
                    .get(points)
                    .map_err(error)?
                    .into_iter()
                    .map(|(p, v)| (p, Value::Integer(v)))
                    .collect(),
            ));
        }
        let ttl = entry.cache_ms;
        let requested = if *points == Points::default_points() {
            probe.points()
        } else {
            match points {
                Points::One(p) => vec![p.clone()],
                Points::Many(p) => p.clone(),
            }
        };
        let missing = requested
            .iter()
            .filter(|p| !s.cache.contains_key(&(name.clone(), (*p).clone())))
            .cloned()
            .collect();
        let fresh: Vec<_> = client
            .get(&Points::Many(missing))
            .map_err(error)?
            .into_iter()
            .map(|(p, v)| (p, Value::Integer(v)))
            .collect();
        // Native outer caching restores requested order and duplicates, while
        // omitting points the callback does not return. Without outer caching,
        // callback data order and duplicate data remain unchanged.
        let available: Vec<_> = requested
            .into_iter()
            .filter(|p| {
                s.cache.contains_key(&(name.clone(), p.clone()))
                    || fresh.iter().any(|(point, _)| point == p)
            })
            .collect();
        self.cache_fill(s, name, &available, fresh, ttl, time)
    }
}

#[cfg(test)]
mod tests;
