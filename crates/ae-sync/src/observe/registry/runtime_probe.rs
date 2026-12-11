use super::*;
use crate::observe::runtime_probe::{self as runtime, worker};
use std::sync::Weak;

pub fn name() -> Name {
    predefined::name("eper")
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeProbeOptions {
    pub enabled: bool,
    pub cache_ms: u64,
    pub datapoints: Option<Vec<Part>>,
}
impl Default for RuntimeProbeOptions {
    fn default() -> Self {
        Self {
            enabled: true,
            cache_ms: 0,
            datapoints: None,
        }
    }
}
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RuntimeProbeSettings {
    pub enabled: Option<bool>,
    pub cache_ms: Option<u64>,
    pub datapoints: Option<Vec<Part>>,
}
pub(super) struct Registered {
    input: Arc<dyn worker::Source>,
    output: Arc<dyn worker::Output>,
    datapoints: Option<Vec<Part>>,
    pub(super) owner: Option<worker::Owner>,
}
impl Registered {
    fn client(&self) -> Result<worker::Client, Error> {
        self.owner
            .as_ref()
            .map(worker::Owner::client)
            .ok_or(Error::Closed)
    }
}
fn error(e: worker::Error) -> Error {
    match e {
        worker::Error::Closed => Error::Closed,
        worker::Error::Busy => Error::Busy,
        worker::Error::Limit | worker::Error::Callback(runtime::Error::Limit) => Error::Limit,
        worker::Error::Spawn => Error::Spawn,
        worker::Error::Sequence => Error::Sequence,
        _ => Error::Panicked,
    }
}
fn key(point: runtime::Point) -> Part {
    match point {
        runtime::Point::Atom(a) => Part::Atom(a),
        runtime::Point::Integer(n) => Part::Integer(n),
        runtime::Point::List(v) => Part::List(v),
        runtime::Point::Binary(b) => Part::Binary(b),
    }
}
fn point(part: &Part) -> Option<runtime::Point> {
    Some(match part {
        Part::Atom(a) => runtime::Point::Atom(a.clone()),
        Part::Integer(n) => runtime::Point::Integer(n.clone()),
        Part::List(v) => runtime::Point::List(v.clone()),
        Part::Binary(b) => runtime::Point::Binary(b.clone()),
        // Metadata tuples can be cache keys, but never match callback keys.
        Part::Tuple(_) => return None,
    })
}
fn metadata(client: &worker::Client) -> Result<Vec<Part>, Error> {
    Ok(client
        .datapoints()
        .map_err(error)?
        .blocking_wait()
        .map_err(error)?
        .into_iter()
        .map(|(p, n)| Part::Tuple(vec![key(p), Part::Integer(n)]))
        .collect())
}
struct Output(Weak<Store>);
impl worker::Output for Output {
    fn ensure(&self, name: &Name) -> Result<(), worker::OutputError> {
        // Startup is already serialized by Store::control. Re-entering that
        // mutex from the callback thread would deadlock installation/enable.
        self.0
            .upgrade()
            .ok_or(worker::OutputError::Unavailable)?
            .register_locked(name, Kind::Gauge, true, true)
            .map_err(worker::OutputError::Registry)
    }
    fn emit(
        &self,
        point: &runtime::Point,
        value: &num_bigint::BigInt,
    ) -> Result<(), worker::OutputError> {
        let runtime::Point::List(name) = point else {
            return Ok(());
        };
        self.0
            .upgrade()
            .ok_or(worker::OutputError::Unavailable)?
            .update(name, &Value::Integer(value.clone()))
            .map_err(worker::OutputError::Registry)
    }
}
impl Store {
    fn runtime_options_valid(&self, points: Option<&[Part]>, ttl: u64) -> Result<(), Error> {
        cache::ttl(ttl)?;
        if let Some(points) = points {
            self.limits.report.name(points).map_err(|_| Error::Limit)?;
        }
        Ok(())
    }
    /// The supplied source must finish each callback independently of registry
    /// lifecycle controls; installation and re-enable serialize those controls.
    pub fn install_runtime_probe(
        self: &Arc<Self>,
        input: Arc<dyn worker::Source>,
        options: &RuntimeProbeOptions,
    ) -> Result<(), Error> {
        self.install_runtime_probe_at(&name(), input, options)
    }
    pub fn install_runtime_probe_at(
        self: &Arc<Self>,
        name: &Name,
        input: Arc<dyn worker::Source>,
        options: &RuntimeProbeOptions,
    ) -> Result<(), Error> {
        let _control = self.control();
        self.install_runtime_probe_locked(name, input, options)
    }
    pub(super) fn install_runtime_probe_locked(
        self: &Arc<Self>,
        name: &Name,
        input: Arc<dyn worker::Source>,
        options: &RuntimeProbeOptions,
    ) -> Result<(), Error> {
        self.runtime_options_valid(options.datapoints.as_deref(), options.cache_ms)?;
        let bytes = 1024usize
            .saturating_add(self.scalar_name(name)?.saturating_mul(2))
            .saturating_add(self.limits.pending_bytes)
            .saturating_add(self.limits.report.bytes.saturating_mul(4))
            .saturating_add(self.limits.intervals.saturating_mul(64));
        let s = self.lock();
        s.open()?;
        if !s.owned {
            return Err(Error::Closed);
        }
        if s.entries.contains_key(name) {
            return Err(Error::Exists);
        }
        if s.entries.len() >= self.limits.subscriptions
            || s.bytes.saturating_add(bytes) > self.limits.retained_bytes
        {
            return Err(Error::Limit);
        }
        drop(s);
        let output: Arc<dyn worker::Output> = Arc::new(Output(Arc::downgrade(self)));
        let owner = if options.enabled {
            Some(
                worker::Owner::with_clock(
                    input.clone(),
                    output.clone(),
                    self.limits,
                    self.clock.clone(),
                )
                .map_err(error)?,
            )
        } else {
            None
        };
        let mut s = self.lock();
        s.open()?;
        if s.entries.contains_key(name) {
            drop(s);
            drop(owner);
            return Err(Error::Exists);
        }
        if s.entries.len() >= self.limits.subscriptions
            || s.bytes.saturating_add(bytes) > self.limits.retained_bytes
        {
            drop(s);
            drop(owner);
            return Err(Error::Limit);
        }
        let version = s.revision.checked_add(1).ok_or(Error::Sequence)?;
        s.entries.insert(
            name.clone(),
            Stored {
                metric: Metric {
                    entry: Entry {
                        name: name.clone(),
                        kind: "probe".into(),
                        enabled: options.enabled,
                    },
                    values: vec![],
                },
                scalar: None,
                histogram: None,
                sampled_probe: None,
                runtime_probe: Some(Registered {
                    input,
                    output,
                    datapoints: options.datapoints.clone(),
                    owner,
                }),
                read_epoch: 0,
                version,
                bytes,
                cache_ms: options.cache_ms,
            },
        );
        s.bytes += bytes;
        s.runtime_probe_owned = true;
        s.revision = version;
        for signal in &s.signals {
            signal.notify();
        }
        Ok(())
    }
    pub fn runtime_probe_info(&self) -> Result<Option<worker::Info>, Error> {
        self.runtime_probe_info_at(&name())
    }
    pub fn runtime_probe_info_at(&self, name: &Name) -> Result<Option<worker::Info>, Error> {
        let s = self.lock();
        s.open()?;
        let entry = s.entries.get(name).ok_or(Error::NotFound)?;
        let probe = entry.runtime_probe.as_ref().ok_or(Error::TypeMismatch)?;
        Ok(probe.owner.as_ref().map(|o| o.client().info()))
    }
    pub fn runtime_probe_options(&self) -> Result<RuntimeProbeOptions, Error> {
        self.runtime_probe_options_at(&name())
    }
    pub fn runtime_probe_options_at(&self, name: &Name) -> Result<RuntimeProbeOptions, Error> {
        let s = self.lock();
        s.open()?;
        let entry = s.entries.get(name).ok_or(Error::NotFound)?;
        let probe = entry.runtime_probe.as_ref().ok_or(Error::TypeMismatch)?;
        Ok(RuntimeProbeOptions {
            enabled: entry.metric.entry.enabled,
            cache_ms: entry.cache_ms,
            datapoints: probe.datapoints.clone(),
        })
    }
    pub fn set_runtime_probe(&self, settings: RuntimeProbeSettings) -> Result<(), Error> {
        self.set_runtime_probe_at(&name(), settings)
    }
    pub fn set_runtime_probe_at(
        &self,
        name: &Name,
        settings: RuntimeProbeSettings,
    ) -> Result<(), Error> {
        let _control = self.control();
        self.runtime_settings_locked(name, settings)
    }
    pub(super) fn runtime_settings_locked(
        &self,
        name: &Name,
        settings: RuntimeProbeSettings,
    ) -> Result<(), Error> {
        self.runtime_options_valid(
            settings.datapoints.as_deref(),
            settings.cache_ms.unwrap_or(0),
        )?;
        let s = self.lock();
        s.open()?;
        let entry = s.entries.get(name).ok_or(Error::NotFound)?;
        let probe = entry.runtime_probe.as_ref().ok_or(Error::TypeMismatch)?;
        let was = entry.metric.entry.enabled;
        let enabled = settings.enabled.unwrap_or(was);
        if !was && !enabled {
            return Err(if settings.enabled.is_some() {
                Error::InvalidStatus
            } else {
                Error::Disabled
            });
        }
        let input = probe.input.clone();
        let output = probe.output.clone();
        drop(s);
        let mut fresh = if enabled && !was {
            Some(
                worker::Owner::with_clock(input, output, self.limits, self.clock.clone())
                    .map_err(error)?,
            )
        } else {
            None
        };
        let mut s = self.lock();
        // Gauge initialization can advance the catalog during re-enable.
        let version = match s.revision.checked_add(1) {
            Some(version) => version,
            None => {
                drop(s);
                drop(fresh);
                return Err(Error::Sequence);
            }
        };
        let entry = s.entries.get_mut(name).expect("serialized runtime probe");
        let epoch = match entry.read_epoch.checked_add(1) {
            Some(epoch) => epoch,
            None => {
                drop(s);
                drop(fresh);
                return Err(Error::Sequence);
            }
        };
        let probe = entry.runtime_probe.as_mut().expect("runtime probe checked");
        let retired = if !enabled { probe.owner.take() } else { None };
        if fresh.is_some() {
            probe.owner = fresh.take();
        }
        if let Some(points) = settings.datapoints {
            probe.datapoints = Some(points);
        }
        if let Some(ttl) = settings.cache_ms {
            entry.cache_ms = ttl;
        }
        entry.metric.entry.enabled = enabled;
        entry.read_epoch = epoch;
        if enabled != was {
            entry.version = version;
            s.revision = version;
            for signal in &s.signals {
                signal.notify();
            }
        }
        if !enabled {
            s.clear_cache_name(name);
        }
        drop(s);
        drop(retired);
        Ok(())
    }
    pub(super) fn runtime_info(&self, name: &Name) -> Result<Info, Error> {
        let s = self.lock();
        s.open()?;
        let entry = s.entries.get(name).ok_or(Error::NotFound)?;
        let probe = entry.runtime_probe.as_ref().ok_or(Error::TypeMismatch)?;
        let mut info = Info {
            entry: entry.metric.entry.clone(),
            timestamp_ms: None,
            cache_ms: None,
            datapoints: None,
        };
        if !entry.metric.entry.enabled {
            return Ok(info);
        }
        let client = probe.client()?;
        let version = entry.version;
        let epoch = entry.read_epoch;
        let ttl = entry.cache_ms;
        drop(s);
        let points = metadata(&client)?;
        let s = self.lock();
        s.open()?;
        let entry = s.entries.get(name).ok_or(Error::Stale)?;
        if entry.version != version || entry.read_epoch != epoch {
            return Err(Error::Stale);
        }
        info.cache_ms = Some(ttl);
        info.datapoints = Some(points);
        Ok(info)
    }
    pub(super) fn runtime_reset(&self, name: &Name) -> Result<(), Error> {
        let s = self.lock();
        s.open()?;
        if !s.enabled {
            return Ok(());
        }
        let entry = s.entries.get(name).ok_or(Error::NotFound)?;
        if !entry.metric.entry.enabled {
            return Ok(());
        }
        let client = entry
            .runtime_probe
            .as_ref()
            .ok_or(Error::TypeMismatch)?
            .client()?;
        let version = entry.version;
        let epoch = entry.read_epoch;
        drop(s);
        let points = metadata(&client)?;
        let mut s = self.lock();
        s.open()?;
        let entry = s.entries.get_mut(name).ok_or(Error::Stale)?;
        if entry.version != version || entry.read_epoch != epoch {
            return Err(Error::Stale);
        }
        let next = epoch.checked_add(1).ok_or(Error::Sequence)?;
        drop(client.reset().map_err(error)?);
        entry.read_epoch = next;
        // The native callback returns pairs, so reset deletes those exact
        // cache keys. Explicit atom/list caches deliberately survive reset.
        for point in points {
            s.clear_cache_point(name, &point);
        }
        Ok(())
    }
    pub(super) fn runtime_read(
        &self,
        name: &Name,
        points: &Points,
        time: reporter::Time,
    ) -> Result<Reading, Error> {
        let mut s = self.lock();
        s.open()?;
        let entry = s.entries.get(name).ok_or(Error::NotFound)?;
        if !entry.metric.entry.enabled {
            return Ok(Reading::Disabled);
        }
        let client = entry
            .runtime_probe
            .as_ref()
            .ok_or(Error::TypeMismatch)?
            .client()?;
        let version = entry.version;
        let epoch = entry.read_epoch;
        let ttl = entry.cache_ms;
        let default = *points == Points::default_points();
        drop(s);
        let requested = if default && ttl != 0 {
            metadata(&client)?
        } else {
            match points {
                Points::One(_) if default => vec![],
                Points::One(p) => vec![p.clone()],
                Points::Many(p) => p.clone(),
            }
        };
        s = self.lock();
        s.open()?;
        let entry = s.entries.get(name).ok_or(Error::Stale)?;
        if entry.version != version || entry.read_epoch != epoch {
            return Err(Error::Stale);
        }
        let missing: Vec<_> = requested
            .iter()
            .filter(|p| ttl == 0 || !s.cache.contains_key(&(name.clone(), (*p).clone())))
            .cloned()
            .collect();
        if ttl != 0 && missing.is_empty() {
            return self.cache_fill(&mut s, name, &requested, vec![], ttl, time);
        }
        let query: Vec<_> = missing.iter().filter_map(point).collect();
        let ticket = client
            .get(if default && ttl == 0 {
                None
            } else {
                Some(&query)
            })
            .map_err(error)?;
        drop(s);
        let fresh: Vec<_> = ticket
            .blocking_wait()
            .map_err(error)?
            .into_iter()
            .map(|(p, n)| (key(p), Value::Integer(n)))
            .collect();
        let written = self.clock.now();
        s = self.lock();
        s.open()?;
        let entry = s.entries.get(name).ok_or(Error::Stale)?;
        if entry.version != version || entry.read_epoch != epoch {
            return Err(Error::Stale);
        }
        if ttl == 0 {
            return Ok(Reading::Values(fresh));
        }
        let available: Vec<_> = requested
            .into_iter()
            .filter(|p| {
                s.cache.contains_key(&(name.clone(), p.clone()))
                    || fresh.iter().any(|(k, _)| k == p)
            })
            .collect();
        self.cache_fill(&mut s, name, &available, fresh, ttl, written)
    }
}

#[cfg(test)]
mod tests;
