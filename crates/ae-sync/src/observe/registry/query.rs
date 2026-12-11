use super::{Error as ReadError, Reading, Store, report, reporter::Points};
use crate::routing::{
    self, Entry, Name, Selection,
    query::{Command, Context, entry_bytes, part_bytes},
};
use std::collections::BTreeSet;

pub use crate::routing::query::Status;

#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub parser: routing::Limits,
    pub commands: usize,
    pub input_bytes: usize,
    pub rows: usize,
    pub result_bytes: usize,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            parser: Default::default(),
            commands: 64,
            input_bytes: 256 << 10,
            rows: 4096,
            result_bytes: 8 << 20,
        }
    }
}
impl Limits {
    fn validate(self) -> Result<(), Error> {
        if self.commands == 0
            || self.commands > 4096
            || self.input_bytes == 0
            || self.input_bytes > 16 << 20
            || self.rows == 0
            || self.rows > 65_536
            || self.result_bytes == 0
            || self.result_bytes > 64 << 20
        {
            return Err(Error::Configuration);
        }
        Ok(())
    }
    fn admit(self, commands: &[&[u8]]) -> Result<(), Error> {
        if commands.len() > self.commands {
            return Err(Error::Limit);
        }
        let mut bytes = 0usize;
        for command in commands {
            bytes = bytes.checked_add(command.len()).ok_or(Error::Limit)?;
            if bytes > self.input_bytes {
                return Err(Error::Limit);
            }
        }
        Ok(())
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    Select,
    Exists,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    Configuration,
    Limit,
    Parse {
        command: usize,
        source: routing::Error,
    },
    Registry {
        phase: Phase,
        index: usize,
        source: ReadError,
    },
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for Error {}

#[derive(Debug, Clone, PartialEq)]
pub struct Row {
    pub entry: Entry,
    pub value: Result<Reading, ReadError>,
}

// The atom domain is explicit, as in routing::Engine. This facade neither
// starts owners nor discovers new atoms by calling metric probes.
pub struct Queries {
    context: Context,
    limits: Limits,
}
impl Queries {
    pub fn new(known_atoms: BTreeSet<String>, limits: Limits) -> Result<Self, Error> {
        limits.validate()?;
        let context = Context::new(known_atoms, limits.parser).map_err(|e| match e {
            routing::Error::Configuration => Error::Configuration,
            _ => Error::Limit,
        })?;
        Ok(Self { context, limits })
    }
    pub fn find_entries(
        &mut self,
        store: &Store,
        commands: &[&[u8]],
    ) -> Result<Vec<Selection>, Error> {
        self.find_entries_with_status(store, commands, Status::Enabled)
    }
    pub fn find_entries_with_status(
        &mut self,
        store: &Store,
        commands: &[&[u8]],
        status: Status,
    ) -> Result<Vec<Selection>, Error> {
        self.limits.admit(commands)?;
        self.find(store, commands, status, &mut Budget::new(self.limits))
    }
    pub fn filter_entries(
        &mut self,
        store: &Store,
        candidates: &[Entry],
        commands: &[&[u8]],
    ) -> Result<Vec<Selection>, Error> {
        self.filter(store, candidates, commands)
    }
    pub fn get_values(
        &mut self,
        store: &Store,
        commands: &[&[u8]],
    ) -> Result<Vec<Vec<Row>>, Error> {
        self.values(store, commands)
    }
    fn compile(&mut self, index: usize, command: &[u8], status: Status) -> Result<Command, Error> {
        self.context
            .compile(command, status)
            .map_err(|source| Error::Parse {
                command: index,
                source,
            })
    }
    fn find(
        &mut self,
        backend: &impl Backend,
        commands: &[&[u8]],
        status: Status,
        budget: &mut Budget,
    ) -> Result<Vec<Selection>, Error> {
        let mut groups = Vec::new();
        for (index, bytes) in commands.iter().enumerate() {
            let command = self.compile(index, bytes, status)?;
            budget.group(&command)?;
            let entries = backend.select(&command, index, budget)?;
            groups.push(Selection {
                entries,
                datapoints: command.into_datapoints(),
            });
        }
        Ok(groups)
    }
    fn filter(
        &mut self,
        backend: &impl Backend,
        candidates: &[Entry],
        commands: &[&[u8]],
    ) -> Result<Vec<Selection>, Error> {
        self.limits.admit(commands)?;
        if candidates.len() > self.limits.parser.metrics {
            return Err(Error::Limit);
        }
        // Measure borrowed input before existence lookups or cloning. This
        // input budget is separate from aggregate selected-result accounting.
        let mut input = 32usize;
        for entry in candidates {
            input = input
                .checked_add(entry_bytes(entry, self.limits.parser).map_err(|_| Error::Limit)?)
                .ok_or(Error::Limit)?;
            if input > self.limits.parser.bytes {
                return Err(Error::Limit);
            }
        }
        let mut filtered = Vec::new();
        for (index, entry) in candidates.iter().enumerate() {
            if entry.enabled
                && backend
                    .exists(&entry.name)
                    .map_err(|source| Error::Registry {
                        phase: Phase::Exists,
                        index,
                        source,
                    })?
            {
                filtered.push(entry.clone());
            }
        }
        let mut budget = Budget::new(self.limits);
        let mut groups = Vec::new();
        for (index, bytes) in commands.iter().enumerate() {
            let command = self.compile(index, bytes, Status::Enabled)?;
            budget.group(&command)?;
            let entries = select_entries(&command, filtered.iter(), &mut budget)?;
            groups.push(Selection {
                entries,
                datapoints: command.into_datapoints(),
            });
        }
        Ok(groups)
    }
    fn values(
        &mut self,
        backend: &impl Backend,
        commands: &[&[u8]],
    ) -> Result<Vec<Vec<Row>>, Error> {
        self.limits.admit(commands)?;
        let mut budget = Budget::new(self.limits);
        let groups = self.find(backend, commands, Status::Enabled, &mut budget)?;
        let mut values = Vec::new();
        // Native get_values_cmd completes every selection before reading any
        // row. Keep selected status, even when current registry status differs.
        for group in groups {
            let points = group
                .datapoints
                .map(Points::Many)
                .unwrap_or_else(Points::default_points);
            let mut rows = Vec::new();
            for entry in group.entries {
                let value = if entry.enabled {
                    backend.read(&entry.name, &points)
                } else {
                    Ok(Reading::Values(Vec::new()))
                };
                budget.reading(&value)?;
                rows.push(Row { entry, value });
            }
            values.push(rows);
        }
        Ok(values)
    }
}
struct Budget {
    limits: Limits,
    bytes: usize,
    rows: usize,
}
impl Budget {
    fn new(limits: Limits) -> Self {
        Self {
            limits,
            bytes: 0,
            rows: 0,
        }
    }
    fn add(&mut self, bytes: usize) -> Result<(), Error> {
        self.bytes = self.bytes.checked_add(bytes).ok_or(Error::Limit)?;
        if self.bytes > self.limits.result_bytes {
            return Err(Error::Limit);
        }
        Ok(())
    }
    fn group(&mut self, command: &Command) -> Result<(), Error> {
        self.add(64)?;
        if let Some(points) = command.datapoints() {
            for point in points {
                self.add(part_bytes(point, self.limits.parser).map_err(|_| Error::Limit)?)?;
            }
        }
        Ok(())
    }
    fn entry(&mut self, entry: &Entry) -> Result<(), Error> {
        self.rows = self.rows.checked_add(1).ok_or(Error::Limit)?;
        if self.rows > self.limits.rows {
            return Err(Error::Limit);
        }
        self.add(entry_bytes(entry, self.limits.parser).map_err(|_| Error::Limit)?)
    }
    fn reading(&mut self, reading: &Result<Reading, ReadError>) -> Result<(), Error> {
        self.add(32)?;
        if let Ok(Reading::Values(values)) = reading {
            let limits = report::Limits {
                bytes: self.limits.result_bytes.min(1 << 20),
                parts: self.limits.parser.parts,
                integer_bits: (self.limits.parser.text as u64 * 8).min(65_536),
                ..Default::default()
            };
            for (point, value) in values {
                self.add(part_bytes(point, self.limits.parser).map_err(|_| Error::Limit)?)?;
                self.add(value.bytes(limits).map_err(|_| Error::Limit)?)?;
            }
        }
        Ok(())
    }
}
fn select_entries<'a>(
    command: &Command,
    entries: impl Iterator<Item = &'a Entry>,
    budget: &mut Budget,
) -> Result<Vec<Entry>, Error> {
    let mut selected = Vec::new();
    for entry in entries {
        if command.matches(entry) {
            budget.entry(entry)?;
            selected.push(entry.clone());
        }
    }
    Ok(selected)
}
trait Backend {
    fn select(
        &self,
        command: &Command,
        index: usize,
        budget: &mut Budget,
    ) -> Result<Vec<Entry>, Error>;
    fn exists(&self, name: &Name) -> Result<bool, ReadError>;
    fn read(&self, name: &Name, points: &Points) -> Result<Reading, ReadError>;
}
impl Backend for Store {
    fn select(
        &self,
        command: &Command,
        index: usize,
        budget: &mut Budget,
    ) -> Result<Vec<Entry>, Error> {
        let state = self.lock();
        state.open().map_err(|source| Error::Registry {
            phase: Phase::Select,
            index,
            source,
        })?;
        if state.entries.len() > budget.limits.parser.metrics {
            return Err(Error::Limit);
        }
        select_entries(
            command,
            state.entries.values().map(|stored| &stored.metric.entry),
            budget,
        )
    }
    fn exists(&self, name: &Name) -> Result<bool, ReadError> {
        let state = self.lock();
        state.open()?;
        Ok(state.entries.contains_key(name))
    }
    fn read(&self, name: &Name, points: &Points) -> Result<Reading, ReadError> {
        self.get_value(name, points)
    }
}

#[cfg(test)]
mod tests;
