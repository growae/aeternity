//! An opt-in, bounded trace of peer events, lifecycle observations and markers.
//! This records Rust diagnostic boundaries, not BEAM function calls or receipts.
use super::{Direction, Output};
use crate::codec::{self, Message, OwnedMessage};
mod observation;
use std::{
    fmt,
    mem::{self, size_of},
    sync::{Arc, Mutex, Weak},
    time::{Duration, Instant},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    pub records: usize,
    /// Includes reserved record slots and conservative logical field charges.
    pub retained_bytes: usize,
    /// Maximum logical fields in one message, or UTF-8 bytes in one marker.
    pub event_bytes: usize,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            records: 4096,
            retained_bytes: 8 << 20,
            event_bytes: 256 << 10,
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    Configuration,
    Allocation,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stop {
    Requested,
    OwnerDropped,
    RecordLimit,
    ByteLimit,
    EventLimit,
    Message(codec::Error),
}
#[derive(Debug)]
pub enum Event {
    Observation {
        component: &'static str,
        event: &'static str,
        fields: Box<serde_json::Value>,
    },
    Message {
        direction: Direction,
        message: Box<OwnedMessage>,
    },
    Marker(String),
}
#[derive(Debug)]
pub struct Record {
    pub sequence: u64,
    /// Monotonic offset within this capture; not a wall-clock timestamp.
    pub elapsed: Duration,
    /// Caller-assigned identity shared by events from the same source.
    pub source: u64,
    pub event: Event,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Status {
    pub records: usize,
    pub retained_bytes: usize,
    pub stop: Option<Stop>,
}
#[derive(Debug)]
pub struct Recording {
    pub records: Vec<Record>,
    pub retained_bytes: usize,
    pub stop: Stop,
}
struct State {
    records: Vec<Record>,
    retained_bytes: usize,
    stop: Option<Stop>,
}
struct Shared {
    limits: Limits,
    started: Instant,
    state: Mutex<State>,
}
const OWNER_BYTES: usize = size_of::<Shared>() + 2 * size_of::<usize>();

/// Owns one capture. Output handles are weak and cannot prolong its lifetime.
/// `finish` closes admission and transfers the complete retained prefix once.
pub struct Capture(Arc<Shared>);
impl Capture {
    pub fn new(limits: Limits) -> Result<Self, Error> {
        let slots = limits.records.checked_mul(size_of::<Record>());
        let bytes = slots.and_then(|n| n.checked_add(OWNER_BYTES));
        if limits.records == 0
            || limits.records > 65_536
            || limits.retained_bytes > 64 << 20
            || limits.event_bytes == 0
            || limits.event_bytes > 1 << 20
            || bytes.is_none_or(|n| n >= limits.retained_bytes)
        {
            return Err(Error::Configuration);
        }
        let mut records = Vec::new();
        records
            .try_reserve_exact(limits.records)
            .map_err(|_| Error::Allocation)?;
        let retained_bytes = records
            .capacity()
            .checked_mul(size_of::<Record>())
            .and_then(|n| n.checked_add(OWNER_BYTES))
            .filter(|n| *n < limits.retained_bytes)
            .ok_or(Error::Allocation)?;
        Ok(Self(Arc::new(Shared {
            limits,
            started: Instant::now(),
            state: Mutex::new(State {
                records,
                retained_bytes,
                stop: None,
            }),
        })))
    }
    pub fn output(&self, source: u64) -> Arc<dyn Output> {
        self.make_output(source, None)
    }
    /// Preserve an existing diagnostic consumer when capture is disabled or full.
    pub fn output_with(&self, source: u64, downstream: Arc<dyn Output>) -> Arc<dyn Output> {
        self.make_output(source, Some(downstream))
    }
    fn make_output(&self, source: u64, downstream: Option<Arc<dyn Output>>) -> Arc<dyn Output> {
        Arc::new(Tap {
            capture: Arc::downgrade(&self.0),
            source,
            downstream,
        })
    }
    pub fn status(&self) -> Status {
        let state = self.0.state.lock().unwrap_or_else(|e| e.into_inner());
        Status {
            records: state.records.len(),
            retained_bytes: state.retained_bytes,
            stop: state.stop,
        }
    }
    pub fn marker(&self, source: u64, text: &str) -> bool {
        self.0.capture(source, |budget| {
            if text.len() > budget {
                return Err(codec::Error::ResourceLimit);
            }
            Ok((Event::Marker(text.to_owned()), text.len()))
        })
    }
    pub fn record(&self, source: u64, direction: Direction, message: &Message<'_>) -> bool {
        self.0.message(source, direction, message)
    }
    pub fn observe(
        &self,
        source: u64,
        component: &'static str,
        event: &'static str,
        fields: &serde_json::Value,
    ) -> bool {
        self.0.observation(source, component, event, fields)
    }
    /// Retain raw frontend text after checking its size, without an early copy.
    pub fn observe_text(
        &self,
        source: u64,
        component: &'static str,
        event: &'static str,
        text: &str,
    ) -> bool {
        self.0.capture(source, |budget| {
            let bytes = observation::text_bytes(component, event, text, budget)?;
            Ok((
                Event::Observation {
                    component,
                    event,
                    fields: Box::new(serde_json::Value::String(text.into())),
                },
                bytes,
            ))
        })
    }
    pub fn stop(&self) {
        self.0
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .stop
            .get_or_insert(Stop::Requested);
    }
    pub fn finish(self) -> Recording {
        let mut state = self.0.state.lock().unwrap_or_else(|e| e.into_inner());
        let stop = *state.stop.get_or_insert(Stop::Requested);
        Recording {
            records: mem::take(&mut state.records),
            retained_bytes: state.retained_bytes,
            stop,
        }
    }
}
impl Drop for Capture {
    fn drop(&mut self) {
        self.0
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .stop
            .get_or_insert(Stop::OwnerDropped);
    }
}
impl Shared {
    fn observation(
        &self,
        source: u64,
        component: &'static str,
        event: &'static str,
        fields: &serde_json::Value,
    ) -> bool {
        self.capture(source, |budget| {
            let bytes = observation::bytes(component, event, fields, budget)?;
            Ok((
                Event::Observation {
                    component,
                    event,
                    fields: Box::new(fields.clone()),
                },
                bytes,
            ))
        })
    }
    fn message(&self, source: u64, direction: Direction, message: &Message<'_>) -> bool {
        self.capture(source, |budget| {
            let message = OwnedMessage::capture(
                message,
                codec::Limits {
                    message_bytes: usize::MAX,
                    updates: usize::MAX,
                },
                budget,
            )?;
            let bytes = message.retained_bytes();
            Ok((
                Event::Message {
                    direction,
                    message: Box::new(message),
                },
                bytes,
            ))
        })
    }
    fn enabled(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .stop
            .is_none()
    }
    fn capture(
        &self,
        source: u64,
        event: impl FnOnce(usize) -> Result<(Event, usize), codec::Error>,
    ) -> bool {
        // No file or network I/O under this lock. The callback only copies fields
        // after their bounded size has been checked by the existing codec.
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.stop.is_some() {
            return false;
        }
        let remaining = self.limits.retained_bytes - state.retained_bytes;
        let budget = remaining.min(self.limits.event_bytes);
        let (event, bytes) = match event(budget) {
            Ok(value) => value,
            Err(error) => {
                state.stop = Some(if error == codec::Error::ResourceLimit {
                    if remaining < self.limits.event_bytes {
                        Stop::ByteLimit
                    } else {
                        Stop::EventLimit
                    }
                } else {
                    Stop::Message(error)
                });
                return false;
            }
        };
        let record = Record {
            sequence: state.records.len() as u64,
            elapsed: self.started.elapsed(),
            source,
            event,
        };
        state.records.push(record);
        state.retained_bytes += bytes;
        if state.records.len() == self.limits.records {
            state.stop = Some(Stop::RecordLimit);
        } else if state.retained_bytes == self.limits.retained_bytes {
            state.stop = Some(Stop::ByteLimit);
        }
        true
    }
}
struct Tap {
    capture: Weak<Shared>,
    source: u64,
    downstream: Option<Arc<dyn Output>>,
}
impl fmt::Debug for Tap {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ChannelTraceOutput")
            .field("source", &self.source)
            .finish_non_exhaustive()
    }
}
impl Tap {
    fn with_downstream(&self, downstream: Arc<dyn Output>) -> Arc<dyn Output> {
        Arc::new(Self {
            capture: self.capture.clone(),
            source: self.source,
            downstream: Some(downstream),
        })
    }
}
impl Output for Tap {
    fn for_component(&self, component: &'static str) -> Option<Arc<dyn Output>> {
        let bound = self.downstream.as_ref()?.for_component(component)?;
        Some(self.with_downstream(bound))
    }
    fn for_connection(&self) -> Option<Arc<dyn Output>> {
        let bound = self.downstream.as_ref()?.for_connection()?;
        Some(self.with_downstream(bound))
    }
    fn observe(&self, component: &'static str, event: &'static str, fields: &serde_json::Value) {
        if let Some(shared) = self.capture.upgrade() {
            shared.observation(self.source, component, event, fields);
        }
        if let Some(output) = &self.downstream
            && output.enabled()
        {
            output.observe(component, event, fields);
        }
    }
    fn enabled(&self) -> bool {
        self.capture.upgrade().is_some_and(|s| s.enabled())
            || self.downstream.as_ref().is_some_and(|s| s.enabled())
    }
    fn record(&self, direction: Direction, message: &Message<'_>) {
        if let Some(shared) = self.capture.upgrade() {
            shared.message(self.source, direction, message);
        }
        if let Some(output) = &self.downstream
            && output.enabled()
        {
            output.record(direction, message);
        }
    }
}

#[cfg(test)]
mod tests;
