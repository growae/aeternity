//! One bounded, opt-in recording owned by the configured channel application.
#![cfg_attr(not(unix), allow(dead_code))]
use ae_channels::{
    codec::Message,
    diagnostics::{
        Direction, Output,
        recording::{Capture, Limits, Recording, Stop},
    },
};
use serde_json::{Value, json};
use std::{
    fmt, io,
    path::Path,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicU64, Ordering},
    },
};

mod export;
#[cfg(test)]
mod tests;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Error {
    Closed,
    Retained,
    Empty,
    Active,
    Exporting,
    Limit,
    Capture(ae_channels::diagnostics::recording::Error),
    Io(io::ErrorKind),
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Completion {
    Joined,
    Incomplete,
    OwnerDropped,
}
impl Completion {
    fn name(self) -> &'static str {
        match self {
            Self::Joined => "joined",
            Self::Incomplete => "incomplete",
            Self::OwnerDropped => "owner_dropped",
        }
    }
}
#[derive(Default)]
struct State {
    closed: bool,
    completion: Option<Completion>,
    lifecycle_source: Option<u64>,
    generation: u64,
    capture: Option<Capture>,
    recording: Option<Arc<Recording>>,
    exporting: bool,
}
impl State {
    fn finish(&mut self) {
        if let Some(capture) = self.capture.take() {
            self.recording = Some(Arc::new(capture.finish()));
        }
    }
    fn status(&self) -> Value {
        let current = self.capture.as_ref().map(Capture::status);
        let (records, bytes, stop) = match (current, self.recording.as_deref()) {
            (Some(s), _) => (s.records, s.retained_bytes, s.stop),
            (_, Some(r)) => (r.records.len(), r.retained_bytes, Some(r.stop)),
            _ => (0, 0, None),
        };
        json!({"generation":self.generation,"closed":self.closed,
            "completion":self.completion.map(Completion::name),
            "state":if stop.is_some() {"stopped"} else if self.capture.is_some() {if self.closed {"draining"} else {"recording"}} else {"idle"},
            "records":records,"retained_bytes":bytes,"stop":stop.map(stop_name),"exporting":self.exporting})
    }
}
struct Shared {
    state: Mutex<State>,
    next_source: AtomicU64,
    downstream: Option<Arc<dyn Output>>,
}
impl Shared {
    fn source(&self) -> Option<u64> {
        self.next_source
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .ok()
    }
}
#[derive(Clone)]
pub(super) struct Observer {
    shared: Weak<Shared>,
    source: Option<u64>,
    component: &'static str,
}
impl Observer {
    // The application installs the operational logger as the downstream
    // output. Its shipped Lager traces evaluate startup arguments even at
    // quiet levels. Starting a channel recording alone never installs it.
    pub fn has_channel_logger(&self) -> bool {
        self.shared
            .upgrade()
            .is_some_and(|shared| shared.downstream.is_some())
    }
    pub fn event(&self, event: &'static str, fields: impl FnOnce() -> Value) {
        let _ = self.record_event(event, fields, |_, _| ());
    }
    // Bind any later notify callback to the same capture as its FSM report.
    pub fn report(&self, fields: impl FnOnce() -> Value) -> Option<Arc<dyn Output>> {
        self.record_event("process_from_fsm", fields, Capture::output)
    }
    fn record_event<T>(
        &self,
        event: &'static str,
        fields: impl FnOnce() -> Value,
        admitted: impl FnOnce(&Capture, u64) -> T,
    ) -> Option<T> {
        let (shared, source) = self.shared.upgrade().zip(self.source)?;
        let state = shared.state.lock().unwrap_or_else(|e| e.into_inner());
        let capture = state.capture.as_ref()?;
        if capture.status().stop.is_some() {
            return None;
        }
        // Callers construct fixed, small metadata here. Raw frontend text
        // uses text(), which checks its size before copying it.
        capture
            .observe(source, self.component, event, &fields())
            .then(|| admitted(capture, source))
    }
    pub fn text(&self, event: &'static str, text: &str) {
        let _ = self.record_text(event, text, |_, _| ());
    }
    // Only an admitted frame needs per-request observations. The weak output
    // stays bound to its original capture even if recording restarts mid-batch.
    pub fn receive(&self, text: &str) -> Option<Arc<dyn Output>> {
        self.record_text("receive", text, Capture::output)
    }
    fn record_text<T>(
        &self,
        event: &'static str,
        text: &str,
        admitted: impl FnOnce(&Capture, u64) -> T,
    ) -> Option<T> {
        let (shared, source) = self.shared.upgrade().zip(self.source)?;
        let state = shared.state.lock().unwrap_or_else(|e| e.into_inner());
        let capture = state.capture.as_ref()?;
        capture
            .observe_text(source, self.component, event, text)
            .then(|| admitted(capture, source))
    }
}
pub(crate) struct Control(Arc<Shared>);
impl Control {
    pub(super) fn observer(&self, component: &'static str) -> Observer {
        Observer {
            shared: Arc::downgrade(&self.0),
            source: self.0.source(),
            component,
        }
    }
    pub fn new(downstream: Option<Arc<dyn Output>>) -> Self {
        Self(Arc::new(Shared {
            state: Default::default(),
            next_source: AtomicU64::new(1),
            downstream,
        }))
    }
    pub fn output(&self) -> Arc<dyn Output> {
        Arc::new(Tap {
            shared: Arc::downgrade(&self.0),
            source: None,
        })
    }
    pub fn status(&self) -> Value {
        self.0
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .status()
    }
    pub fn start(&self, limits: Limits) -> Result<Value, Error> {
        let mut state = self.0.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.closed {
            return Err(Error::Closed);
        }
        if state.capture.is_some() || state.recording.is_some() {
            return Err(Error::Retained);
        }
        let generation = state.generation.checked_add(1).ok_or(Error::Limit)?;
        let capture = Capture::new(limits).map_err(Error::Capture)?;
        state.capture = Some(capture);
        state.generation = generation;
        Ok(state.status())
    }
    pub fn marker(&self, text: &str) -> Result<Value, Error> {
        let state = self.0.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.closed {
            return Err(Error::Closed);
        }
        let capture = state.capture.as_ref().ok_or(Error::Empty)?;
        if !capture.marker(0, text) {
            return Err(Error::Limit);
        }
        Ok(state.status())
    }
    pub fn stop(&self) -> Result<Value, Error> {
        let mut state = self.0.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.capture.is_none() && state.recording.is_none() {
            return Err(Error::Empty);
        }
        state.finish();
        Ok(state.status())
    }
    pub fn clear(&self) -> Result<Value, Error> {
        let mut state = self.0.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.exporting {
            return Err(Error::Exporting);
        }
        if state
            .capture
            .as_ref()
            .is_some_and(|c| c.status().stop.is_none())
        {
            return Err(Error::Active);
        }
        state.capture = None;
        state.recording = None;
        Ok(state.status())
    }
    pub fn close(&self) {
        self.finish_close(Completion::OwnerDropped);
    }
    fn lifecycle(&self, state: &mut State, event: &'static str, fields: Value) {
        let Some(capture) = &state.capture else {
            return;
        };
        if capture.status().stop.is_some() {
            return;
        }
        if state.lifecycle_source.is_none() {
            state.lifecycle_source = self.0.source();
        }
        if let Some(source) = state.lifecycle_source {
            capture.observe(source, "application", event, &fields);
        }
    }
    fn begin_close_locked(&self, state: &mut State) {
        if !state.closed {
            state.closed = true;
            self.lifecycle(state, "closing", json!({}));
        }
    }
    // Fence operator writes immediately, but retain bounded observations from
    // already-owned components while the existing runtime joins them.
    pub fn begin_close(&self) {
        let mut state = self.0.state.lock().unwrap_or_else(|e| e.into_inner());
        self.begin_close_locked(&mut state);
    }
    pub fn finish_close(&self, completion: Completion) {
        let mut state = self.0.state.lock().unwrap_or_else(|e| e.into_inner());
        self.begin_close_locked(&mut state);
        if state.completion.is_some() {
            return;
        }
        state.completion = Some(completion);
        self.lifecycle(
            &mut state,
            "completion",
            json!({"result":completion.name()}),
        );
        state.finish();
    }
    fn export(&self) -> Result<Export, Error> {
        let mut state = self.0.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.exporting {
            return Err(Error::Exporting);
        }
        if state.capture.is_some() {
            return Err(Error::Active);
        }
        let recording = state.recording.clone().ok_or(Error::Empty)?;
        state.exporting = true;
        Ok(Export {
            shared: self.0.clone(),
            recording,
            generation: state.generation,
        })
    }
    pub fn save(&self, path: &Path) -> Result<Value, Error> {
        let export = self.export()?;
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(path).map_err(|e| Error::Io(e.kind()))?;
        let bytes = export::write(&export.recording, export.generation, &mut file)
            .and_then(|bytes| file.sync_all().map(|()| bytes))
            .map_err(|e| Error::Io(e.kind()))?;
        // The retained snapshot survives success and failure. A failed write may
        // leave an incomplete new file; the operator can export to another path.
        Ok(
            json!({"generation":export.generation,"records":export.recording.records.len(),"bytes":bytes,"complete":true}),
        )
    }
}
struct Export {
    shared: Arc<Shared>,
    recording: Arc<Recording>,
    generation: u64,
}
impl Drop for Export {
    fn drop(&mut self) {
        self.shared
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .exporting = false;
    }
}
struct Tap {
    shared: Weak<Shared>,
    source: Option<u64>,
}
impl fmt::Debug for Tap {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ChannelRecordingOutput")
            .field("source", &self.source)
            .finish()
    }
}
impl Output for Tap {
    fn for_component(&self, _: &'static str) -> Option<Arc<dyn Output>> {
        let shared = self.shared.upgrade()?;
        Some(Arc::new(Tap {
            shared: self.shared.clone(),
            source: shared.source(),
        }))
    }
    fn for_connection(&self) -> Option<Arc<dyn Output>> {
        if self.source.is_some() {
            return None;
        }
        let shared = self.shared.upgrade()?;
        let source = shared.source();
        Some(Arc::new(Tap {
            shared: self.shared.clone(),
            source,
        }))
    }
    fn enabled(&self) -> bool {
        let Some(shared) = self.shared.upgrade() else {
            return false;
        };
        let recording = self.source.is_some()
            && shared
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .capture
                .as_ref()
                .is_some_and(|c| c.status().stop.is_none());
        recording || shared.downstream.as_ref().is_some_and(|s| s.enabled())
    }
    fn record(&self, direction: Direction, message: &Message<'_>) {
        let Some(shared) = self.shared.upgrade() else {
            return;
        };
        if let Some(source) = self.source {
            let state = shared.state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(capture) = &state.capture {
                capture.record(source, direction, message);
            }
        }
        if let Some(output) = &shared.downstream
            && output.enabled()
        {
            output.record(direction, message);
        }
    }
    fn observe(&self, component: &'static str, event: &'static str, fields: &Value) {
        let Some(shared) = self.shared.upgrade() else {
            return;
        };
        if let Some(source) = self.source {
            let state = shared.state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(capture) = &state.capture {
                capture.observe(source, component, event, fields);
            }
        }
        if let Some(output) = &shared.downstream
            && output.enabled()
        {
            output.observe(component, event, fields);
        }
    }
}
fn stop_name(stop: Stop) -> &'static str {
    match stop {
        Stop::Requested => "requested",
        Stop::OwnerDropped => "owner_dropped",
        Stop::RecordLimit => "record_limit",
        Stop::ByteLimit => "byte_limit",
        Stop::EventLimit => "event_limit",
        Stop::Message(_) => "message_error",
    }
}
