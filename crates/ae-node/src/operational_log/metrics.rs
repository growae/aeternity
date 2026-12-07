// aec_metrics:logger_handle_data emits each selected metric at Info severity.
// Keep the report payload byte-exact; it is not an operational JSONL message.
use super::*;
use ae_sync::observe::pipeline::{Log, LogDisposition};

struct Output(Handle);
impl Log for Output {
    fn line(&mut self, payload: &[u8]) -> io::Result<LogDisposition> {
        self.0
            .metric_line(payload)
            .map(|admitted| match admitted {
                Admission::Accepted => LogDisposition::Accepted,
                Admission::Filtered => LogDisposition::Filtered,
            })
            .map_err(io_error)
    }
    fn flush(&mut self) -> io::Result<()> {
        // Called by the dedicated metrics output worker. The acknowledgement
        // remains owned by the logger even if the waiting caller disappears.
        self.0.flush_blocking().map_err(io_error)
    }
}
fn io_error(error: Error) -> io::Error {
    let kind = match &error {
        Error::Closed => io::ErrorKind::BrokenPipe,
        Error::Full => io::ErrorKind::WouldBlock,
        Error::RecordTooLarge | Error::Limits | Error::Encoding => io::ErrorKind::InvalidInput,
        Error::Io(kind) => *kind,
        _ => io::ErrorKind::Other,
    };
    io::Error::new(kind, error)
}
impl Handle {
    pub fn metrics_output(&self) -> impl Log + use<> {
        Output(self.clone())
    }
    fn metric_line(&self, payload: &[u8]) -> Result<Admission, Error> {
        // record_bytes limits the metric payload, not its trailing delimiter.
        // Thus the default 65536-byte report remains valid as 65537 file bytes.
        let framed = payload.len().checked_add(1).ok_or(Error::RecordTooLarge)?;
        if payload.len() > self.0.limits.record_bytes
            || framed > self.0.limits.bytes
            || framed as u64 > self.0.limits.file_bytes
        {
            return Err(Error::RecordTooLarge);
        }
        let mut state = lock(&self.0.state);
        if !state.status.accepting {
            return Err(Error::Closed);
        }
        if !state
            .settings
            .level
            .unwrap_or(Level::Info)
            .accepts(Level::Info)
        {
            state.status.filtered = state.status.filtered.saturating_add(1);
            return Ok(Admission::Filtered);
        }
        if state.queue.len() >= self.0.limits.records
            || framed > self.0.limits.bytes - state.status.queued_bytes
        {
            state.status.queue_dropped = state.status.queue_dropped.saturating_add(1);
            return Err(Error::Full);
        }
        let mut bytes = Vec::with_capacity(framed);
        bytes.extend_from_slice(payload);
        bytes.push(b'\n');
        state.status.queued_bytes += framed;
        state.status.accepted = state.status.accepted.saturating_add(1);
        state.queue.push_back(Queued::Record(Record {
            sink: Sink::Metrics,
            level: Level::Info,
            bytes,
            file: true,
            console: false,
            hwm: None,
        }));
        state.status.queued = state.queue.len();
        self.0.wake.notify_one();
        Ok(Admission::Accepted)
    }
}
