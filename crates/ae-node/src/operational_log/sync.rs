use super::{Admission, Error, Handle, Level, Sink};
use ae_sync::{chain::sync::metrics::Log, events::Record};
use std::{
    fmt::{self, Write},
    sync::Arc,
};

struct Output(Handle);
impl fmt::Debug for Output {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("OperationalSyncLog")
    }
}
impl ae_sync::observe::SyncLog for Output {
    fn record(&self, event: &Record<Log>) {
        // The existing logger owns its accepted prefix and output failures.
        // A diagnostic refusal never retries or changes the consumed sync feed.
        let _ = record(&self.0, event);
    }
    fn gap(&self, missed: u64) {
        let _ = self.0.record(
            Sink::Sync,
            Level::Warning,
            &format!("Sync history_gap: missed={missed}"),
        );
    }
}
impl Handle {
    pub(crate) fn sync_output(&self) -> Arc<dyn ae_sync::observe::SyncLog> {
        Arc::new(Output(self.clone()))
    }
}

// Avoid building an arbitrarily large pending-chunk list merely to discover
// that it exceeds the existing operational record limit. No partial text is
// admitted, and this does not alter the producer's event or feed retention.
struct Text {
    value: String,
    limit: usize,
}
impl fmt::Write for Text {
    fn write_str(&mut self, value: &str) -> fmt::Result {
        if value.len() > self.limit.saturating_sub(self.value.len()) {
            return Err(fmt::Error);
        }
        self.value.push_str(value);
        Ok(())
    }
}
fn message(event: &Record<Log>, limit: usize) -> Result<String, fmt::Error> {
    let mut text = Text {
        value: String::new(),
        limit,
    };
    match &event.event {
        Log::Progress(percent) => write!(text, "Sync progress: {percent:.4}%")?,
        Log::Task(task) => {
            write!(
                text,
                "SyncTask ({}): Pool: size {} (got {}), Add: size {}, Pending: ",
                task.task.id, task.pool, task.got, task.adding
            )?;
            if let Some((last, chunks)) = task.pending.split_last() {
                text.write_str("[")?;
                for (index, count) in chunks.iter().enumerate() {
                    if index != 0 {
                        text.write_str(",")?;
                    }
                    write!(text, "{count}")?;
                }
                write!(text, "] + {last}")?;
            } else {
                text.write_str("none")?;
            }
            write!(text, ", Workers: {}", task.workers)?;
        }
    }
    write!(text, " sequence={}", event.cursor.sequence())?;
    Ok(text.value)
}
pub(super) fn record(log: &Handle, event: &Record<Log>) -> Result<Admission, Error> {
    let message = message(event, log.0.limits.record_bytes).map_err(|_| Error::RecordTooLarge)?;
    log.record(Sink::Sync, Level::Info, &message)
}
