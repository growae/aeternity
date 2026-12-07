use super::{Admission, Error, Handle, Level, Sink};
use ae_storage::gc::events::{Kind, Record};
use std::{fmt, sync::Arc};

struct Output(Handle);
impl fmt::Debug for Output {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("OperationalGcLog")
    }
}
impl ae_sync::observe::GcLog for Output {
    fn record(&self, event: &Record) {
        // The logger retains output failure and accepted-record custody. Never
        // retry or turn a missing diagnostic into a GC or observer failure.
        let _ = record(&self.0, event);
    }
    fn gap(&self, missed: u64, resume_after: u64, snapshot_sequence: u64) {
        // A gap is a diagnostic, never a substitute milestone or replay.
        let _ = self.0.record(Sink::Database, Level::Warning, &format!(
            "GC history_gap: missed={missed} resume_after={resume_after} snapshot_sequence={snapshot_sequence}"
        ));
    }
}
impl Handle {
    pub(crate) fn gc_output(&self) -> Arc<dyn ae_sync::observe::GcLog> {
        Arc::new(Output(self.clone()))
    }
}
pub(super) fn record(log: &Handle, event: &Record) -> Result<Admission, Error> {
    let kind = match event.kind {
        Kind::Switch => "gc_switch",
        Kind::ScansComplete => "scans_complete",
        Kind::CollectionComplete => "collection_complete",
        Kind::Cancelled => "cancelled",
    };
    let state = &event.state;
    // Fixed labels and scalar fields bound this summary independently of trie
    // contents and retention cursors. These are Rust operational records, not
    // Lager text or a claim that every page/scan is a native callback.
    let message = format!(
        "GC {kind}: sequence={} epoch={} height={} revision={} phase={:?} pending={} records={} nodes={} removed={} bytes={}",
        event.sequence,
        state.epoch,
        state.height,
        event.chain.revision,
        state.phase,
        state.pending,
        state.records,
        state.nodes,
        state.removed,
        state.bytes,
    );
    log.record(Sink::Database, Level::Info, &message)
}
