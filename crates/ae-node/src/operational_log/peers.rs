use super::{Handle, Level, Sink};
use std::{fmt, sync::Arc};

struct Output(Handle);
impl fmt::Debug for Output {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("OperationalPeerLog")
    }
}
impl ae_sync::observe::PeerLog for Output {
    fn record(&self, message: &str) {
        // Reuse the successful sample's already bounded native count message.
        // Refused admission never changes counts, feed publication or rearming.
        let _ = self.0.record(Sink::General, Level::Info, message);
    }
}
impl Handle {
    pub(crate) fn peer_output(&self) -> Arc<dyn ae_sync::observe::PeerLog> {
        Arc::new(Output(self.clone()))
    }
}
