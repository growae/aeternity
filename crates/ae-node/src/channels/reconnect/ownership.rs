use super::*;
impl Session {
    pub(in crate::channels) async fn terminate(
        mut self,
        reason: client::ExitReason,
        deadline: Instant,
    ) {
        if let Some(live) = self.live.take() {
            live.terminate(reason, deadline).await;
            return;
        }
        if let Some(prepared) = self.prepared_live.take() {
            prepared.terminate(reason, deadline).await;
            return;
        }
        // Retain the cache and transport while terminal client reports are
        // delivered. Owned pending connection/send work is cancelled afterwards.
        if let Some(recovered) = self.recovered.take() {
            recovered.restored.terminate(reason, deadline).await;
        }
        self.retire_waiting().await;
    }
    pub(super) async fn retire_waiting(mut self) {
        self.connecting = None;
        self.sending = None;
        self.peer = None;
        self.frame = None;
        if let Some(transport) = self.transport.take() {
            self.parent
                .retire_channel_transport(transport.begin_shutdown())
                .await;
        }
        if let Some(retiring) = self.retiring.take() {
            retiring.await;
        }
    }
}
