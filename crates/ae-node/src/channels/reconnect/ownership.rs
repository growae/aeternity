use super::*;
impl Session {
    pub(super) fn acknowledgement_exit(&self, cause: &reestablish::Error) -> client::ExitReason {
        use ae_codec::{object::ObjectError, rlp::DecodeError};
        use client::ExitReason;
        match cause {
            reestablish::Error::Decode(error) => {
                if matches!(
                    error,
                    ae_tx::Error::Object(ObjectError::Rlp(DecodeError::TrailingBytes))
                ) && let Some(codec::Message::ChannelReestablishAck(ack)) =
                    self.frame.as_ref().and_then(|f| f.message().ok())
                    && ack.tx.first().is_some_and(|b| *b < 0xc0)
                {
                    return ExitReason::TrailingBinary(Arc::from(ack.tx));
                }
                ExitReason::TransactionDecode(error.clone())
            }
            reestablish::Error::NativeException => ExitReason::Exception("badmatch".into()),
            _ => unreachable!("only raised acknowledgement callbacks terminate here"),
        }
    }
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
    }
}
