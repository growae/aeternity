use super::*;
impl Session {
    pub(super) fn acknowledgement_exit(&self, cause: &reestablish::Error) -> client::ExitReason {
        use client::ExitReason;
        match cause {
            reestablish::Error::Decode(error) => {
                if let Some(codec::Message::ChannelReestablishAck(ack)) =
                    self.frame.as_ref().and_then(|f| f.message().ok())
                    && let Some(reason) = transaction_exit(
                        error,
                        ack.tx,
                        self.config.updates.execution.transaction.rlp,
                    )
                {
                    return reason;
                }
                ExitReason::TransactionDecode(error.clone())
            }
            reestablish::Error::MissingChannel => ExitReason::MissingChannel,
            reestablish::Error::StateException(reason) => ExitReason::Exception((*reason).into()),
            reestablish::Error::NativeException => ExitReason::UnclassifiedException,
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

// aeser_rlp:decode/1 reports the failed match within the enclosing list,
// not the suffix after that list. Only attribute a failure to the outer RLP
// when it actually reproduces there. An embedded transaction may fail too.
fn transaction_exit(
    error: &ae_tx::Error,
    input: &[u8],
    limits: ae_codec::rlp::DecodeLimits,
) -> Option<client::ExitReason> {
    use ae_codec::{
        object::ObjectError,
        rlp::{self, DecodeError},
    };
    use client::ExitReason;
    let ae_tx::Error::Object(ObjectError::Rlp(expected)) = error else {
        return None;
    };
    if matches!(expected, DecodeError::ResourceLimit) {
        return None;
    }
    match rlp::decode_one_detailed(input, limits) {
        Ok(decoded) if *expected == DecodeError::TrailingBytes && !decoded.tail.is_empty() => {
            Some(match decoded.value {
                rlp::Rlp::Bytes(_) => ExitReason::TrailingBinary(Arc::from(input)),
                rlp::Rlp::List(_) => ExitReason::TrailingList(Arc::from(input)),
            })
        }
        Err(failure) if failure.error == *expected => match failure.error {
            DecodeError::Truncated | DecodeError::LengthOverflow => {
                Some(ExitReason::BadmatchBinary(Arc::from(failure.remainder?)))
            }
            DecodeError::LeadingZeroLength => {
                Some(ExitReason::Exception("leading_zeroes_in_size".into()))
            }
            DecodeError::EmptyInput => Some(ExitReason::Exception("function_clause".into())),
            _ => None,
        },
        _ => None,
    }
}
