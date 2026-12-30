use super::*;
impl Session {
    pub(super) fn acknowledgement_exit(&self, cause: &reestablish::Error) -> client::ExitReason {
        use client::ExitReason;
        match cause {
            reestablish::Error::Decode(error) => {
                if let Some(codec::Message::ChannelReestablishAck(ack)) =
                    self.frame.as_ref().and_then(|f| f.message().ok())
                    && let Some(reason) =
                        transaction_exit(error, ack.tx, self.config.updates.execution.transaction)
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

// The signed envelope, the transaction and any nested signed transactions
// are distinct inputs to aeser_rlp. Retain only the bytes in the failed
// match. Revisit these frames only after a decode error, within the same
// per-frame, cumulative byte and wrapper limits as the transaction decoder.
fn transaction_exit(
    error: &ae_tx::Error,
    mut input: &[u8],
    limits: ae_tx::TransactionLimits,
) -> Option<client::ExitReason> {
    use ae_codec::{
        object::{ObjectError, ObjectTag},
        rlp::{
            self, DecodeError,
            Rlp::{Bytes, List},
        },
    };
    use ae_types::TypeError;
    use client::ExitReason;
    let expected = match error {
        ae_tx::Error::Object(ObjectError::Rlp(DecodeError::ResourceLimit)) => return None,
        ae_tx::Error::Object(ObjectError::Rlp(kind)) => Some(*kind),
        ae_tx::Error::Object(_)
        | ae_tx::Error::Type(TypeError::InvalidSize { expected: 64, .. }) => None,
        _ => return None,
    };
    let mut remaining = limits.max_total_bytes;
    let mut layers = limits.max_layers;
    let mut signed = true;
    loop {
        let decoded = match rlp::decode_one_detailed(input, limits.rlp) {
            Ok(v) => v,
            Err(failure) if Some(failure.error) == expected => {
                return match failure.error {
                    DecodeError::Truncated | DecodeError::LengthOverflow => {
                        Some(ExitReason::BadmatchBinary(Arc::from(failure.remainder?)))
                    }
                    DecodeError::LeadingZeroLength => {
                        Some(ExitReason::Exception("leading_zeroes_in_size".into()))
                    }
                    DecodeError::EmptyInput => {
                        Some(ExitReason::Exception("function_clause".into()))
                    }
                    _ => None,
                };
            }
            Err(_) => return None,
        };
        if !decoded.tail.is_empty() {
            return (expected == Some(DecodeError::TrailingBytes)).then(|| match decoded.value {
                Bytes(_) => ExitReason::TrailingBinary(Arc::from(input)),
                List(_) => ExitReason::TrailingList(Arc::from(input)),
            });
        }
        // Native checks all four template fields before comparing the tag,
        // version or signature lengths. The inner signed envelope can fail
        // independently of an enclosing fee payer or GA transaction.
        if signed
            && expected.is_none()
            && let Some((cause, _)) = ae_tx::envelope::diagnose(input, limits.rlp)
        {
            return (error == &cause).then(|| ExitReason::SignedEnvelope(Arc::from(input)));
        }
        let List(fields) = decoded.value else {
            return None;
        };
        input = if signed {
            let [Bytes([tag]), Bytes([1]), List(signatures), Bytes(inner)] = fields.as_slice()
            else {
                return None;
            };
            if *tag != ObjectTag::SignedTx as u8
                || signatures.iter().any(|s| !matches!(s, Bytes(_)))
            {
                return None;
            }
            for signature in signatures {
                let Bytes(value) = signature else {
                    return None;
                };
                if let Err(cause) = ae_types::Signature::try_from(*value) {
                    return (error == &ae_tx::Error::Type(cause))
                        .then(|| ExitReason::BadmatchSignature(Arc::from(*value)));
                }
            }
            *inner
        } else {
            // Both GA versions and the fee payer wrap a signed transaction
            // in the final field. A leaf's last binary can be unrelated data.
            layers = layers.checked_sub(1)?;
            let [Bytes([tag]), _, .., Bytes(inner)] = fields.as_slice() else {
                return None;
            };
            if *tag != ObjectTag::GaMetaTx as u8 && *tag != ObjectTag::PayingForTx as u8 {
                return None;
            }
            *inner
        };
        remaining = remaining.checked_sub(input.len())?;
        signed = !signed;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ae_codec::{object::ObjectError, rlp::DecodeError};
    #[test]
    fn nested_ack_reports_only_reproducible_causes_within_the_decode_budget() {
        let inner = &[0xc6, 11, 1, 0xc0, 0x82, 0x84, 4];
        let error = ae_tx::Error::Object(ObjectError::Rlp(DecodeError::Truncated));
        let mut limits = ae_tx::TransactionLimits::default();
        limits.max_total_bytes = 2;
        assert_eq!(
            transaction_exit(&error, inner, limits),
            Some(client::ExitReason::BadmatchBinary(Arc::from([4])))
        );
        let different = ae_tx::Error::Object(ObjectError::Rlp(DecodeError::TrailingBytes));
        assert_eq!(transaction_exit(&different, inner, limits), None);
        limits.max_total_bytes = 1;
        assert_eq!(transaction_exit(&error, inner, limits), None);
        limits.max_total_bytes = 2;
        limits.rlp.max_input_bytes = inner.len() - 1;
        assert_eq!(transaction_exit(&error, inner, limits), None);
    }
}
