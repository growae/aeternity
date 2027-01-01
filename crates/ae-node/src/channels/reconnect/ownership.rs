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
    // Only committed native exits may outlive the first delivery deadline.
    // Keep explicit caller deadlines and local shutdown bounded.
    pub(super) async fn finish_exit(
        mut self: Box<Self>,
        reason: client::ExitReason,
        limit: RunLimit,
        stopped: &mut signal::Receiver<bool>,
    ) {
        use crate::channels::update_service;
        let deadline = limit.deadline();
        if matches!(reason, client::ExitReason::Local(_))
            || (matches!(limit, RunLimit::Until(_)) && self.close.is_none())
        {
            return self.terminate(reason, deadline).await;
        }
        let mut parent = self.parent.clone();
        let importer = self.importer.clone();
        let interrupted = update_service::interrupted(stopped, &mut parent, &importer);
        if let RunLimit::Service(timeout) = limit
            && let Some(mut live) = self.live.take()
        {
            live.reports().release_exit_slots();
            drop(self);
            let _ = update_service::terminate_live(live, timeout, reason, false, interrupted).await;
            return;
        }
        let Some(recovered) = self.recovered.take() else {
            return self.terminate(reason, deadline).await;
        };
        let Restored {
            mut reports,
            owner,
            inbox,
            ..
        } = recovered.restored;
        let registration = reports.begin_retirement();
        reports.release_exit_slots();
        let delivery = async {
            tokio::select! {
                biased;
                _ = reports.terminate_with_limit(reason, limit) => (),
                _ = interrupted, if matches!(limit, RunLimit::Service(_)) => (),
            }
        };
        tokio::pin!(delivery);
        // A published rejection follows earlier casts. Its write cannot
        // depend on the client returning mailbox byte permits.
        let first = timeout_at(deadline, &mut delivery);
        let result = if let Some(mut close) = self.close.take() {
            let sender = self.transport.as_ref().unwrap().sender();
            let send = async {
                let channel = &self.binding.channel;
                if drain_deferred(
                    &mut self.pending_messages,
                    &mut self.sending,
                    &sender,
                    channel,
                    deadline,
                )
                .await
                .is_ok()
                {
                    let _ = close.send_published(&sender, channel, deadline).await;
                }
            };
            let (_, result) = tokio::join!(send, first);
            self.retire_waiting(deadline).await;
            result
        } else {
            tokio::join!(first, self.retire_waiting(deadline)).0
        };
        drop((registration, owner, inbox));
        // Retain the exact stage and original history, never the transport
        // or cache lease, while waiting for a slow service client.
        if result.is_err() && matches!(limit, RunLimit::Service(_)) {
            delivery.await;
        }
    }
    pub(in crate::channels) async fn terminate(
        mut self,
        reason: client::ExitReason,
        deadline: Instant,
    ) {
        if let Some(mut live) = self.live.take() {
            if matches!(self.stage, Stage::DrainPeer | Stage::Failed)
                && !matches!(reason, client::ExitReason::Local(_))
            {
                live.reports().release_exit_slots();
            }
            live.terminate(reason, deadline).await;
            return;
        }
        if let Some(prepared) = self.prepared_live.take() {
            prepared.terminate(reason, deadline).await;
            return;
        }
        // Keep ownership through the terminal reports and transport retirement.
        if let Some(recovered) = self.recovered.take() {
            let Restored {
                reports,
                owner,
                inbox,
                ..
            } = recovered.restored;
            crate::channels::restore::finish_reports(
                reports,
                reason,
                deadline,
                self.retire_waiting(deadline),
            )
            .await;
            drop((owner, inbox));
            return;
        }
        self.retire_waiting(deadline).await;
    }
    pub(super) async fn retire_waiting(mut self, deadline: Instant) {
        // An attached responder can terminate before the router delivers
        // its transport. Preserve already accepted casts through that
        // transfer, bounded by the existing retirement deadline. Never
        // start a connection or process the first frame during retirement.
        if self.role == Role::Responder
            && self.transport.is_none()
            && !self.pending_messages.is_empty()
            && let Some(transfer) = self.connecting.as_mut()
            && let Ok(Ok((transport, _))) = timeout_at(deadline, transfer).await
        {
            self.transport = Some(transport);
        }
        self.connecting = None;
        self.peer = None;
        self.frame = None;
        if let Some(transport) = self.transport.take() {
            let sender = transport.sender();
            if let Some(mut ack) = self.queued_ack.take() {
                // A logged reply belongs to this transport only. Retain the
                // active ticket through shutdown even if the deadline expires.
                let sending = ack.retire(deadline).await;
                self.parent
                    .information
                    .channel_registry
                    .1
                    .begin(transport.begin_shutdown(), sending)
                    .await;
                return;
            }
            retire_sends(
                &mut self.pending_messages,
                self.sending.take(),
                &sender,
                &self.binding.channel,
                deadline,
                &self.parent.information.channel_registry.1,
                || transport.begin_shutdown(),
            )
            .await;
        }
    }
}

pub(super) async fn retire_sends(
    queue: &mut VecDeque<crate::channels::message::Outgoing>,
    mut sending: Option<Sending>,
    sender: &ae_channels::noise::session::Sender,
    channel: &[u8; 32],
    deadline: Instant,
    registry: &crate::channels::registry::retirement::Registry,
    close: impl FnOnce() -> opening::Closing,
) {
    // aesc_fsm:terminate/3 calls close after its earlier casts. Drain only
    // messages already accepted from this client. Never start a new restart
    // request or promote a closing responder to a live channel.
    let interrupted = sending.is_some();
    let result = drain_deferred(queue, &mut sending, sender, channel, deadline).await;
    if interrupted
        && matches!(result, Err(Error::Timeout))
        && sending.is_none()
        && Instant::now() < deadline
    {
        // The old ticket explicitly expired before writing. It is safe to
        // retry that head once within the remaining shutdown allowance.
        let _ = drain_deferred(queue, &mut sending, sender, channel, deadline).await;
    }
    // A timed-out wait can still own a live write. This also covers a
    // restart or acknowledgement admitted just before the owner stopped.
    registry.begin(close(), sending).await;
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
            DecodeError,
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
        let decoded = match ExitReason::inspect_frame(input, limits.rlp, expected)? {
            Ok(value) => value,
            Err(reason) => return Some(reason),
        };
        // Native checks all four template fields before comparing the tag,
        // version or signature lengths. The inner signed envelope can fail
        // independently of an enclosing fee payer or GA transaction.
        if signed
            && expected.is_none()
            && let Some((cause, _)) = ae_tx::envelope::diagnose(input, limits.rlp)
        {
            return (error == &cause).then(|| ExitReason::SignedEnvelope(Arc::from(input)));
        }
        let List(fields) = decoded else {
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
