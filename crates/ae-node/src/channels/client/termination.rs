use super::*;
use crate::channels::run_limit::RunLimit;
use ae_codec::rlp::{self, DecodeError, DecodeLimits, Rlp};
use ae_tx::channels::UpdateFieldMismatch;
use num_bigint::BigInt;

// aeserialization repeats the offending integer in both halves of the reason.
pub type IllegalFieldTerm<'a> = (
    &'static str,
    &'static str,
    &'static str,
    &'a BigInt,
    &'static str,
    &'a BigInt,
);

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExitReason {
    Atom(String),
    Error(String),
    // Native exception reason; the Erlang stack is not fabricated. Public
    // channel notifications project all Died reasons to the same event.
    Exception(String),
    // aeser_rlp keeps the decoded binary, input and unused suffix in
    // {trailing, Value, Input, Rest}. Keep just one copy of the input.
    TrailingBinary(Arc<[u8]>),
    // Keep the encoded list once. Decode only when the caller inspects it.
    TrailingList(Arc<[u8]>),
    BadmatchBinary(Arc<[u8]>),
    // aetx_sign:assert_sigs_size/1 matches {Size, Signature} in wire order.
    BadmatchSignature(Arc<[u8]>),
    // Retain one copy of the signed frame that failed template decoding.
    SignedEnvelope(Arc<[u8]>),
    MissingChannel,
    // A raised callback for which the backend did not return a native term.
    UnclassifiedException,
    // Retain the decoder's typed cause when no native term is available.
    TransactionDecode(ae_tx::Error),
    IllegalField { field: &'static str, value: BigInt },
    IllegalTemplateOrValues(Arc<UpdateFieldMismatch>),
    // Operational Rust failures have no equivalent Erlang exit term.
    Local(String),
}
impl ExitReason {
    // Revisit a failed decode only with its original limits. An intact
    // frame lets the caller continue to the next record or nested envelope.
    // A different failure or a local resource limit has no native term.
    pub(in crate::channels) fn inspect_frame<'a>(
        input: &'a [u8],
        limits: DecodeLimits,
        expected: Option<DecodeError>,
    ) -> Option<Result<Rlp<'a>, Self>> {
        let reason = match rlp::decode_one_detailed(input, limits) {
            Ok(frame) if frame.tail.is_empty() => return Some(Ok(frame.value)),
            Ok(frame) if expected == Some(DecodeError::TrailingBytes) => match frame.value {
                Rlp::Bytes(_) => Self::TrailingBinary(Arc::from(input)),
                Rlp::List(_) => Self::TrailingList(Arc::from(input)),
            },
            Err(failure) if expected == Some(failure.error) => match failure.error {
                DecodeError::Truncated | DecodeError::LengthOverflow => {
                    Self::BadmatchBinary(Arc::from(failure.remainder?))
                }
                DecodeError::LeadingZeroLength => Self::Exception("leading_zeroes_in_size".into()),
                DecodeError::EmptyInput => Self::Exception("function_clause".into()),
                _ => return None,
            },
            _ => return None,
        };
        Some(Err(reason))
    }

    pub(in crate::channels) fn update_frame_exit(
        error: &ae_tx::Error,
        records: &[&[u8]],
        limits: DecodeLimits,
    ) -> Option<Self> {
        let ae_tx::Error::Object(ae_codec::object::ObjectError::Rlp(cause)) = error else {
            return None;
        };
        if *cause == DecodeError::ResourceLimit {
            return None;
        }
        // The funding exchange retains only the cause. Stop at the same
        // first failed record and copy just the bytes needed for the term.
        for record in records {
            if let Err(reason) = Self::inspect_frame(record, limits, Some(*cause))? {
                return Some(reason);
            }
        }
        None
    }

    pub fn trailing_binary_term(&self) -> Option<(&'static str, &[u8], &[u8], &[u8])> {
        let Self::TrailingBinary(input) = self else {
            return None;
        };
        if input.first().is_none_or(|b| *b >= 0xc0) {
            return None;
        }
        let (ae_codec::rlp::Rlp::Bytes(value), rest) = ae_codec::rlp::decode_one(input).ok()?
        else {
            return None;
        };
        (!rest.is_empty()).then_some(("trailing", value, input, rest))
    }
    pub fn trailing_list_term(
        &self,
    ) -> Option<(&'static str, Vec<ae_codec::rlp::Rlp<'_>>, &[u8], &[u8])> {
        let Self::TrailingList(input) = self else {
            return None;
        };
        if input.first().is_none_or(|b| *b < 0xc0) {
            return None;
        }
        let (ae_codec::rlp::Rlp::List(value), rest) = ae_codec::rlp::decode_one(input).ok()? else {
            return None;
        };
        (!rest.is_empty()).then_some(("trailing", value, input, rest))
    }
    pub fn badmatch_binary_term(&self) -> Option<(&'static str, &[u8])> {
        let Self::BadmatchBinary(bytes) = self else {
            return None;
        };
        Some(("badmatch", bytes))
    }
    pub fn badmatch_signature_term(&self) -> Option<(&'static str, (usize, &[u8]))> {
        let Self::BadmatchSignature(signature) = self else {
            return None;
        };
        Some(("badmatch", (signature.len(), signature)))
    }
    pub fn signed_envelope_term(&self) -> Option<ae_tx::envelope::Failure<'_>> {
        let Self::SignedEnvelope(input) = self else {
            return None;
        };
        ae_tx::envelope::diagnose(input, Default::default()).map(|(_, term)| term)
    }
    pub fn missing_channel_term(&self) -> Option<(&'static str, (&'static str, &'static str))> {
        matches!(self, Self::MissingChannel).then_some(("badmatch", ("error", "not_found")))
    }
    pub fn illegal_field_term(&self) -> Option<IllegalFieldTerm<'_>> {
        match self {
            Self::IllegalField { field, value } => {
                Some(("illegal_field", field, "int", value, "int", value))
            }
            _ => None,
        }
    }
    pub(in crate::channels) fn is_exception(&self) -> bool {
        matches!(
            self,
            Self::Exception(_)
                | Self::TrailingBinary(_)
                | Self::TrailingList(_)
                | Self::BadmatchBinary(_)
                | Self::BadmatchSignature(_)
                | Self::SignedEnvelope(_)
                | Self::MissingChannel
                | Self::UnclassifiedException
                | Self::TransactionDecode(_)
                | Self::IllegalField { .. }
                | Self::IllegalTemplateOrValues(_)
        )
    }
    pub(super) fn bytes(&self) -> usize {
        match self {
            Self::Atom(s) | Self::Error(s) | Self::Exception(s) | Self::Local(s) => {
                s.len().saturating_add(64)
            }
            Self::MissingChannel | Self::UnclassifiedException => 64,
            Self::TrailingList(bytes)
            | Self::BadmatchBinary(bytes)
            | Self::BadmatchSignature(bytes)
            | Self::SignedEnvelope(bytes)
            | Self::TrailingBinary(bytes) => bytes.len().saturating_add(64),
            Self::TransactionDecode(_) => std::mem::size_of::<ae_tx::Error>().saturating_add(64),
            Self::IllegalTemplateOrValues(fields) => match fields.as_ref() {
                UpdateFieldMismatch::ExtraBinary(bytes)
                | UpdateFieldMismatch::ExtraValues(bytes) => 64usize.saturating_add(bytes.len()),
                UpdateFieldMismatch::Missing(template) => {
                    template.iter().fold(64usize, |n, field| {
                        // The only nested update field is a single list of integers.
                        n.saturating_add(std::mem::size_of_val(field))
                            .saturating_add(field.name.len())
                            .saturating_add(std::mem::size_of_val(&field.kind))
                    })
                }
            },
            Self::IllegalField { field, value } => field
                .len()
                .saturating_add(64)
                .saturating_add(value.bits().div_ceil(8).max(1) as usize),
        }
    }
}
impl Session {
    // Only an exiting session can finish delivery after releasing its lease.
    // Its final reports touch the client mailbox and local history alone.
    pub(in crate::channels) fn begin_retirement(
        &mut self,
    ) -> Option<super::super::registry::Registration> {
        self.observer = None;
        self.registration.take()
    }

    pub(in crate::channels) async fn terminate(
        self,
        reason: ExitReason,
        deadline: Instant,
    ) -> Result<(), Error> {
        self.terminate_with_limit(reason, RunLimit::Until(deadline))
            .await
    }

    // A timed-out reservation publishes nothing. Retry only the current
    // stage, keeping the original snapshot across debug delivery attempts.
    async fn terminal_report(
        &mut self,
        tag: &'static str,
        payload: Payload,
        limit: RunLimit,
    ) -> Result<(), Error> {
        // A sub-clock service duration can expire before report_inner is
        // entered. Keep explicit deadlines exact and give retries one tick.
        let limit = match limit {
            RunLimit::Service(d) => RunLimit::Service(d.max(std::time::Duration::from_millis(1))),
            other => other,
        };
        loop {
            let history = if matches!(payload, Payload::Log(_)) {
                ReportHistory::TerminalLog
            } else {
                ReportHistory::Transient
            };
            match self
                .report_inner(tag, payload.clone(), None, limit.deadline(), history)
                .await
            {
                Ok(_) => return Ok(()),
                Err(Error::Timeout) if matches!(limit, RunLimit::Service(_)) => {
                    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                }
                Err(error) => return Err(error),
            }
        }
    }

    pub(in crate::channels) async fn terminate_with_limit(
        mut self,
        reason: ExitReason,
        limit: RunLimit,
    ) -> Result<(), Error> {
        // This consumes the client owner. Runtime retirement may already have
        // fenced its cache, but final reports do not read or mutate chain/cache
        // state. The enclosing lifecycle owns transport retirement.
        self.observer = None;
        // Native terminate sends died before the debug snapshot, which
        // contains the original Data.log. Neither report survives in an FSM.
        self.terminal_report("info", Payload::Died(reason), limit)
            .await?;
        if self.policy.flags.enabled("debug") && self.connected() {
            // Move both generations newest-first into the last message.
            let mut entries = Vec::with_capacity(self.log.len());
            while let Some(entry) = self.log.pop() {
                entries.push(entry);
            }
            self.terminal_report("debug", Payload::Log(entries.into()), limit)
                .await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
