use super::*;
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
    IllegalField { field: &'static str, value: BigInt },
    IllegalTemplateOrValues(Arc<UpdateFieldMismatch>),
    // Operational Rust failures have no equivalent Erlang exit term.
    Local(String),
}
impl ExitReason {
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
            Self::Exception(_) | Self::IllegalField { .. } | Self::IllegalTemplateOrValues(_)
        )
    }
    pub(super) fn bytes(&self) -> usize {
        match self {
            Self::Atom(s) | Self::Error(s) | Self::Exception(s) | Self::Local(s) => {
                s.len().saturating_add(64)
            }
            Self::IllegalTemplateOrValues(fields) => match fields.as_ref() {
                UpdateFieldMismatch::ExtraBinary(bytes) => 64usize.saturating_add(bytes.len()),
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
    pub(in crate::channels) async fn terminate(
        mut self,
        reason: ExitReason,
        deadline: Instant,
    ) -> Result<(), Error> {
        // This consumes the client owner. Runtime retirement may already have
        // fenced its cache, but final reports do not read or mutate chain/cache
        // state. The enclosing lifecycle retains transport/cache until return.
        self.observer = None;
        // Native terminate sends died before the debug snapshot, which
        // contains the original Data.log. Neither report survives in an FSM.
        self.transient_report("info", Payload::Died(reason), deadline)
            .await?;
        if self.policy.flags.enabled("debug") && self.connected() {
            // Move both generations newest-first into the last message.
            let mut entries = Vec::with_capacity(self.log.len());
            while let Some(entry) = self.log.pop() {
                entries.push(entry);
            }
            self.report_inner(
                "debug",
                Payload::Log(entries.into()),
                None,
                deadline,
                ReportHistory::TerminalLog,
            )
            .await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
