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
        let log = self.policy.flags.enabled("debug").then(|| {
            // Native terminate snapshots Data.log, not the Data1 produced by
            // reporting died. Retain the exact newest-first window, including
            // the two-list window's entries beyond its nominal keep count.
            Arc::<[Logged]>::from(self.log.iter().cloned().collect::<Vec<_>>())
        });
        self.report("info", Payload::Died(reason), None, deadline)
            .await?;
        if let Some(log) = log {
            // Native discards Data2 after the debug report. No later caller can
            // query this consumed Session; release its old history references
            // before reserving the final, separately bounded snapshot report.
            self.log = Window::new(0)?;
            self.report("debug", Payload::Log(log), None, deadline)
                .await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
