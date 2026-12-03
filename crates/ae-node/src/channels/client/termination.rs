use super::*;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExitReason {
    Atom(String),
    Error(String),
    // Native exception reason; the Erlang stack is not fabricated. Public
    // channel notifications project all Died reasons to the same event.
    Exception(String),
    // Operational Rust failures have no equivalent Erlang exit term.
    Local(String),
}
impl ExitReason {
    pub(super) fn bytes(&self) -> usize {
        match self {
            Self::Atom(s) | Self::Error(s) | Self::Exception(s) | Self::Local(s) => {
                s.len().saturating_add(64)
            }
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
