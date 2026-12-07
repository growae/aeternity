//! Bounded observations of existing carried caller allowances, not another meter.
use ae_vm_fate::{
    Limits,
    machine::{program::remote::Outcome, resources::Allowance},
};

/// One operation's original result and caller-local operational observations.
#[derive(Debug)]
pub struct Observed<T> {
    pub result: Result<T, crate::contracts::Error>,
    pub usage: ResourceUsage,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stage {
    Entry,
    PreparedVmEntry,
    RunStart,
    SetupComplete,
    BeforeFinalize,
    VmTerminal,
    ReturnEncoded,
    TreesProjected,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TerminalKind {
    Returned,
    Abort,
    Revert,
    Exception,
    Break,
}

/// Charged caller units. These are neither physical work nor peak memory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Charged {
    pub nodes: usize,
    pub bytes: usize,
}

/// Fixed-size milestones. Missing values mean unavailable, never zero usage.
/// Depth remains a per-walk cap; it is not a consumed or observed peak depth.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResourceUsage {
    pub initial: Allowance,
    pub maximum_advances: usize,
    /// Includes contract-source retry attempts, not an opcode count.
    pub attempted_advances: usize,
    pub vm_terminal: Option<TerminalKind>,
    /// True only after successful contract settlement publishes caller roots.
    /// A settled revert/error receipt is not a successful VM return.
    pub settled: bool,
    checkpoints: [Option<Allowance>; 8],
}
impl ResourceUsage {
    pub(in crate::contracts) fn new(limits: Limits, maximum_advances: usize) -> Self {
        let mut out = Self {
            initial: limits.into(),
            maximum_advances,
            attempted_advances: 0,
            vm_terminal: None,
            settled: false,
            checkpoints: [None; 8],
        };
        out.record(Stage::Entry, limits);
        out
    }
    pub fn remaining_at(&self, stage: Stage) -> Option<Allowance> {
        self.checkpoints[stage as usize]
    }
    pub fn charged_at(&self, stage: Stage) -> Option<Charged> {
        self.charged_between(Stage::Entry, stage)
    }
    /// Nonmonotone or missing observations do not change execution decisions.
    pub fn charged_between(&self, before: Stage, after: Stage) -> Option<Charged> {
        let before = self.remaining_at(before)?;
        let after = self.remaining_at(after)?;
        Some(Charged {
            nodes: before.nodes.checked_sub(after.nodes)?,
            bytes: before.bytes.checked_sub(after.bytes)?,
        })
    }
    pub(in crate::contracts) fn record(&mut self, stage: Stage, limits: Limits) {
        self.checkpoints[stage as usize] = Some(limits.into());
    }
    pub(super) fn outcome<S, H>(&mut self, stage: Stage, outcome: &Outcome<S, H>) {
        let (remaining, kind) = match outcome {
            Outcome::Continue {
                remaining_limits, ..
            } => (Some(*remaining_limits), None),
            Outcome::Returned {
                remaining_limits, ..
            } => (Some(*remaining_limits), Some(TerminalKind::Returned)),
            Outcome::Abort {
                remaining_limits, ..
            } => (Some(*remaining_limits), Some(TerminalKind::Abort)),
            Outcome::Revert {
                remaining_limits, ..
            } => (Some(*remaining_limits), Some(TerminalKind::Revert)),
            Outcome::Break {
                remaining_limits, ..
            } => (Some(*remaining_limits), Some(TerminalKind::Break)),
            Outcome::Exception(_) => (None, Some(TerminalKind::Exception)),
        };
        if let Some(limits) = remaining {
            self.record(stage, limits);
        }
        if stage == Stage::VmTerminal {
            self.vm_terminal = kind;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn charged_report_checked_differences_are_observational_only() {
        let initial = Limits {
            max_depth: 7,
            max_nodes: 100,
            max_bytes: 1000,
        };
        let mut usage = ResourceUsage::new(initial, 40);
        assert_eq!(
            usage.charged_at(Stage::Entry),
            Some(Charged { nodes: 0, bytes: 0 })
        );
        assert_eq!(usage.charged_at(Stage::RunStart), None);
        usage.record(
            Stage::RunStart,
            Limits {
                max_nodes: 73,
                max_bytes: 900,
                ..initial
            },
        );
        usage.record(
            Stage::TreesProjected,
            Limits {
                max_nodes: 60,
                max_bytes: 820,
                ..initial
            },
        );
        assert_eq!(
            usage.charged_at(Stage::TreesProjected),
            Some(Charged {
                nodes: 40,
                bytes: 180
            })
        );
        assert_eq!(
            usage.charged_between(Stage::RunStart, Stage::TreesProjected),
            Some(Charged {
                nodes: 13,
                bytes: 80
            })
        );
        assert_eq!(usage.remaining_at(Stage::TreesProjected).unwrap().depth, 7);
        assert_eq!(
            usage.charged_between(Stage::TreesProjected, Stage::RunStart),
            None
        );
        usage.record(
            Stage::VmTerminal,
            Limits {
                max_nodes: 101,
                ..initial
            },
        );
        assert_eq!(usage.charged_at(Stage::VmTerminal), None);
        assert!(!usage.settled);
        assert_eq!(usage.attempted_advances, 0);
        assert_eq!(usage.vm_terminal, None);
    }
}
