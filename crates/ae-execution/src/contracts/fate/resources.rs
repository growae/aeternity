//! Operational work limits and observations for FATE invocations.
use ae_vm_fate::{
    Limits,
    machine::{program::remote::Outcome, resources::Allowance},
};

/// A transaction revisits live values across many instructions. Count those
/// visits against a finite invocation allowance, separate from the size of
/// any single decode, VM advance, or store projection. The 2,000-key
/// lookup at Lima height 255,538 revisits the shrinking input and growing
/// result across 36,018 advances, charging over 202 million nodes and
/// 1 billion bytes. At 262,290 a shorter 1,900-key lookup returns
/// populated values and charges over 1.62 billion bytes. At 264,364
/// the repeated visits to 2,000 longer keys charge 2,514,337,461 bytes
/// in the projected call even with no hits. At 274,789, visits to 2,000
/// longer keys and the returned pairs charge 6,573,472,736 bytes.
/// At 320,980 a name resolution loop revisits live values across 114,495
/// advances. The projected call charges 311,705,099 nodes. These cumulative
/// charges do not reserve memory or change the per-operation ceiling.
pub fn transaction_limits() -> Limits {
    Limits {
        max_nodes: 384_000_000,
        max_bytes: 8usize.saturating_mul(1 << 30),
        ..Limits::default()
    }
}

/// Bound an individual ABI or VM operation by the remaining invocation allowance.
pub fn operation_limits(total: Limits) -> Limits {
    let cap = Limits::default();
    Limits {
        max_depth: total.max_depth,
        max_nodes: total.max_nodes.min(cap.max_nodes),
        max_bytes: total.max_bytes.min(cap.max_bytes),
    }
}

/// Lend one operation at most the standalone limit. Debit what it actually
/// used from the invocation, including when just one dimension is near zero.
#[derive(Clone, Copy)]
pub(in crate::contracts) struct Window {
    pub(in crate::contracts) limit: Limits,
    total: Limits,
}

impl Window {
    pub(in crate::contracts) fn new(total: Limits) -> Self {
        Self {
            limit: operation_limits(total),
            total,
        }
    }

    pub(in crate::contracts) fn carry(self, left: Limits) -> Result<Limits, super::Error> {
        let nodes = self
            .limit
            .max_nodes
            .checked_sub(left.max_nodes)
            .ok_or(super::Error::ResourceLimit)?;
        let bytes = self
            .limit
            .max_bytes
            .checked_sub(left.max_bytes)
            .ok_or(super::Error::ResourceLimit)?;
        Ok(Limits {
            max_nodes: self.total.max_nodes - nodes,
            max_bytes: self.total.max_bytes - bytes,
            max_depth: self.total.max_depth,
        })
    }

    pub(super) fn outcome<S, H>(
        self,
        mut outcome: Outcome<S, H>,
    ) -> Result<Outcome<S, H>, super::Error> {
        match &mut outcome {
            Outcome::Continue {
                remaining_limits, ..
            }
            | Outcome::Returned {
                remaining_limits, ..
            }
            | Outcome::Abort {
                remaining_limits, ..
            }
            | Outcome::Revert {
                remaining_limits, ..
            }
            | Outcome::Break {
                remaining_limits, ..
            } => *remaining_limits = self.carry(*remaining_limits)?,
            Outcome::Exception(_) => {}
        }
        Ok(outcome)
    }

    // The checkpoint describes the operation's local limit. Exclude the
    // unused reserve when reporting cumulative work before a failed advance.
    pub(super) fn charged_before(
        self,
        initial: Allowance,
        checkpoint: ae_vm_fate::machine::resources::Checkpoint,
    ) -> Option<(usize, usize)> {
        let (nodes, bytes) = checkpoint.charged_before(initial)?;
        Some((
            nodes.checked_sub(self.total.max_nodes - self.limit.max_nodes)?,
            bytes.checked_sub(self.total.max_bytes - self.limit.max_bytes)?,
        ))
    }
}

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
    fn cumulative_allowance_never_expands_an_operation_or_refreshes_work() {
        let cap = Limits::default();
        let mut left = transaction_limits();
        let total = left;
        for _ in 0..2 {
            let window = Window::new(left);
            assert_eq!(window.limit.max_nodes, cap.max_nodes);
            assert_eq!(window.limit.max_bytes, cap.max_bytes);
            left = window
                .carry(Limits {
                    max_nodes: 0,
                    max_bytes: 0,
                    ..window.limit
                })
                .unwrap();
        }
        assert_eq!(left.max_nodes, total.max_nodes - 2 * cap.max_nodes);
        assert_eq!(left.max_bytes, total.max_bytes - 2 * cap.max_bytes);
        let window = Window::new(Limits {
            max_depth: 9,
            max_nodes: 3,
            max_bytes: cap.max_bytes + 1,
        });
        assert_eq!(window.limit.max_depth, 9);
        assert_eq!(window.limit.max_nodes, 3);
        assert_eq!(window.limit.max_bytes, cap.max_bytes);
        let tail = window
            .carry(Limits {
                max_nodes: 0,
                max_bytes: 0,
                ..window.limit
            })
            .unwrap();
        let next = Window::new(tail);
        assert_eq!(next.limit.max_nodes, 0);
        assert_eq!(next.limit.max_bytes, 1);
        assert!(matches!(
            next.carry(window.limit),
            Err(crate::contracts::Error::ResourceLimit)
        ));
    }

    #[test]
    fn failing_operation_does_not_charge_unavailable_reserve() {
        use ae_vm_fate::machine::resources::{Checkpoint, Phase};
        let total = transaction_limits();
        let step = Window::new(Limits {
            max_nodes: total.max_nodes - 40,
            max_bytes: total.max_bytes - 70,
            ..total
        });
        let mut checkpoint = Checkpoint::new([0; 32], step.limit);
        checkpoint.phase(
            Phase::Instruction,
            Limits {
                max_nodes: step.limit.max_nodes - 2,
                max_bytes: step.limit.max_bytes - 3,
                ..step.limit
            },
        );
        let error = super::super::resource_error(
            crate::contracts::Error::ResourceLimit,
            total,
            20,
            3,
            step,
            checkpoint,
        );
        let crate::contracts::Error::FateResourceLimit(report) = error else {
            panic!()
        };
        assert_eq!(report.charged_before_checkpoint, Some((42, 73)));
        assert_eq!(report.checkpoint, checkpoint);
        assert_eq!(report.allowance_at_run_start, total.into());
    }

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
