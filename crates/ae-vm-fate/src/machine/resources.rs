// Bounded operational diagnostics. These checkpoints never debit gas or caller quotas.
use super::{program::Cursor, *};
use num_traits::ToPrimitive;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Allowance {
    pub depth: usize,
    pub nodes: usize,
    pub bytes: usize,
}
impl From<Limits> for Allowance {
    fn from(limits: Limits) -> Self {
        Self {
            depth: limits.max_depth,
            nodes: limits.max_nodes,
            bytes: limits.max_bytes,
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Site {
    Setup,
    Advance,
    ProtectedUnwind,
    BlockJump,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    Setup,
    Environment,
    Session,
    Cursor,
    Accumulator(usize),
    MemoryKey(usize),
    MemoryValue(usize),
    Operand(usize),
    Instruction,
    HostStore,
    Finalize,
    AdvanceLimit,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Location {
    pub contract: [u8; 32],
    pub function: Option<[u8; 4]>,
    pub block: Option<u64>,
    pub instruction: Option<usize>,
    pub opcode: Option<Opcode>,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Checkpoint {
    pub site: Site,
    pub phase: Phase,
    pub location: Location,
    // Remaining allowance before the named operation, not after a failed walk.
    pub allowance: Allowance,
    // Observed local walk detail where available; None explicitly means unknown.
    // Arithmetic failures retain only the prior representable byte count.
    pub value_walk: Option<value::ResourceFailure>,
}
impl Checkpoint {
    pub fn new(contract: [u8; 32], limits: Limits) -> Self {
        Self {
            site: Site::Setup,
            phase: Phase::Setup,
            location: Location {
                contract,
                function: None,
                block: None,
                instruction: None,
                opcode: None,
            },
            allowance: limits.into(),
            value_walk: None,
        }
    }
    pub fn at_cursor(contract: [u8; 32], cursor: &Cursor, limits: Limits) -> Self {
        let mut out = Self::new(contract, limits);
        out.site = Site::Advance;
        out.location.function = match &cursor.function {
            Value::String(id) => id.as_slice().try_into().ok(),
            _ => None,
        };
        out.location.block = match &cursor.block {
            Value::Integer(n) => n.to_u64(),
            _ => None,
        };
        out.location.instruction = Some(cursor.instruction);
        out
    }
    pub fn phase(&mut self, phase: Phase, limits: Limits) {
        self.phase = phase;
        self.allowance = limits.into();
        self.value_walk = None;
    }
    // Charged caller units at this checkpoint. They are not RSS or total visits;
    // work within the failing operation is excluded and may be partly unknown.
    pub fn charged_before(&self, initial: Allowance) -> Option<(usize, usize)> {
        Some((
            initial.nodes.checked_sub(self.allowance.nodes)?,
            initial.bytes.checked_sub(self.allowance.bytes)?,
        ))
    }
    pub(crate) fn cached(
        &mut self,
        phase: Phase,
        cell: &value::CachedValue,
        limits: Limits,
    ) -> Result<Limits, DataError> {
        self.walk(phase, limits, |limits| cell.check(limits))
    }
    pub(crate) fn value(
        &mut self,
        phase: Phase,
        value: &Value,
        limits: Limits,
    ) -> Result<Limits, DataError> {
        self.walk(phase, limits, |limits| {
            value::check_limits_detailed(value, limits)
        })
    }
    fn walk(
        &mut self,
        phase: Phase,
        limits: Limits,
        check: impl FnOnce(Limits) -> Result<Limits, value::ResourceFailure>,
    ) -> Result<Limits, DataError> {
        self.phase(phase, limits);
        check(limits).map_err(|detail| {
            self.value_walk = Some(detail);
            DataError::ResourceLimit
        })
    }
}
