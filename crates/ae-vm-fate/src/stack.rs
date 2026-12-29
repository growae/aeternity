// aefa_engine_state accumulator helpers and aefa_fate:pop_n, fa2a6d7.
// Copyright (c) 2019, Aeternity Anstalt. ISC notice in repository LICENSE.
use crate::{
    Error as DataError, Limits,
    gas::{self, Meter},
    value::{self, Value},
};
use num_bigint::BigInt;
use num_traits::ToPrimitive;
mod operands;
pub use operands::Operands;

#[derive(Clone, PartialEq, Eq)]
pub struct Accumulator {
    pub top: Value,
    // Front is immediately below top, matching the original Erlang list.
    pub rest: Operands,
}
impl std::fmt::Debug for Accumulator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let top = self.shared_top().map_or(&self.top, value::CachedValue::get);
        f.debug_struct("Accumulator")
            .field("top", top)
            .field("rest", &self.rest)
            .finish()
    }
}
impl Default for Accumulator {
    fn default() -> Self {
        Self {
            top: Value::Void,
            rest: Operands::default(),
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    Data(DataError),
    OutOfGas,
    EmptyStack,
    // The original dup helper throws add_engine_state, without a state.
    InvalidDuplicateIndex,
    ReferenceException(&'static str),
}
// OutOfGas and EmptyStack must pass through the VM's abort handler, which
// replaces available gas with the caller's reserved gas from its call stack.
// This accumulator layer preserves the pre-abort meter; it does not own that
// call stack. Detached DUP errors and native exceptions do not take this path.
impl From<DataError> for Error {
    fn from(e: DataError) -> Self {
        Self::Data(e)
    }
}
impl Accumulator {
    pub fn pop(&mut self, meter: &mut Meter) -> Result<Value, Error> {
        if self.top == Value::Void && self.rest.is_empty() && meter.protocol >= 5 {
            return Err(Error::EmptyStack);
        }
        let next = self.rest.pop_front().unwrap_or(Value::Void);
        meter.created_cells -= 1;
        Ok(std::mem::replace(&mut self.top, next))
    }
    pub fn push(&mut self, value: Value, meter: &mut Meter, limits: Limits) -> Result<(), Error> {
        let remaining = value::check_limits(&value, limits)?;
        self.push_checked(|acc| acc.top = value, meter, remaining)
    }
    pub(crate) fn push_list(
        &mut self,
        cell: &std::sync::Arc<value::CachedValue>,
        meter: &mut Meter,
        limits: Limits,
        hold: bool,
    ) -> Result<(), Error> {
        let remaining = cell.check(limits).map_err(|_| DataError::ResourceLimit)?;
        self.push_checked(
            |acc| {
                if hold && cell.can_prepend() {
                    acc.hold_list(cell.clone());
                } else {
                    acc.top = cell.copy_list();
                }
            },
            meter,
            remaining,
        )
    }
    fn push_checked(
        &mut self,
        install: impl FnOnce(&mut Self),
        meter: &mut Meter,
        remaining: Limits,
    ) -> Result<(), Error> {
        if self.rest.len() >= remaining.max_nodes {
            return Err(DataError::ResourceLimit.into());
        }
        let previous = std::mem::replace(&mut self.top, Value::Void);
        self.push_previous(previous);
        install(self);
        new_cell(meter)
    }
    pub fn duplicate(
        &mut self,
        index: &Value,
        meter: &mut Meter,
        limits: Limits,
    ) -> Result<(), Error> {
        let n = if let Value::Integer(n) = index {
            n.to_usize()
        } else {
            None
        };
        let valid = n.is_some_and(|n| n <= self.rest.len() && (n > 0 || self.top != Value::Void));
        if !valid && meter.protocol >= 5 {
            return Err(Error::InvalidDuplicateIndex);
        }
        let n = match (index, n) {
            (Value::Integer(_), Some(n)) if n <= self.rest.len() => n,
            (Value::Integer(_), _) => return Err(Error::ReferenceException("function_clause")),
            _ => return Err(Error::ReferenceException("badarith")),
        };
        let selected = if n == 0 { &self.top } else { &self.rest[n - 1] };
        let remaining = value::check_limits(selected, limits)?;
        let remaining = value::check_limits(&self.top, remaining)?;
        if self
            .rest
            .len()
            .checked_add(2)
            .ok_or(DataError::ResourceLimit)?
            > remaining.max_nodes
        {
            return Err(DataError::ResourceLimit.into());
        }
        let selected = selected.clone();
        let previous = std::mem::replace(&mut self.top, selected);
        // get_n returns the complete original [top | rest]; dup then prefixes
        // top again. Preserve both copies despite charging just one new cell.
        self.rest.push_twice(previous);
        new_cell(meter)
    }
    pub fn pop_n(
        &mut self,
        n: usize,
        meter: &mut Meter,
        limits: Limits,
    ) -> Result<Vec<Value>, Error> {
        // From Iris only a terminal Void signals an empty stack. If a
        // pop will fail, preserve the preceding pops in the abort state
        // without reserving a tuple or variant that cannot exist.
        if meter.protocol >= 5 && n > self.rest.len() {
            let last_void = self
                .rest
                .cells()
                .next_back()
                .map_or(self.top == Value::Void, value::CachedValue::is_void);
            let available = self.rest.len() + usize::from(!last_void);
            if n > available {
                *self = Self::default();
                meter.created_cells -= BigInt::from(available);
                return Err(Error::EmptyStack);
            }
        }
        if n > limits.max_nodes {
            return Err(DataError::ResourceLimit.into());
        }
        let mut values = Vec::with_capacity(n);
        for _ in 0..n {
            values.push(self.pop(meter)?);
        }
        values.reverse();
        Ok(values)
    }
    pub fn drop_n(&mut self, n: usize, meter: &mut Meter) {
        if n == 0 {
            return;
        }
        self.top = self.rest.take_nth(n).unwrap_or(Value::Void);
        meter.created_cells -= BigInt::from(n);
    }

    // A local CALL saves the stack below its arguments until RETURN.
    // Keep the caller's next operand shared with the rollback snapshot
    // instead of cloning an entire value into top just to push it back.
    pub(crate) fn save_caller(&mut self, n: usize, meter: &mut Meter) -> Operands {
        let Self { top, mut rest } = std::mem::take(self);
        if n == 0 {
            if top != Value::Void {
                rest.push_front(top);
            }
        } else {
            rest.discard_front(n - 1);
            // As in drop_n followed by saving top, omit only a Void at
            // the promoted position. Deeper Void operands remain visible.
            // A pending CONS already proves the top is non-void. Looking
            // through the public index here would copy the entire prefix.
            if rest.cells().next().is_some_and(value::CachedValue::is_void) {
                rest.discard_front(1);
            }
            meter.created_cells -= BigInt::from(n);
        }
        rest
    }
}
fn new_cell(meter: &mut Meter) -> Result<(), Error> {
    // The original helper publishes the new cell count before checking gas.
    // A failed instruction therefore carries changed stack/count diagnostics.
    match meter.new_cells(1.into()) {
        Ok(()) => Ok(()),
        Err(gas::Error::OutOfGas) => {
            meter.created_cells += 1;
            Err(Error::OutOfGas)
        }
        Err(_) => unreachable!("new_cells performs only integer arithmetic and gas charging"),
    }
}
