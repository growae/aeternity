use super::{DataError, Limits, Value};
use crate::value::CachedValue;
use std::{collections::VecDeque, sync::Arc};

// An instruction and its rollback snapshot have independent stack positions.
// Keep deep values shared until an operand actually becomes the accumulator.
#[derive(Default, Clone, PartialEq, Eq)]
pub struct Operands(VecDeque<Arc<CachedValue>>, Option<Arc<CachedValue>>);

impl std::fmt::Debug for Operands {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Operands").field(&self.0).finish()
    }
}

// Only the opaque signed continuation can hold a list here, across an
// instruction that pushes a local HD without consuming the old top.
impl super::Accumulator {
    pub(crate) fn share_list_top(&mut self) {
        debug_assert!(self.rest.1.is_none() && matches!(self.top, Value::List(_)));
        let list = std::mem::replace(&mut self.top, Value::Void);
        self.rest.1 = Some(Arc::new(CachedValue::new(list)));
    }

    pub(super) fn hold_list(&mut self, cell: Arc<CachedValue>) {
        debug_assert_eq!(self.top, Value::Void);
        debug_assert!(self.rest.1.is_none());
        self.rest.1 = Some(cell);
    }

    pub(crate) fn shared_top(&self) -> Option<&CachedValue> {
        self.rest.1.as_deref()
    }

    pub(crate) fn restore_top(&mut self) {
        if let Some(cell) = self.rest.1.take() {
            debug_assert_eq!(self.top, Value::Void);
            self.top = cell.extract();
        }
    }

    pub(super) fn push_previous(&mut self, previous: Value) {
        if let Some(cell) = self.rest.1.take() {
            debug_assert_eq!(previous, Value::Void);
            self.rest.0.push_front(cell);
        } else if previous != Value::Void || !self.rest.is_empty() {
            self.rest.push_front(previous);
        }
    }
}

impl Operands {
    pub fn len(&self) -> usize {
        self.0.len()
    }
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = &Value> + ExactSizeIterator {
        self.cells().map(CachedValue::get)
    }
    pub(crate) fn cells(
        &self,
    ) -> impl DoubleEndedIterator<Item = &CachedValue> + ExactSizeIterator {
        self.0.iter().map(AsRef::as_ref)
    }
    pub(crate) fn budget(&self, mut limits: Limits) -> Result<Limits, DataError> {
        for cell in self.cells() {
            limits = cell.check(limits).map_err(|_| DataError::ResourceLimit)?;
        }
        Ok(limits)
    }
    pub fn push_front(&mut self, v: Value) {
        self.0.push_front(Arc::new(CachedValue::new(v)));
    }
    // Only admit backing lists with room for one more prefix cell.
    pub(crate) fn pop_list_cell(&mut self) -> Option<Arc<CachedValue>> {
        if self.0.front()?.can_prepend() {
            self.0.pop_front()
        } else {
            None
        }
    }
    pub fn pop_front(&mut self) -> Option<Value> {
        self.0.pop_front().map(CachedValue::extract)
    }

    pub(super) fn discard_front(&mut self, count: usize) {
        self.0.drain(..count.min(self.0.len()));
    }

    pub(super) fn take_nth(&mut self, n: usize) -> Option<Value> {
        debug_assert!(n > 0);
        if n > self.len() {
            self.0.clear();
            return None;
        }
        self.0.drain(..n).next_back().map(CachedValue::extract)
    }

    pub(super) fn push_twice(&mut self, v: Value) {
        let v = Arc::new(CachedValue::new(v));
        self.0.push_front(Arc::clone(&v));
        self.0.push_front(v);
    }
}

impl std::ops::Index<usize> for Operands {
    type Output = Value;
    fn index(&self, index: usize) -> &Value {
        self.0[index].get()
    }
}

impl FromIterator<Value> for Operands {
    fn from_iter<I: IntoIterator<Item = Value>>(values: I) -> Self {
        Self(
            values
                .into_iter()
                .map(CachedValue::new)
                .map(Arc::new)
                .collect(),
            None,
        )
    }
}
impl<const N: usize> From<[Value; N]> for Operands {
    fn from(values: [Value; N]) -> Self {
        values.into_iter().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn held_list_push_preserves_entry_limits_previous_operands_and_failed_gas() {
        use crate::{
            gas::Meter,
            machine::resources::{Allowance, Checkpoint, Phase},
            stack::Accumulator,
        };
        let list = Value::List(vec![
            Value::Tuple(vec![
                Value::String(vec![7; 65]),
                Value::Void
            ]);
            4
        ]);
        for rest in [
            Operands::default(),
            Operands::from([Value::Void, Value::Boolean(true)]),
        ] {
            let original = Accumulator {
                top: list.clone(),
                rest,
            };
            let mut entry = original.clone();
            entry.share_list_top();
            assert_eq!(format!("{entry:?}"), format!("{original:?}"));
            let cell = entry.shared_top().unwrap();
            for (max_depth, max_nodes, max_bytes) in [
                (2, 13, 260),
                (1, 13, 260),
                (2, 12, 260),
                (2, 13, 259),
                (0, 0, 0),
            ] {
                let limits = Limits {
                    max_depth,
                    max_nodes,
                    max_bytes,
                };
                let mut plain = Checkpoint::new([0; 32], limits);
                let mut shared = plain;
                let phase = Phase::Accumulator(0);
                assert_eq!(
                    shared.cached(phase, cell, limits).map(Allowance::from),
                    plain
                        .value(phase, &original.top, limits)
                        .map(Allowance::from)
                );
                assert_eq!(shared, plain);
            }
            for max_nodes in 0..=4 {
                for gas in [0, 20] {
                    let meter = Meter {
                        gas: gas.into(),
                        created_cells: 0.into(),
                        protocol: 4,
                        metering_floor: None,
                    };
                    let mut m = meter.clone();
                    let mut n = meter;
                    let mut plain = original.clone();
                    let mut shared = entry.clone();
                    let limits = Limits {
                        max_nodes,
                        ..Limits::default()
                    };
                    let head = Value::String(vec![5; 64]);
                    assert_eq!(
                        shared.push(head.clone(), &mut m, limits),
                        plain.push(head, &mut n, limits)
                    );
                    if shared.shared_top().is_none() {
                        assert!(std::ptr::eq(cell.get(), &shared.rest[0]));
                    }
                    shared.restore_top();
                    assert_eq!(plain, shared);
                    assert_eq!(m, n);
                }
            }
            entry.restore_top();
            assert_eq!(original, entry);
        }
    }

    #[test]
    fn saved_values_survive_pop_drop_and_mutation_in_another_snapshot() {
        let list = Value::List(vec![Value::String(vec![1; 4]); 5]);
        let original = Operands::from([Value::Void, list.clone(), Value::Boolean(false)]);
        let mut work = original.clone();
        assert!(std::ptr::eq(&original[1], &work[1]));
        let Value::List(mut taken) = work.take_nth(2).unwrap() else {
            panic!()
        };
        taken.clear();
        assert_eq!(original[1], list);
        assert!(std::ptr::eq(&original[2], &work[0]));
        work.push_twice(list.clone());
        assert!(std::ptr::eq(&work[0], &work[1]));
        assert_eq!(work.pop_front(), Some(list.clone()));
        assert_eq!(work[0], list);
        assert_eq!(work.take_nth(3), None);
        assert!(work.is_empty());
        assert_eq!(original.len(), 3);
    }

    #[test]
    fn local_call_saves_the_original_suffix_and_shares_nested_values() {
        use crate::{gas::Meter, stack::Accumulator};

        // Compare with dropping the arguments and saving the promoted top.
        // Include short pre-Iris stacks, zero arguments and embedded Void.
        for length in 0..=5 {
            for mask in 0..(1 << (length + 1)) {
                let item = |i: usize| {
                    if mask & (1 << i) == 0 {
                        Value::Void
                    } else {
                        Value::List(vec![Value::Integer(i.into()); 8])
                    }
                };
                let entry = Accumulator {
                    top: item(0),
                    rest: (1..=length).map(item).collect(),
                };
                for count in 0..=length + 2 {
                    let mut meter = Meter {
                        gas: 100.into(),
                        created_cells: 1.into(),
                        protocol: 4,
                        metering_floor: None,
                    };
                    let mut expected_meter = meter.clone();
                    let mut expected = entry.clone();
                    expected.drop_n(count, &mut expected_meter);
                    if expected.top != Value::Void {
                        expected.rest.push_front(expected.top);
                    }
                    let mut callee = entry.clone();
                    let saved = callee.save_caller(count, &mut meter);
                    assert_eq!(callee, Accumulator::default());
                    assert_eq!(meter, expected_meter);
                    assert_eq!(saved, expected.rest);
                    for (a, b) in saved.iter().rev().zip(entry.rest.iter().rev()) {
                        assert!(std::ptr::eq(a, b));
                    }
                }
            }
        }
    }

    #[test]
    fn saved_operand_costs_follow_values_across_stack_positions_and_limits() {
        use crate::machine::resources::{Allowance, Checkpoint, Phase};
        let item = Value::List(vec![
            Value::Tuple(vec![
                Value::String(vec![7; 3]),
                Value::Void
            ]);
            2
        ]);
        let mut stack = Operands::default();
        stack.push_twice(item.clone());
        let snapshot = stack.clone();
        let before = format!("{snapshot:?}");
        let measure = |s: &Operands, limits, cached: bool| {
            let mut cp = Checkpoint::new([1; 32], limits);
            let result = s.cells().enumerate().try_fold(limits, |left, (i, v)| {
                let phase = Phase::Accumulator(i + 1);
                if cached {
                    cp.cached(phase, v, left)
                } else {
                    cp.value(phase, v.get(), left)
                }
            });
            (result.map(Allowance::from), cp)
        };
        let full = Limits {
            max_depth: 2,
            max_nodes: 14,
            max_bytes: 12,
        };
        let exact = measure(&stack, full, true);
        assert_eq!(exact, measure(&stack, full, false));
        let left = exact.0.unwrap();
        assert_eq!((left.nodes, left.bytes), (0, 0));
        assert_eq!(stack.pop_front(), Some(item));
        stack.push_front(Value::String(vec![0; 1]));
        stack.push_front(Value::Void);
        for current in [&snapshot, &stack] {
            for max_depth in 0..=3 {
                for max_nodes in 0..=15 {
                    for max_bytes in 0..=13 {
                        let limits = Limits {
                            max_depth,
                            max_nodes,
                            max_bytes,
                        };
                        let expected = measure(current, limits, false);
                        assert_eq!(measure(current, limits, true), expected);
                        assert_eq!(current.budget(limits).map(Allowance::from), expected.0);
                    }
                }
            }
        }
        assert_eq!(before, format!("{snapshot:?}"));
        assert_ne!(stack, snapshot);
    }
}
