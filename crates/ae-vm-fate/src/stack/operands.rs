use super::Value;
use std::{collections::VecDeque, sync::Arc};

// An instruction and its rollback snapshot have independent stack positions.
// Keep deep values shared until an operand actually becomes the accumulator.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Operands(VecDeque<Arc<Value>>);

impl Operands {
    pub fn len(&self) -> usize {
        self.0.len()
    }
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = &Value> + ExactSizeIterator {
        self.0.iter().map(AsRef::as_ref)
    }
    pub fn push_front(&mut self, v: Value) {
        self.0.push_front(Arc::new(v));
    }
    pub fn pop_front(&mut self) -> Option<Value> {
        self.0.pop_front().map(Arc::unwrap_or_clone)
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
        self.0.drain(..n).next_back().map(Arc::unwrap_or_clone)
    }

    pub(super) fn push_twice(&mut self, v: Value) {
        let v = Arc::new(v);
        self.0.push_front(Arc::clone(&v));
        self.0.push_front(v);
    }
}

impl std::ops::Index<usize> for Operands {
    type Output = Value;
    fn index(&self, index: usize) -> &Value {
        &self.0[index]
    }
}

impl FromIterator<Value> for Operands {
    fn from_iter<I: IntoIterator<Item = Value>>(values: I) -> Self {
        Self(values.into_iter().map(Arc::new).collect())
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
}
