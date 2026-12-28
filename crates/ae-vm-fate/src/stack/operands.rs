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
}
