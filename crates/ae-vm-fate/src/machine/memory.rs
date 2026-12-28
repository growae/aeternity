use super::{
    DataError, Limits, Operand, Register, Sign, Value,
    resources::{Checkpoint, Phase},
    value::CachedValue,
};
use std::{collections::BTreeMap, fmt, sync::Arc};

// A step retains its entry state for rollback. Share immutable register values
// across steps and saved frames, copying only the index on the first write.
#[derive(Clone, Default)]
pub struct Memory(Arc<BTreeMap<Register, Arc<CachedValue>>>);

impl Memory {
    pub fn iter(&self) -> impl Iterator<Item = (&Register, &Value)> {
        self.0.iter().map(|(key, cell)| (key, cell.get()))
    }

    pub fn keys(&self) -> impl Iterator<Item = &Register> {
        self.0.keys()
    }

    pub fn get(&self, key: &Register) -> Option<&Value> {
        self.0.get(key).map(|cell| cell.get())
    }

    pub fn insert(&mut self, key: Register, value: Value) {
        self.insert_cell(key, CachedValue::new(value));
    }

    pub(super) fn insert_cell(&mut self, key: Register, value: CachedValue) {
        Arc::make_mut(&mut self.0).insert(key, Arc::new(value));
    }

    pub(super) fn local_key(operand: &Operand) -> Option<Register> {
        Some(match operand {
            Operand::Argument(k) => Register::Argument(k.clone()),
            Operand::Variable(Value::Integer(n)) if n.sign() == Sign::Minus => return None,
            Operand::Variable(k) => Register::Variable(k.clone()),
            _ => return None,
        })
    }

    // Only local lists have an immutable view. Leave stack pops, persistent
    // variables and all unsuccessful lookups to the ordinary operand reader.
    pub(super) fn list_operand(&self, operand: &Operand) -> Option<(Register, Arc<CachedValue>)> {
        let key = Self::local_key(operand)?;
        let cell = self.0.get(&key)?;
        cell.is_list().then(|| (key, Arc::clone(cell)))
    }

    pub(super) fn budget(&self, mut limits: Limits) -> Result<Limits, DataError> {
        for (key, cell) in self.0.iter() {
            let (Register::Argument(k) | Register::Variable(k)) = key;
            limits = super::value::check_limits(k, limits)?;
            limits = cell.check(limits).map_err(|_| DataError::ResourceLimit)?;
        }
        Ok(limits)
    }

    pub(super) fn read(
        &self,
        key: &Register,
        remaining: &mut Limits,
    ) -> Result<Option<&Value>, DataError> {
        let Some(cell) = self.0.get(key) else {
            return Ok(None);
        };
        *remaining = cell
            .check(*remaining)
            .map_err(|_| DataError::ResourceLimit)?;
        Ok(Some(cell.get()))
    }

    pub(super) fn charge(
        &self,
        checkpoint: &mut Checkpoint,
        mut limits: Limits,
    ) -> Result<Limits, DataError> {
        for (index, (key, cell)) in self.0.iter().enumerate() {
            let (Register::Argument(k) | Register::Variable(k)) = key;
            limits = checkpoint.value(Phase::MemoryKey(index), k, limits)?;
            limits = checkpoint.cached(Phase::MemoryValue(index), cell, limits)?;
        }
        Ok(limits)
    }
}

impl FromIterator<(Register, Value)> for Memory {
    fn from_iter<T: IntoIterator<Item = (Register, Value)>>(iter: T) -> Self {
        let mut memory = Self::default();
        for (key, value) in iter {
            memory.insert(key, value);
        }
        memory
    }
}

// Charging an entry must be invisible to callers comparing or inspecting it.
impl PartialEq for Memory {
    fn eq(&self, other: &Self) -> bool {
        self.iter().eq(other.iter())
    }
}
impl Eq for Memory {}
impl fmt::Debug for Memory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_map().entries(self.iter()).finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::machine::resources::Allowance;

    fn key(i: usize) -> Register {
        Register::Argument(Value::Integer(i.into()))
    }

    fn sample() -> Memory {
        [
            (key(0), Value::Boolean(false)),
            (
                key(1),
                Value::List(vec![Value::Tuple(vec![Value::String(vec![1; 5])]); 4]),
            ),
        ]
        .into_iter()
        .collect()
    }

    #[test]
    fn a_write_keeps_the_entry_and_shares_untouched_registers() {
        let original = sample();
        let mut target = original.clone();
        assert!(Arc::ptr_eq(&original.0, &target.0));
        target.insert(key(0), Value::Boolean(true));
        assert_ne!(original, target);
        assert_eq!(original.get(&key(0)), Some(&Value::Boolean(false)));
        assert!(std::ptr::eq(
            original.get(&key(1)).unwrap(),
            target.get(&key(1)).unwrap()
        ));
        target.insert(key(1), Value::Void);
        assert_eq!(original, sample());
        assert_eq!(target.get(&key(1)), Some(&Value::Void));
    }

    #[test]
    fn repeated_charges_preserve_the_exact_budget_and_first_failure() {
        let memory = sample();
        let before = format!("{memory:?}");
        let check = |memory: &Memory, limits| {
            let mut checkpoint = Checkpoint::new([0; 32], limits);
            let outcome = memory.charge(&mut checkpoint, limits).map(Allowance::from);
            (outcome, checkpoint)
        };
        let full = Limits {
            max_depth: 2,
            max_nodes: 12,
            max_bytes: 21,
        };
        let exact = check(&memory, full);
        let rest = exact.0.unwrap();
        assert_eq!((rest.nodes, rest.bytes), (0, 0));
        assert_eq!(check(&memory.clone(), full), exact);
        for limits in [
            Limits {
                max_depth: 1,
                ..full
            },
            Limits {
                max_nodes: 11,
                ..full
            },
            Limits {
                max_bytes: 20,
                ..full
            },
            Limits {
                max_nodes: 2,
                ..full
            },
        ] {
            let cold = check(&sample(), limits);
            assert_eq!(cold.0, Err(DataError::ResourceLimit));
            assert_eq!(check(&memory, limits), cold);
            assert!(cold.1.value_walk.is_some());
        }
        let mut changed = memory.clone();
        changed.insert(key(1), Value::String(vec![0; 40]));
        assert_eq!(check(&changed, full).0, Err(DataError::ResourceLimit));
        assert_eq!(check(&memory, full), exact);
        assert_eq!(memory, sample());
        assert_eq!(before, format!("{memory:?}"));
    }

    #[test]
    fn register_reads_debit_each_alias_and_failed_reads_preserve_the_allowance() {
        let memory = sample();
        let mut updated = memory.clone();
        let exact = Limits {
            max_depth: 2,
            max_nodes: 9,
            max_bytes: 20,
        };
        let mut limits = Limits {
            max_nodes: 18,
            max_bytes: 40,
            ..exact
        };
        assert_eq!(
            memory.read(&key(1), &mut limits).unwrap(),
            memory.get(&key(1))
        );
        let after = Allowance::from(limits);
        assert_eq!(after, Allowance::from(exact));
        assert_eq!(updated.read(&key(2), &mut limits).unwrap(), None);
        assert_eq!(Allowance::from(limits), after);
        updated.insert(key(1), Value::String(vec![7; 21]));
        assert_eq!(
            updated.read(&key(1), &mut limits),
            Err(DataError::ResourceLimit)
        );
        assert_eq!(Allowance::from(limits), after);
        memory.read(&key(1), &mut limits).unwrap().unwrap();
        assert_eq!((limits.max_nodes, limits.max_bytes), (0, 0));
        let mut shallow = Limits {
            max_depth: 1,
            ..exact
        };
        assert_eq!(
            memory.read(&key(1), &mut shallow),
            Err(DataError::ResourceLimit)
        );
        assert_eq!((shallow.max_nodes, shallow.max_bytes), (9, 20));
        let full = Limits {
            max_depth: 2,
            max_nodes: 12,
            max_bytes: 21,
        };
        let rest = memory.budget(full).unwrap();
        assert_eq!((rest.max_nodes, rest.max_bytes), (0, 0));
        assert!(matches!(
            updated.budget(full),
            Err(DataError::ResourceLimit)
        ));
    }
}
