use super::{
    DataError, Limits, Register, Value,
    resources::{Checkpoint, Phase},
};
use std::{
    collections::BTreeMap,
    fmt,
    sync::{Arc, OnceLock},
};

// A step retains its entry state for rollback. Share immutable register values
// across steps and saved frames, copying only the index on the first write.
#[derive(Clone, Default)]
pub struct Memory(Arc<BTreeMap<Register, Arc<Cell>>>);

struct Cell {
    value: Value,
    cost: OnceLock<Cost>,
}

struct Cost {
    admitted_depth: usize,
    nodes: usize,
    bytes: usize,
}

impl Cost {
    fn charge(&self, limits: Limits) -> Option<Limits> {
        if limits.max_depth < self.admitted_depth {
            return None;
        }
        Some(Limits {
            max_nodes: limits.max_nodes.checked_sub(self.nodes)?,
            max_bytes: limits.max_bytes.checked_sub(self.bytes)?,
            ..limits
        })
    }
}

impl Cell {
    fn charge(
        &self,
        checkpoint: &mut Checkpoint,
        index: usize,
        limits: Limits,
    ) -> Result<Limits, DataError> {
        let phase = Phase::MemoryValue(index);
        if let Some(rest) = self.cost.get().and_then(|cost| cost.charge(limits)) {
            checkpoint.phase(phase, limits);
            return Ok(rest);
        }
        // Only reuse a successful walk when the entire value still fits. Smaller
        // budgets need the original walk to report the exact first failure.
        let rest = checkpoint.value(phase, &self.value, limits)?;
        self.cost.get_or_init(|| Cost {
            admitted_depth: limits.max_depth,
            nodes: limits.max_nodes - rest.max_nodes,
            bytes: limits.max_bytes - rest.max_bytes,
        });
        Ok(rest)
    }
}

impl Memory {
    pub fn iter(&self) -> impl Iterator<Item = (&Register, &Value)> {
        self.0.iter().map(|(key, cell)| (key, &cell.value))
    }

    pub fn keys(&self) -> impl Iterator<Item = &Register> {
        self.0.keys()
    }

    pub fn get(&self, key: &Register) -> Option<&Value> {
        self.0.get(key).map(|cell| &cell.value)
    }

    pub fn insert(&mut self, key: Register, value: Value) {
        let cell = Cell {
            value,
            cost: OnceLock::new(),
        };
        Arc::make_mut(&mut self.0).insert(key, Arc::new(cell));
    }

    pub(super) fn charge(
        &self,
        checkpoint: &mut Checkpoint,
        mut limits: Limits,
    ) -> Result<Limits, DataError> {
        for (index, (key, cell)) in self.0.iter().enumerate() {
            let (Register::Argument(k) | Register::Variable(k)) = key;
            limits = checkpoint.value(Phase::MemoryKey(index), k, limits)?;
            limits = cell.charge(checkpoint, index, limits)?;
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
}
