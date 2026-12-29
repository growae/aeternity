// Operational value-graph accounting, independent of consensus gas and codecs.
use super::{ObjectPayload, Value};
use crate::{Budget, Error, Limits, types::Type};
use std::{
    fmt,
    sync::{Arc, OnceLock},
};

// This also admits runtime-only and non-serializable values. Encoding a value
// merely to bound a copy would incorrectly reject such intermediate states.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResourceDimension {
    Depth,
    Nodes,
    Bytes,
    Arithmetic,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResourceFailure {
    pub dimension: ResourceDimension,
    pub visited_nodes: usize,
    // For Arithmetic, the failed sum/conversion is unrepresentable; this is
    // only the prior representable local byte count, not the attempted total.
    pub attempted_bytes: usize,
    pub depth: usize,
}

// A rollback snapshot and the running machine can hold the same immutable
// operand. Its cached cost is independent of stack position and register key.
pub(crate) struct CachedValue {
    value: Contents,
    cost: OnceLock<Cost>,
}

// A successor shares only the elements, never an earlier register's full
// materialization. An old snapshot can be read even after the next CONS.
struct Prefix {
    head: Value,
    rest: Option<Arc<Prefix>>,
    len: u8,
    tail_cost: Option<Cost>,
}

enum Contents {
    Owned(Value),
    // A bounded prefix of CONS cells can share an immutable flat list.
    // Materializing a view never fills the caches of its predecessors.
    Cons {
        prefix: Arc<Prefix>,
        tail: Arc<CachedValue>,
        full: OnceLock<Box<Value>>,
    },
    // TL can advance over one immutable list without copying every remaining
    // element on every step. Always point to the original list, never another
    // slice. General-purpose register readers still see an ordinary Value.
    Tail {
        source: Arc<CachedValue>,
        start: usize,
        full: OnceLock<Box<Value>>,
    },
}

#[derive(Clone, Copy)]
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

impl CachedValue {
    pub(crate) fn new(value: Value) -> Self {
        Self {
            value: Contents::Owned(value),
            cost: OnceLock::new(),
        }
    }
    pub(crate) fn cons(head: Value, tail: Arc<Self>) -> Self {
        debug_assert!(tail.can_prepend());
        let tail_cost = tail.cost.get().copied();
        let (rest, len, tail) = match &tail.value {
            Contents::Cons { prefix, tail, .. } => {
                (Some(prefix.clone()), prefix.len + 1, tail.clone())
            }
            _ => (None, 1, tail),
        };
        Self {
            value: Contents::Cons {
                prefix: Arc::new(Prefix {
                    head,
                    rest,
                    len,
                    tail_cost,
                }),
                tail,
                full: OnceLock::new(),
            },
            cost: OnceLock::new(),
        }
    }
    pub(crate) fn owned_list(&self) -> Option<&[Value]> {
        match &self.value {
            Contents::Owned(Value::List(values)) => Some(values),
            _ => None,
        }
    }
    pub(crate) fn is_void(&self) -> bool {
        matches!(self.value, Contents::Owned(Value::Void))
    }
    pub(crate) fn is_list(&self) -> bool {
        matches!(
            self.value,
            Contents::Owned(Value::List(_)) | Contents::Tail { .. } | Contents::Cons { .. }
        )
    }
    // Flatten periodically to bound retained prefixes and recursive Arc drops,
    // independently of the length of the logical list.
    pub(crate) fn can_prepend(&self) -> bool {
        const MAX_PREFIX: u8 = 32;
        match &self.value {
            Contents::Owned(Value::List(_)) => true,
            Contents::Cons { prefix, .. } => prefix.len < MAX_PREFIX,
            _ => false,
        }
    }

    fn cons_items(&self) -> impl Iterator<Item = &Value> {
        let Contents::Cons { prefix, tail, .. } = &self.value else {
            unreachable!()
        };
        std::iter::successors(Some(prefix.as_ref()), |node| node.rest.as_deref())
            .map(|node| &node.head)
            .chain(tail.owned_list().unwrap())
    }

    pub(crate) fn copy_list(&self) -> Value {
        if let Contents::Cons { prefix, tail, .. } = &self.value {
            let len = usize::from(prefix.len) + tail.owned_list().unwrap().len();
            let mut items = Vec::with_capacity(len);
            items.extend(self.cons_items().cloned());
            Value::List(items)
        } else {
            Value::List(self.list().unwrap().to_vec())
        }
    }
    pub(crate) fn get(&self) -> &Value {
        match &self.value {
            Contents::Owned(v) => v,
            Contents::Tail { full, .. } | Contents::Cons { full, .. } => {
                full.get_or_init(|| Box::new(self.copy_list()))
            }
        }
    }
    // Inspect a local list without flattening a pending CONS prefix.
    pub(crate) fn list_front(&self) -> (Option<&Value>, usize) {
        if let Contents::Cons { prefix, tail, .. } = &self.value {
            (
                Some(&prefix.head),
                usize::from(prefix.len) + tail.owned_list().unwrap().len(),
            )
        } else {
            let items = self.list().expect("list operand");
            (items.first(), items.len())
        }
    }
    pub(crate) fn list(&self) -> Option<&[Value]> {
        match &self.value {
            Contents::Owned(_) => self.owned_list(),
            Contents::Cons { .. } => match self.get() {
                Value::List(values) => Some(values),
                _ => unreachable!(),
            },
            Contents::Tail { source, start, .. } => Some(&source.list().unwrap()[*start..]),
        }
    }
    pub(crate) fn tail(self: &Arc<Self>) -> Option<Self> {
        if let Contents::Cons { prefix, tail, .. } = &self.value {
            if let Some(rest) = &prefix.rest {
                return Some(Self {
                    value: Contents::Cons {
                        prefix: rest.clone(),
                        tail: tail.clone(),
                        full: OnceLock::new(),
                    },
                    cost: prefix.tail_cost.map(OnceLock::from).unwrap_or_default(),
                });
            }
            let Some(cost) = tail.cost.get() else {
                return Some(Self::new(tail.get().clone()));
            };
            return Some(Self {
                value: Contents::Tail {
                    source: Arc::clone(tail),
                    start: 0,
                    full: OnceLock::new(),
                },
                cost: OnceLock::from(*cost),
            });
        }
        let (first, rest) = self.list()?.split_first()?;
        let owned = || Self::new(Value::List(rest.to_vec()));
        let Some(cost) = self.cost.get() else {
            return Some(owned());
        };
        // The list node and depth of every retained term are unchanged. Remove
        // only the first subtree's charge, keeping the conservative depth bound.
        let Ok(left) = check_limits_detailed(
            first,
            Limits {
                max_depth: cost.admitted_depth,
                max_nodes: cost.nodes,
                max_bytes: cost.bytes,
            },
        ) else {
            return Some(owned());
        };
        let (source, start) = match &self.value {
            Contents::Cons { .. } => unreachable!(),
            Contents::Owned(_) => (self, 1),
            Contents::Tail { source, start, .. } => (source, start + 1),
        };
        // Detach geometrically and release a large discarded prefix promptly,
        // even if most of the list consisted of one very large element.
        let original = source.cost.get().unwrap();
        let value = if start >= rest.len()
            || left.max_nodes < original.nodes.div_ceil(2)
            || left.max_bytes < original.bytes.div_ceil(2)
        {
            Contents::Owned(Value::List(rest.to_vec()))
        } else {
            Contents::Tail {
                source: Arc::clone(source),
                start,
                full: OnceLock::new(),
            }
        };
        Some(Self {
            value,
            cost: OnceLock::from(Cost {
                admitted_depth: cost.admitted_depth,
                nodes: left.max_nodes,
                bytes: left.max_bytes,
            }),
        })
    }
    pub(crate) fn extract(self: Arc<Self>) -> Value {
        match Arc::try_unwrap(self) {
            Ok(Self {
                value: Contents::Owned(value),
                ..
            }) => value,
            Ok(mut cell) => {
                let (Contents::Cons { full, .. } | Contents::Tail { full, .. }) = &mut cell.value
                else {
                    unreachable!()
                };
                full.take().map_or_else(|| cell.copy_list(), |value| *value)
            }
            Err(shared) if shared.is_list() => shared.copy_list(),
            Err(shared) => shared.get().clone(),
        }
    }
    pub(crate) fn check(&self, limits: Limits) -> Result<Limits, ResourceFailure> {
        if let Some(rest) = self.cost.get().and_then(|cost| cost.charge(limits)) {
            return Ok(rest);
        }
        // A smaller budget needs the original traversal for exact first-failure
        // diagnostics. Never record a partial walk as the cost of a value.
        let rest = match &self.value {
            Contents::Owned(v) => check_limits_detailed(v, limits)?,
            Contents::Cons { prefix, .. } => {
                // The tail's list root and child depths are unchanged. Only
                // the head is new. On any failure, walk in logical list order
                // to recover the exact first failing node, depth and bytes.
                let charged = prefix
                    .tail_cost
                    .and_then(|cost| cost.charge(limits))
                    .and_then(|left| checked_walk(left, |walk| walk.value(&prefix.head, 1)).ok());
                if let Some(left) = charged {
                    left
                } else {
                    checked_walk(limits, |walk| {
                        walk.visit(0)?;
                        for item in self.cons_items() {
                            walk.value(item, 1)?;
                        }
                        Ok(())
                    })?
                }
            }
            // A failed check must not allocate a materialized copy of the tail.
            Contents::Tail { .. } => checked_walk(limits, |walk| {
                walk.visit(0)?;
                walk.values(self.list().unwrap(), 1)
            })?,
        };
        self.cost.get_or_init(|| Cost {
            admitted_depth: limits.max_depth,
            nodes: limits.max_nodes - rest.max_nodes,
            bytes: limits.max_bytes - rest.max_bytes,
        });
        Ok(rest)
    }
}

impl fmt::Debug for CachedValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.get().fmt(f)
    }
}
impl PartialEq for CachedValue {
    fn eq(&self, other: &Self) -> bool {
        self.get() == other.get()
    }
}
impl Eq for CachedValue {}

pub fn check_limits(value: &Value, limits: Limits) -> Result<Limits, Error> {
    check_limits_detailed(value, limits).map_err(|_| Error::ResourceLimit)
}
pub fn check_limits_detailed(value: &Value, limits: Limits) -> Result<Limits, ResourceFailure> {
    checked_walk(limits, |walk| walk.value(value, 0))
}
fn checked_walk(
    limits: Limits,
    check: impl FnOnce(&mut Walk) -> Result<(), ResourceFailure>,
) -> Result<Limits, ResourceFailure> {
    let mut walk = Walk {
        budget: Budget::new(limits),
        bytes: 0,
        depth: 0,
    };
    check(&mut walk)?;
    Ok(Limits {
        max_nodes: limits.max_nodes - walk.budget.nodes,
        max_bytes: limits.max_bytes - walk.bytes,
        ..limits
    })
}
pub(crate) fn check_type_limits(ty: &Type, limits: Limits) -> Result<Limits, Error> {
    let mut walk = Walk {
        budget: Budget::new(limits),
        bytes: 0,
        depth: 0,
    };
    walk.ty(ty, 0).map_err(|_| Error::ResourceLimit)?;
    Ok(Limits {
        max_nodes: limits.max_nodes - walk.budget.nodes,
        max_bytes: limits.max_bytes - walk.bytes,
        ..limits
    })
}
pub(crate) fn check_payload_limits(
    payload: &ObjectPayload,
    limits: Limits,
) -> Result<Limits, Error> {
    let mut walk = Walk {
        budget: Budget::new(limits),
        bytes: 0,
        depth: 0,
    };
    walk.payload(payload, 0).map_err(|_| Error::ResourceLimit)?;
    Ok(Limits {
        max_nodes: limits.max_nodes - walk.budget.nodes,
        max_bytes: limits.max_bytes - walk.bytes,
        ..limits
    })
}
struct Walk {
    budget: Budget,
    bytes: usize,
    depth: usize,
}
impl Walk {
    fn failure(&self, dimension: ResourceDimension) -> ResourceFailure {
        ResourceFailure {
            dimension,
            visited_nodes: self.budget.nodes,
            attempted_bytes: self.bytes,
            depth: self.depth,
        }
    }
    fn visit(&mut self, depth: usize) -> Result<(), ResourceFailure> {
        self.depth = depth;
        self.budget.visit(depth).map_err(|_| {
            self.failure(if depth > self.budget.limits.max_depth {
                ResourceDimension::Depth
            } else {
                ResourceDimension::Nodes
            })
        })
    }
    fn bytes(&mut self, n: usize) -> Result<(), ResourceFailure> {
        self.bytes = self
            .bytes
            .checked_add(n)
            .ok_or_else(|| self.failure(ResourceDimension::Arithmetic))?;
        if self.bytes > self.budget.limits.max_bytes {
            return Err(self.failure(ResourceDimension::Bytes));
        }
        Ok(())
    }
    fn number(&mut self, bits: u64) -> Result<(), ResourceFailure> {
        self.bytes(
            usize::try_from(bits.div_ceil(8))
                .map_err(|_| self.failure(ResourceDimension::Arithmetic))?,
        )
    }
    fn value(&mut self, value: &Value, depth: usize) -> Result<(), ResourceFailure> {
        self.visit(depth)?;
        match value {
            Value::Integer(n) | Value::Bits(n) => self.number(n.magnitude().bits())?,
            Value::Boolean(_) | Value::Tombstone | Value::Void | Value::MaxTtl | Value::BitsNil => {
            }
            Value::String(s) | Value::Bytes(s) | Value::ContractBytearray(s) => {
                self.bytes(s.len())?
            }
            Value::Object(_, p) => self.payload(p, depth + 1)?,
            Value::List(v) | Value::Tuple(v) => self.values(v, depth + 1)?,
            Value::Variant {
                arities,
                tag: _,
                values,
            } => {
                for n in arities {
                    self.visit(depth + 1)?;
                    self.number(n.magnitude().bits())?;
                }
                self.values(values, depth + 1)?;
            }
            Value::Map(m) => self.map(m, depth + 1)?,
            Value::StoreMap { id, cache } => {
                self.number(id.magnitude().bits())?;
                self.map(cache, depth + 1)?;
            }
            Value::TypeRep(t) => self.ty(t, depth + 1)?,
        }
        Ok(())
    }
    fn values(&mut self, values: &[Value], depth: usize) -> Result<(), ResourceFailure> {
        for value in values {
            self.value(value, depth)?;
        }
        Ok(())
    }
    fn map(
        &mut self,
        map: &super::BTreeMap<Value, Value>,
        depth: usize,
    ) -> Result<(), ResourceFailure> {
        for (k, v) in map {
            self.value(k, depth)?;
            self.value(v, depth)?;
        }
        Ok(())
    }
    fn payload(&mut self, payload: &ObjectPayload, depth: usize) -> Result<(), ResourceFailure> {
        self.visit(depth)?;
        match payload {
            ObjectPayload::Bytes(b) => self.bytes(b.len())?,
            ObjectPayload::List(v) => {
                for p in v {
                    self.payload(p, depth + 1)?;
                }
            }
        }
        Ok(())
    }
    fn ty(&mut self, ty: &Type, depth: usize) -> Result<(), ResourceFailure> {
        self.visit(depth)?;
        match ty {
            Type::Bytes(Some(n)) => self.number(n.bits())?,
            Type::Arity(n) => self.number(n.magnitude().bits())?,
            Type::List(t) => self.ty(t, depth + 1)?,
            Type::Tuple(ts) | Type::Variant(ts) => {
                for t in ts {
                    self.ty(t, depth + 1)?;
                }
            }
            Type::Map(k, v) => {
                self.ty(k, depth + 1)?;
                self.ty(v, depth + 1)?;
            }
            _ => {}
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cons_reuses_a_flat_stack_list_and_preserves_first_failures() {
        let items = vec![
            Value::Void,
            Value::Bytes(vec![3; 4]),
            Value::Tuple(vec![Value::Boolean(true)]),
        ];
        let head = Value::List(vec![Value::String(vec![5; 3])]);
        let tail = Arc::new(CachedValue::new(Value::List(items.clone())));
        let expected = Value::List(std::iter::once(head.clone()).chain(items.clone()).collect());
        let before = Arc::new(CachedValue::cons(head.clone(), tail.clone()));
        assert_eq!(before.tail().unwrap().get(), tail.get());
        let limits = Limits {
            max_depth: 2,
            max_nodes: 7,
            max_bytes: 7,
        };
        tail.check(limits).unwrap();
        let result = Arc::new(CachedValue::cons(head, tail.clone()));
        let check = |budget| {
            let pair = |v: Limits| (v.max_nodes, v.max_bytes);
            assert_eq!(
                result.check(budget).map(pair),
                check_limits_detailed(&expected, budget).map(pair)
            );
        };
        check(Limits {
            max_bytes: 6,
            ..limits
        });
        check(limits);
        for max_depth in 0..=3 {
            for max_nodes in 0..=9 {
                for max_bytes in 0..=9 {
                    check(Limits {
                        max_depth,
                        max_nodes,
                        max_bytes,
                    });
                }
            }
        }
        let Contents::Cons {
            tail: backing,
            full,
            ..
        } = &result.value
        else {
            panic!()
        };
        assert!(Arc::ptr_eq(backing, &tail));
        assert_eq!(result.copy_list(), expected);
        let first = Arc::new(result.tail().unwrap());
        assert_eq!(first.get(), tail.get());
        assert_eq!(
            first.tail().unwrap().get(),
            &Value::List(items[1..].to_vec())
        );
        assert!(full.get().is_none());
        assert_eq!(result.get(), &expected);
    }
    #[test]
    fn warm_list_views_are_released_when_only_the_successor_survives() {
        let mut items = vec![Value::Bytes(vec![5; 4096])];
        let mut list = Arc::new(CachedValue::new(Value::List(items.clone())));
        let flat = Arc::downgrade(&list);
        for i in 0..32 {
            let prior = Arc::downgrade(&list);
            let head = Value::Integer(i.into());
            if i % 2 == 0 {
                assert_eq!(list.list(), Some(items.as_slice()));
            }
            list.check(Limits::default()).unwrap();
            let next = Arc::new(CachedValue::cons(head.clone(), list.clone()));
            // A snapshot can still be read after the next register was produced.
            assert_eq!(list.list(), Some(items.as_slice()));
            list = next;
            if i > 0 {
                assert!(prior.upgrade().is_none(), "held view at prefix {i}");
            }
            assert!(flat.upgrade().is_some());
            assert_eq!(list.tail().unwrap().list(), Some(items.as_slice()));
            items.insert(0, head);
        }
        assert_eq!(list.extract(), Value::List(items));
        assert!(flat.upgrade().is_none());
    }

    #[test]
    fn shared_prefix_checks_first_failures_and_flattens_only_at_the_bound() {
        let mut items = vec![Value::Void, Value::Bytes(vec![1; 6])];
        let mut list = Arc::new(CachedValue::new(Value::List(items.clone())));
        let limits = Limits {
            max_depth: 4,
            max_nodes: 200,
            max_bytes: 200,
        };
        let charge = |l: Limits| (l.max_nodes, l.max_bytes);
        list.check(limits).unwrap();
        let mut prior = Vec::new();
        for i in 0..32 {
            assert!(list.can_prepend());
            let head = Value::Tuple(vec![Value::Integer(i.into()), Value::String(vec![42; 3])]);
            prior.push(list.clone());
            list = Arc::new(CachedValue::cons(head.clone(), list));
            items.insert(0, head);
            let expected = Value::List(items.clone());
            assert_eq!(
                list.check(limits).map(charge),
                check_limits_detailed(&expected, limits).map(charge)
            );
        }
        assert!(!list.can_prepend());
        let expected = Value::List(items);
        for max_depth in 0..=4 {
            for n in 0..=200 {
                for request in [
                    Limits {
                        max_depth,
                        max_bytes: n,
                        ..limits
                    },
                    Limits {
                        max_depth,
                        max_nodes: n,
                        ..limits
                    },
                ] {
                    assert_eq!(
                        list.check(request).map(charge),
                        check_limits_detailed(&expected, request).map(charge)
                    );
                }
            }
        }
        let mut stack = crate::stack::Accumulator::default();
        let mut meter = crate::gas::Meter {
            gas: 100.into(),
            created_cells: 0.into(),
            protocol: 4,
            metering_floor: None,
        };
        let cell = prior.last().unwrap();
        stack.push_list(cell, &mut meter, limits, true).unwrap();
        assert!(std::ptr::eq(stack.shared_top().unwrap(), cell.as_ref()));
        stack
            .push(Value::Boolean(true), &mut meter, limits)
            .unwrap();
        let mut saved = stack.save_caller(1, &mut meter);
        assert!(Arc::ptr_eq(&saved.pop_list_cell().unwrap(), cell));
        stack.push_list(&list, &mut meter, limits, true).unwrap();
        assert!(stack.shared_top().is_none());
        assert_eq!(stack.top, expected);
        for snapshot in &prior {
            if let Contents::Cons { full, .. } = &snapshot.value {
                assert!(full.get().is_none())
            }
        }
        assert_eq!(list.tail().unwrap().get(), cell.get());
        assert_eq!(list.copy_list(), expected);
    }

    #[test]
    fn list_tails_keep_the_exact_walk_and_release_discarded_prefixes() {
        let item = Value::Tuple(vec![Value::Void, Value::Bytes(vec![1; 2])]);
        let mut items = vec![item; 9];
        items[3] = Value::List(vec![Value::List(vec![Value::Boolean(true)])]);
        let original = Arc::new(CachedValue::new(Value::List(items.clone())));
        original.check(Limits::default()).unwrap();
        let mut cursor = original.clone();
        for start in 1..=items.len() {
            cursor = Arc::new(cursor.tail().unwrap());
            let expected = Value::List(items[start..].to_vec());
            for max_depth in 0..=4 {
                for max_nodes in 0..=30 {
                    for max_bytes in 0..=18 {
                        let limits = Limits {
                            max_depth,
                            max_nodes,
                            max_bytes,
                        };
                        assert_eq!(
                            cursor.check(limits).map(|v| (v.max_nodes, v.max_bytes)),
                            check_limits_detailed(&expected, limits)
                                .map(|v| (v.max_nodes, v.max_bytes)),
                        );
                    }
                }
            }
            if start <= 4 {
                let Contents::Tail { source, full, .. } = &cursor.value else {
                    panic!()
                };
                assert!(Arc::ptr_eq(source, &original));
                assert!(full.get().is_none());
                let mut stack = crate::stack::Accumulator::default();
                let mut meter = crate::gas::Meter {
                    gas: 1.into(),
                    created_cells: 0.into(),
                    protocol: 4,
                    metering_floor: None,
                };
                stack
                    .push_list(&cursor, &mut meter, Limits::default(), false)
                    .unwrap();
                assert_eq!(stack.top, expected);
                assert!(full.get().is_none());
            } else {
                assert_eq!(Arc::strong_count(&original), 1);
            }
            assert_eq!(cursor.get(), &expected);
            assert_eq!(cursor.clone().extract(), expected);
        }
        assert!(cursor.tail().is_none());
        assert_eq!(original.get(), &Value::List(items));

        for large in [
            Value::Bytes(vec![1; 4096]),
            Value::List(vec![Value::Void; 32]),
        ] {
            let mut items = vec![Value::Boolean(true); 8];
            items[0] = large;
            let first = Arc::new(CachedValue::new(Value::List(items)));
            first.check(Limits::default()).unwrap();
            let tail = first.tail().unwrap();
            assert!(matches!(tail.value, Contents::Owned(_)));
            assert_eq!(Arc::strong_count(&first), 1);
        }
    }
    #[test]
    fn detailed_walk_preserves_decisions_and_reports_local_exhaustion() {
        let nested = Value::List(vec![Value::Integer(1.into())]);
        for (value, limits, dimension, nodes, bytes, depth) in [
            (
                nested.clone(),
                Limits {
                    max_nodes: 1,
                    ..Limits::default()
                },
                ResourceDimension::Nodes,
                1,
                0,
                1,
            ),
            (
                nested.clone(),
                Limits {
                    max_depth: 0,
                    ..Limits::default()
                },
                ResourceDimension::Depth,
                1,
                0,
                1,
            ),
            (
                Value::String(vec![7]),
                Limits {
                    max_bytes: 0,
                    ..Limits::default()
                },
                ResourceDimension::Bytes,
                1,
                1,
                0,
            ),
        ] {
            let before = value.clone();
            let detail = check_limits_detailed(&value, limits).unwrap_err();
            assert_eq!(
                detail,
                ResourceFailure {
                    dimension,
                    visited_nodes: nodes,
                    attempted_bytes: bytes,
                    depth
                }
            );
            assert!(matches!(
                check_limits(&value, limits),
                Err(Error::ResourceLimit)
            ));
            assert_eq!(value, before);
        }
        let limits = Limits {
            max_depth: 1,
            max_nodes: 3,
            max_bytes: 2,
        };
        let reported = check_limits_detailed(&nested, limits).unwrap();
        let ordinary = check_limits(&nested, limits).unwrap();
        assert_eq!(
            (reported.max_depth, reported.max_nodes, reported.max_bytes),
            (1, 1, 1)
        );
        assert_eq!(
            (ordinary.max_depth, ordinary.max_nodes, ordinary.max_bytes),
            (1, 1, 1)
        );
    }
}
