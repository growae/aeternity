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

impl CachedValue {
    pub(crate) fn new(value: Value) -> Self {
        Self {
            value,
            cost: OnceLock::new(),
        }
    }
    pub(crate) fn get(&self) -> &Value {
        &self.value
    }
    pub(crate) fn extract(self: Arc<Self>) -> Value {
        match Arc::try_unwrap(self) {
            Ok(cell) => cell.value,
            Err(shared) => shared.value.clone(),
        }
    }
    pub(crate) fn check(&self, limits: Limits) -> Result<Limits, ResourceFailure> {
        if let Some(rest) = self.cost.get().and_then(|cost| cost.charge(limits)) {
            return Ok(rest);
        }
        // A smaller budget needs the original traversal for exact first-failure
        // diagnostics. Never record a partial walk as the cost of a value.
        let rest = check_limits_detailed(&self.value, limits)?;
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
        self.value.fmt(f)
    }
}
impl PartialEq for CachedValue {
    fn eq(&self, other: &Self) -> bool {
        self.value == other.value
    }
}
impl Eq for CachedValue {}

pub fn check_limits(value: &Value, limits: Limits) -> Result<Limits, Error> {
    check_limits_detailed(value, limits).map_err(|_| Error::ResourceLimit)
}
pub fn check_limits_detailed(value: &Value, limits: Limits) -> Result<Limits, ResourceFailure> {
    let mut walk = Walk {
        budget: Budget::new(limits),
        bytes: 0,
        depth: 0,
    };
    walk.value(value, 0)?;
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
