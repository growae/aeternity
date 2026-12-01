use super::Error;
use num_bigint::BigInt;
use num_traits::{FromPrimitive, ToPrimitive, Zero};
use std::sync::Arc;

// This is lazy wall-clock arithmetic, not an Erlang BIF timer duration.
// Keep the integer-zero sentinel distinct from a numeric floating zero.
const MAX_INTEGER_BYTES: u64 = 64 << 10;
#[derive(Clone, Debug, PartialEq, Eq)]
enum Value {
    Integer(Arc<BigInt>),
    Float(u64),
    NonNumeric,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Interval(Value);
impl Interval {
    pub fn non_numeric() -> Self {
        Self(Value::NonNumeric)
    }
    pub fn float(value: f64) -> Option<Self> {
        value
            .is_finite()
            .then_some(Self(Value::Float(value.to_bits())))
    }
    pub fn as_integer(&self) -> Option<&BigInt> {
        match &self.0 {
            Value::Integer(value) => Some(value),
            _ => None,
        }
    }
    pub fn as_float(&self) -> Option<f64> {
        match self.0 {
            Value::Float(bits) => Some(f64::from_bits(bits)),
            _ => None,
        }
    }
    pub(super) fn validate(&self) -> Result<(), Error> {
        if let Value::Integer(value) = &self.0 {
            bounded(value)?;
        }
        Ok(())
    }
    pub(super) fn after(&self, now: &BigInt) -> Result<Deadline, Error> {
        bounded(now)?;
        match &self.0 {
            Value::Integer(value) => {
                let next = now + value.as_ref();
                bounded(&next)?;
                Ok(Deadline::Integer(Arc::new(next)))
            }
            Value::Float(bits) => {
                let next = now.to_f64().ok_or(Error::UnblockInterval)? + f64::from_bits(*bits);
                Deadline::float(next)
            }
            Value::NonNumeric => Err(Error::UnblockInterval),
        }
    }
}
impl From<BigInt> for Interval {
    fn from(value: BigInt) -> Self {
        Self(Value::Integer(Arc::new(value)))
    }
}
impl From<u64> for Interval {
    fn from(value: u64) -> Self {
        Self::from(BigInt::from(value))
    }
}
impl From<i32> for Interval {
    fn from(value: i32) -> Self {
        Self::from(BigInt::from(value))
    }
}
pub(super) fn bounded(value: &BigInt) -> Result<(), Error> {
    if value.bits().div_ceil(8) > MAX_INTEGER_BYTES {
        Err(Error::ResourceLimit)
    } else {
        Ok(())
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Deadline {
    Integer(Arc<BigInt>),
    Float { bits: u64, floor: Arc<BigInt> },
}
impl Default for Deadline {
    fn default() -> Self {
        Self::Integer(Arc::new(BigInt::zero()))
    }
}
impl Deadline {
    pub fn float(value: f64) -> Result<Self, Error> {
        let floor = BigInt::from_f64(value.floor()).ok_or(Error::UnblockInterval)?;
        Ok(Self::Float {
            bits: value.to_bits(),
            floor: Arc::new(floor),
        })
    }
    pub fn unset(&self) -> bool {
        matches!(self, Self::Integer(value) if value.is_zero())
    }
    pub fn expired(&self, now: &BigInt) -> bool {
        match self {
            Self::Integer(value) | Self::Float { floor: value, .. } => now > value.as_ref(),
        }
    }
}
