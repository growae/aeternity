//! A quota is selected once per eligible propagation callback.
use num_bigint::{BigInt, BigUint, Sign};
use std::sync::Arc;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadError {
    Value,
    Expansion,
    Unavailable,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Selection(Value);
#[derive(Debug, Clone, PartialEq, Eq)]
enum Value {
    Legacy(usize),
    Captured(Arc<BigUint>),
}
impl Selection {
    pub fn legacy(value: usize) -> Result<Self, ReadError> {
        if value > 65_536 {
            return Err(ReadError::Value);
        }
        Ok(Self(Value::Legacy(value)))
    }
    pub fn captured(value: BigInt) -> Result<Self, ReadError> {
        let (sign, bytes) = value.into_parts();
        if sign != Sign::Plus {
            return Err(ReadError::Value);
        }
        Ok(Self(Value::Captured(Arc::new(bytes))))
    }
    pub fn is_legacy_zero(&self) -> bool {
        matches!(self.0, Value::Legacy(0))
    }
    /// Conversion happens only after bounding the integer by the actual set.
    pub fn count_for(&self, available: usize) -> usize {
        match &self.0 {
            Value::Legacy(n) => (*n).min(available),
            Value::Captured(n) => {
                if **n >= BigUint::from(available) {
                    available
                } else {
                    n.to_u64_digits().first().copied().unwrap_or(0) as usize
                }
            }
        }
    }
}
pub trait Source: Send + Sync {
    fn read(&self) -> Result<Selection, ReadError>;
}
impl<F> Source for F
where
    F: Fn() -> Result<Selection, ReadError> + Send + Sync,
{
    fn read(&self) -> Result<Selection, ReadError> {
        self()
    }
}

#[cfg(test)]
mod tests;
