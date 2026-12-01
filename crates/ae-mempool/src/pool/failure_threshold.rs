use super::{BigInt, integer_bytes};

#[derive(Clone, Debug, PartialEq, Eq)]
enum Value {
    Integer(BigInt),
    Float { bits: u64, ceiling: BigInt },
    NonNumeric,
}

// An operational projection of the native threshold. Original configuration
// values remain in the configuration owner. Every nonnumeric Erlang term sorts
// after every integer, so none can trigger integer failure-count eviction.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FailureThreshold(Value);

impl FailureThreshold {
    pub fn non_numeric() -> Self {
        Self(Value::NonNumeric)
    }
    pub fn float(value: f64) -> Option<Self> {
        if !value.is_finite() {
            return None;
        }
        let bits = value.to_bits();
        let exponent = ((bits >> 52) & 0x7ff) as i32;
        let mut mantissa = bits & ((1u64 << 52) - 1);
        let power = if exponent == 0 {
            -1074
        } else {
            mantissa |= 1u64 << 52;
            exponent - 1023 - 52
        };
        let negative = bits >> 63 != 0;
        let ceiling = if power >= 0 {
            let magnitude = BigInt::from(mantissa) << power as usize;
            if negative { -magnitude } else { magnitude }
        } else {
            let shift = (-power) as u32;
            let whole = mantissa.checked_shr(shift).unwrap_or(0);
            let fraction = if shift >= 64 {
                mantissa != 0
            } else {
                mantissa & ((1u64 << shift) - 1) != 0
            };
            if negative {
                -BigInt::from(whole)
            } else {
                BigInt::from(whole + u64::from(fraction))
            }
        };
        Some(Self(Value::Float { bits, ceiling }))
    }
    pub fn as_integer(&self) -> Option<&BigInt> {
        match &self.0 {
            Value::Integer(value) => Some(value),
            _ => None,
        }
    }
    pub fn as_float(&self) -> Option<f64> {
        match &self.0 {
            Value::Float { bits, .. } => Some(f64::from_bits(*bits)),
            _ => None,
        }
    }
    pub fn reached(&self, count: &BigInt) -> bool {
        match &self.0 {
            Value::Integer(value) | Value::Float { ceiling: value, .. } => count >= value,
            Value::NonNumeric => false,
        }
    }
    pub fn retained_bytes(&self) -> usize {
        match &self.0 {
            Value::Integer(value) => integer_bytes(value),
            Value::Float { ceiling, .. } => 8 + integer_bytes(ceiling),
            Value::NonNumeric => 0,
        }
    }
}
impl From<BigInt> for FailureThreshold {
    fn from(value: BigInt) -> Self {
        Self(Value::Integer(value))
    }
}
impl From<i32> for FailureThreshold {
    fn from(value: i32) -> Self {
        Self::from(BigInt::from(value))
    }
}
impl From<u64> for FailureThreshold {
    fn from(value: u64) -> Self {
        Self::from(BigInt::from(value))
    }
}
