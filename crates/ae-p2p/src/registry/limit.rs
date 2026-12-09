use super::Error;
use num_bigint::BigInt;
use num_traits::FromPrimitive;
use std::{cmp::Ordering, sync::Arc};

// Connection policy follows Erlang numeric/term ordering. These representation
// budgets are service limits; they do not cap the numeric threshold or reserve
// any sockets. Keep the original value for diagnostics and configuration.
pub const MAX_BYTES: usize = 256 << 10;
pub const MAX_NODES: usize = 4096;
pub const MAX_DEPTH: usize = 64;
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Value {
    Integer(BigInt),
    Float(u64),
    Atom(String),
    Binary(Vec<u8>),
    List(Vec<Value>),
    Tuple(Vec<Value>),
    Map(Vec<(Value, Value)>),
    Improper(Vec<Value>, Box<Value>),
    Bits {
        bytes: Vec<u8>,
        length: usize,
    },
    ExternalFun {
        module: String,
        function: String,
        arity: u8,
    },
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Limit {
    value: Arc<Value>,
    ceiling: Option<Arc<BigInt>>,
}
impl Limit {
    pub fn new(value: Value) -> Result<Self, Error> {
        fn check(
            v: &Value,
            depth: usize,
            bytes: &mut usize,
            nodes: &mut usize,
        ) -> Result<(), Error> {
            if depth > MAX_DEPTH || *nodes == 0 {
                return Err(Error::ResourceLimit);
            }
            *nodes -= 1;
            let payload = match v {
                Value::Integer(n) => {
                    usize::try_from(n.bits().div_ceil(8)).map_err(|_| Error::ResourceLimit)?
                }
                Value::Float(bits) => {
                    if !f64::from_bits(*bits).is_finite() {
                        return Err(Error::Configuration);
                    }
                    8
                }
                Value::Atom(s) => s.len(),
                Value::Binary(b) => b.len(),
                Value::Bits { bytes, length } => {
                    if bytes.len() != length.div_ceil(8)
                        || (!length.is_multiple_of(8)
                            && bytes
                                .last()
                                .is_some_and(|b| b & ((1 << (8 - length % 8)) - 1) != 0))
                    {
                        return Err(Error::Configuration);
                    }
                    bytes.len()
                }
                Value::ExternalFun {
                    module, function, ..
                } => module
                    .len()
                    .checked_add(function.len())
                    .ok_or(Error::ResourceLimit)?,
                Value::Improper(v, tail) => {
                    for v in v {
                        check(v, depth + 1, bytes, nodes)?;
                    }
                    check(tail, depth + 1, bytes, nodes)?;
                    0
                }
                Value::List(v) | Value::Tuple(v) => {
                    for v in v {
                        check(v, depth + 1, bytes, nodes)?;
                    }
                    0
                }
                Value::Map(v) => {
                    for (k, v) in v {
                        check(k, depth + 1, bytes, nodes)?;
                        check(v, depth + 1, bytes, nodes)?;
                    }
                    0
                }
            };
            *bytes = bytes
                .checked_sub(64usize.checked_add(payload).ok_or(Error::ResourceLimit)?)
                .ok_or(Error::ResourceLimit)?;
            Ok(())
        }
        let mut bytes = MAX_BYTES;
        let mut nodes = MAX_NODES;
        check(&value, 0, &mut bytes, &mut nodes)?;
        let ceiling = match &value {
            Value::Float(bits) => Some(Arc::new(
                BigInt::from_f64(f64::from_bits(*bits).ceil()).ok_or(Error::Configuration)?,
            )),
            _ => None,
        };
        Ok(Self {
            value: Arc::new(value),
            ceiling,
        })
    }
    pub fn value(&self) -> &Value {
        &self.value
    }
    pub fn allows(&self, count: usize) -> bool {
        self.allows_integer(&BigInt::from(count))
    }
    pub fn allows_integer(&self, count: &BigInt) -> bool {
        // Every nonnumeric Erlang term sorts after every number. Comparing an
        // integer with ceil(float) avoids rounding wide counts through f64.
        match self.value() {
            Value::Integer(n) => count < n,
            _ => self.ceiling.as_ref().is_none_or(|n| count < n.as_ref()),
        }
    }
    /// Compare a live integer count with the preserved native threshold.
    /// No integer is rounded through f64, including counts above 2^53.
    pub fn compare_count(&self, count: usize) -> Ordering {
        let count = BigInt::from(count);
        match self.value() {
            Value::Integer(n) => count.cmp(n),
            Value::Float(bits) => {
                let value = f64::from_bits(*bits);
                let integer = BigInt::from_f64(value).expect("validated finite float");
                match count.cmp(&integer) {
                    Ordering::Equal if value.fract() > 0.0 => Ordering::Less,
                    Ordering::Equal if value.fract() < 0.0 => Ordering::Greater,
                    order => order,
                }
            }
            _ => Ordering::Less,
        }
    }
    pub fn as_integer(&self) -> Option<&BigInt> {
        match self.value() {
            Value::Integer(n) => Some(n),
            _ => None,
        }
    }
}
macro_rules! integer {
    ($($t:ty),+) => {$(impl From<$t> for Limit {
        fn from(n: $t) -> Self {
            let n = BigInt::from(n);
            Self { value: Arc::new(Value::Integer(n)), ceiling: None }
        }
    }
    impl PartialEq<$t> for Limit {
        fn eq(&self, n: &$t) -> bool { self.as_integer() == Some(&BigInt::from(*n)) }
    })+};
}
integer!(usize, u64, i32);
