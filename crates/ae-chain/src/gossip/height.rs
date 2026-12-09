// aec_chain_state gossip_allowed_height_from_top and OTP26 mixed arithmetic.
// Integer subtraction is exact; floating subtraction rounds top before compare.
use num_bigint::{BigInt, BigUint};
use std::sync::Arc;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadError {
    Unavailable,
    Expansion(String),
    Arithmetic,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Finite(u64);
impl Finite {
    pub fn new(value: f64) -> Result<Self, ReadError> {
        value
            .is_finite()
            .then_some(Self(value.to_bits()))
            .ok_or(ReadError::Arithmetic)
    }
    pub fn value(self) -> f64 {
        f64::from_bits(self.0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Numeric {
    Integer(Arc<BigInt>),
    Float(Finite),
}
impl From<u64> for Numeric {
    fn from(value: u64) -> Self {
        Self::integer(value.into())
    }
}
impl Numeric {
    pub fn integer(value: BigInt) -> Self {
        Self::Integer(Arc::new(value))
    }
    pub fn float(value: f64) -> Result<Self, ReadError> {
        Finite::new(value).map(Self::Float)
    }
    pub fn allows(&self, height: u64, top: u64) -> Result<bool, ReadError> {
        match self {
            Self::Integer(depth) => Ok(BigInt::from(height) >= BigInt::from(top) - depth.as_ref()),
            Self::Float(depth) => {
                // Native mixed minus converts top, but numeric comparison does
                // not round the original height. Do not reassociate subtraction.
                let threshold = Finite::new(top as f64 - depth.value())?;
                Ok(integer_ge_float(height, threshold))
            }
        }
    }
}

fn integer_ge_float(height: u64, threshold: Finite) -> bool {
    let value = threshold.value();
    if value <= 0.0 {
        return true;
    }
    let bits = threshold.0;
    let exponent = ((bits >> 52) & 0x7ff) as i32;
    let fraction = bits & ((1_u64 << 52) - 1);
    let (significand, shift) = if exponent == 0 {
        (fraction, -1074)
    } else {
        (fraction | (1_u64 << 52), exponent - 1023 - 52)
    };
    // A finite binary64 comparison needs at most 1,138 bits here, independent
    // of operator integer width; no integer-to-float cast loses height bits.
    if shift >= 0 {
        BigUint::from(height) >= (BigUint::from(significand) << shift as usize)
    } else {
        (BigUint::from(height) << (-shift) as usize) >= BigUint::from(significand)
    }
}

pub trait Source: Send + Sync + 'static {
    fn read(&self) -> Result<Numeric, ReadError>;
}
impl<F: Fn() -> Result<Numeric, ReadError> + Send + Sync + 'static> Source for F {
    fn read(&self) -> Result<Numeric, ReadError> {
        self()
    }
}

// Identity does not own the source's state. A cache may reuse one token for
// independently constructed weak readers without keeping the cache alive.
#[derive(Clone, Default)]
pub struct Identity(Arc<()>);
impl PartialEq for Identity {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}
impl Eq for Identity {}
impl std::fmt::Debug for Identity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HeightSourceIdentity")
            .finish_non_exhaustive()
    }
}

#[derive(Clone)]
pub struct Binding {
    identity: Identity,
    source: Arc<dyn Source>,
}
impl std::fmt::Debug for Binding {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HeightSource")
            .field("identity", &self.identity)
            .finish_non_exhaustive()
    }
}
impl Binding {
    pub fn new(source: Arc<dyn Source>) -> Self {
        Self::with_identity(Identity::default(), source)
    }
    pub fn with_identity(identity: Identity, source: Arc<dyn Source>) -> Self {
        Self { identity, source }
    }
    pub fn identity(&self) -> &Identity {
        &self.identity
    }
    pub fn allows(&self, height: u64, top: u64) -> Result<bool, ReadError> {
        self.source.read()?.allows(height, top)
    }
    pub fn same(a: Option<&Self>, b: Option<&Self>) -> bool {
        match (a, b) {
            (None, None) => true,
            (Some(a), Some(b)) => a.identity == b.identity,
            _ => false,
        }
    }
}

#[cfg(test)]
mod tests;
