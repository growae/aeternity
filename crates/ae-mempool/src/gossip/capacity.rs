use crate::pool::FailureThreshold;
use num_bigint::BigInt;
use std::sync::Arc;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CapacityReadError {
    Unavailable,
    Expansion,
}

// Only the integer-size comparison crosses the service boundary. The node
// owner separately retains the full raw input for identity and reflection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Capacity(Value);
#[derive(Clone, Debug, PartialEq, Eq)]
enum Value {
    Integer(Arc<BigInt>),
    Other(FailureThreshold),
}
impl Capacity {
    pub fn integer(value: Arc<BigInt>) -> Self {
        Self(Value::Integer(value))
    }
    pub fn float(value: f64) -> Option<Self> {
        FailureThreshold::float(value).map(|value| Self(Value::Other(value)))
    }
    pub fn non_numeric() -> Self {
        Self(Value::Other(FailureThreshold::non_numeric()))
    }
    pub fn as_integer(&self) -> Option<&BigInt> {
        match &self.0 {
            Value::Integer(value) => Some(value),
            Value::Other(_) => None,
        }
    }
    pub fn as_float(&self) -> Option<f64> {
        match &self.0 {
            Value::Other(value) => value.as_float(),
            Value::Integer(_) => None,
        }
    }
    pub fn reached(&self, count: usize) -> bool {
        let count = BigInt::from(count);
        match &self.0 {
            Value::Integer(value) => count >= **value,
            Value::Other(value) => value.reached(&count),
        }
    }
}
impl From<BigInt> for Capacity {
    fn from(value: BigInt) -> Self {
        Self::integer(Arc::new(value))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::gossip::{Cache, Error};
    use ae_types::Hash256;

    #[test]
    fn exact_capacity_comparison_preserves_float_boundaries_and_nonnumeric_order() {
        for (value, below, at) in [
            (0.1, 0, 1),
            (1.0, 0, 1),
            (1.5, 1, 2),
            (f64::from_bits(1), 0, 1),
        ] {
            let capacity = Capacity::float(value).unwrap();
            assert!(!capacity.reached(below));
            assert!(capacity.reached(at));
            assert_eq!(capacity.as_float().unwrap().to_bits(), value.to_bits());
            assert_eq!(capacity.as_integer(), None);
        }
        for value in [0.0, -0.0, -0.1, -1.5, -f64::MAX] {
            assert!(Capacity::float(value).unwrap().reached(0));
        }
        assert!(Capacity::float(f64::NAN).is_none());
        assert!(Capacity::float(f64::INFINITY).is_none());
        assert!(!Capacity::float(f64::MAX).unwrap().reached(usize::MAX));
        if usize::BITS >= 64 {
            let edge = usize::try_from(9_007_199_254_740_992u64).unwrap();
            let capacity = Capacity::float(9_007_199_254_740_994.0).unwrap();
            assert!(!capacity.reached(edge + 1));
            assert!(capacity.reached(edge + 2));
        }
        let wide = Capacity::from(BigInt::from(1) << 256usize);
        assert!(!wide.reached(usize::MAX));
        assert!(Capacity::from(BigInt::from(-1)).reached(0));
        assert!(!Capacity::non_numeric().reached(usize::MAX));
        assert_ne!(
            Capacity::from(BigInt::from(1)),
            Capacity::float(1.0).unwrap()
        );
    }

    #[test]
    fn typed_capacity_misses_hits_and_resource_failures_preserve_cache_state() {
        let h = |v| Hash256([v; 32]);
        let mut cache = Cache::new(1, 3).unwrap();
        let fractional = Capacity::float(1.5).unwrap();
        assert_eq!(cache.check_with_threshold(h(1), &fractional), Ok(false));
        assert_eq!(cache.check_with_threshold(h(2), &fractional), Ok(false));
        assert_eq!(cache.check_with_threshold(h(3), &fractional), Ok(false));
        assert_eq!(cache.entries().collect::<Vec<_>>(), vec![h(2), h(3)]);
        assert_eq!(
            cache.check_with_threshold(h(2), &Capacity::float(-0.5).unwrap()),
            Ok(true)
        );
        assert_eq!(
            cache.check_with_threshold(h(4), &Capacity::float(-0.5).unwrap()),
            Ok(false)
        );
        assert_eq!(cache.entries().collect::<Vec<_>>(), vec![h(3), h(4)]);
        assert_eq!(
            cache.check_with_threshold(h(5), &Capacity::non_numeric()),
            Ok(false)
        );
        let before = cache.stats().clone();
        assert_eq!(
            cache.check_with_threshold(h(6), &Capacity::non_numeric()),
            Err(Error::ResourceLimit)
        );
        assert_eq!(cache.stats(), &before);
        assert_eq!(cache.entries().collect::<Vec<_>>(), vec![h(3), h(4), h(5)]);
        assert_eq!(
            cache.check_with_threshold(h(3), &Capacity::non_numeric()),
            Ok(true)
        );
        cache.reset();
        for value in [0.0, -0.0, -0.5] {
            assert_eq!(
                cache.check_with_threshold(h(1), &Capacity::float(value).unwrap()),
                Err(Error::EmptyEviction)
            );
            assert!(cache.is_empty());
            assert_eq!(cache.stats(), &Default::default());
        }
    }
}
