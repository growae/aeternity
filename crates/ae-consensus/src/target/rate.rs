use super::TargetError;
use num_bigint::BigInt;
use std::sync::Arc;

pub trait RateSource: Send + Sync + 'static {
    // None is a successfully read noninteger. Err is a getter/setup failure.
    fn read(&self) -> Result<Option<BigInt>, TargetError>;
}
impl<F: Fn() -> Result<Option<BigInt>, TargetError> + Send + Sync + 'static> RateSource for F {
    fn read(&self) -> Result<Option<BigInt>, TargetError> {
        self()
    }
}

#[derive(Clone)]
pub struct RateBinding(Arc<dyn RateSource>);
impl RateBinding {
    pub fn new(source: Arc<dyn RateSource>) -> Self {
        Self(source)
    }
    pub fn read(&self) -> Result<Option<BigInt>, TargetError> {
        self.0.read()
    }
}
impl std::fmt::Debug for RateBinding {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MineRateSource").finish_non_exhaustive()
    }
}
impl PartialEq for RateBinding {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}
impl Eq for RateBinding {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MineRate {
    Integer(BigInt),
    NonInteger,
    Deferred(RateBinding),
}
impl Default for MineRate {
    fn default() -> Self {
        Self::Integer(180_000.into())
    }
}
impl MineRate {
    pub fn resolved(&self) -> Result<Self, TargetError> {
        Ok(match self {
            Self::Deferred(source) => source.read()?.map_or(Self::NonInteger, Self::Integer),
            value => value.clone(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::target::{HIGHEST_TARGET, Target, WorkSample, retarget_with_rate};
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn deferred_rate_preserves_native_failure_order_and_cloned_binding() {
        let reads = Arc::new(AtomicUsize::new(0));
        let observed = reads.clone();
        let rate = MineRate::Deferred(RateBinding::new(Arc::new(move || {
            observed.fetch_add(1, Ordering::SeqCst);
            Err(TargetError::RateRead)
        })));
        assert_eq!(rate, rate.clone());
        assert_ne!(
            rate,
            MineRate::Deferred(RateBinding::new(Arc::new(|| Err(TargetError::RateRead))))
        );
        assert_eq!(
            retarget_with_rate(&[], &rate),
            Err(TargetError::InvalidWindow)
        );
        let samples: Vec<_> = (0..18)
            .map(|height| WorkSample {
                height,
                timestamp: height * 180_000,
                target: HIGHEST_TARGET,
            })
            .collect();
        let mut invalid = samples.clone();
        invalid[1].target = Target(0);
        assert_eq!(
            retarget_with_rate(&invalid, &rate),
            Err(TargetError::ZeroTarget)
        );
        assert_eq!(reads.load(Ordering::SeqCst), 0);
        for sample in &mut invalid {
            sample.target = Target(0x7f7fffff);
        }
        assert_eq!(
            retarget_with_rate(&invalid, &rate),
            Err(TargetError::RateRead)
        );
        assert_eq!(reads.load(Ordering::SeqCst), 1);
        for noninteger in [MineRate::NonInteger, MineRate::Integer(0.into())] {
            assert_eq!(
                retarget_with_rate(&invalid, &noninteger),
                Err(TargetError::InvalidRate)
            );
        }
        assert_eq!(
            retarget_with_rate(&invalid, &MineRate::default()),
            Err(TargetError::ZeroCapacity)
        );
        assert_eq!(
            retarget_with_rate(&samples, &rate),
            Err(TargetError::RateRead)
        );
        assert_eq!(reads.load(Ordering::SeqCst), 2);
    }
}
