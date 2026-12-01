use num_bigint::BigInt;
use std::{
    fmt,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

pub trait Source: Send + Sync {
    fn now(&self) -> BigInt;
}
#[derive(Clone)]
pub struct Reader(Arc<dyn Source>);
impl fmt::Debug for Reader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("RegistryWallClock")
    }
}
struct System;
impl Source for System {
    fn now(&self) -> BigInt {
        match SystemTime::now().duration_since(UNIX_EPOCH) {
            Ok(duration) => duration.as_millis().into(),
            Err(error) => -BigInt::from(error.duration().as_nanos().div_ceil(1_000_000)),
        }
    }
}
impl Reader {
    pub fn new(source: Arc<dyn Source>) -> Self {
        Self(source)
    }
    pub fn system() -> Self {
        Self::new(Arc::new(System))
    }
    pub(super) fn now(&self) -> BigInt {
        self.0.now()
    }
}
