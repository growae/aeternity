use std::{future::pending, time::Duration};
use tokio::time::{Instant, sleep_until};

// Explicit callers may bound an entire attempt. A supervised service instead
// bounds each operation; its native event clock owns idle/accept waiting.
#[derive(Clone, Copy)]
pub(super) enum RunLimit {
    Until(Instant),
    Service(Duration),
}
impl RunLimit {
    pub fn deadline(self) -> Instant {
        match self {
            Self::Until(deadline) => deadline,
            Self::Service(duration) => Instant::now() + duration,
        }
    }
    pub async fn expired(self) {
        match self {
            Self::Until(deadline) => sleep_until(deadline).await,
            Self::Service(_) => pending().await,
        }
    }
}
