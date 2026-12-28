use super::*;
use tokio::time::Instant;

// aec_sync:add_blocks/2 gives each block its own conductor call. A generation
// keeps one bounded reservation and one receipt here, so extend only after
// the previous block was accepted. No queue, validation or retry heartbeat.
#[derive(Clone)]
pub(super) enum Deadline {
    Single(Duration),
    Generation {
        interval: Duration,
        until: Arc<Mutex<Instant>>,
    },
}

impl Deadline {
    pub(super) fn generation(interval: Duration, first: Instant) -> Self {
        Self::Generation {
            interval,
            until: Arc::new(Mutex::new(first)),
        }
    }

    pub(super) fn acknowledged(&self) {
        if let Self::Generation { interval, until } = self {
            let mut limit = until.lock().unwrap_or_else(|e| e.into_inner());
            let now = Instant::now();
            if now < *limit
                && let Some(next) = now.checked_add(*interval)
            {
                *limit = next;
            }
        }
    }

    pub(super) async fn wait(
        self,
        mut pending: blocking::Pending<Result<Report, Failure>>,
    ) -> Result<Report, Failure> {
        let mut deadline = match &self {
            Self::Single(timeout) => Instant::now() + *timeout,
            Self::Generation { until, .. } => *until.lock().unwrap_or_else(|e| e.into_inner()),
        };
        loop {
            // Reuse the same pending receipt. Dropping it cancels the job, so
            // an elapsed timer alone must never discard a progressing write.
            if let Ok(result) = tokio::time::timeout_at(deadline, &mut pending).await {
                return result.map_err(|e| Failure {
                    progress: None,
                    error: e.into(),
                })?;
            }
            if let Self::Generation { until, .. } = &self {
                let latest = *until.lock().unwrap_or_else(|e| e.into_inner());
                if latest > deadline {
                    deadline = latest;
                    continue;
                }
            }
            // The current write may have committed before its response arrived.
            return Err(Failure {
                progress: None,
                error: Error::Timeout,
            });
        }
    }
}
