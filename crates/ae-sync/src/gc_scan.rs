//! Raw gc_scan admission. The native scanner calls jobs:ask/done directly,
//! so this owner never produces aec_jobs_queues accepted/rejected outcomes.
use crate::jobs;
use ae_storage::gc::worker::{ScanAdmission, ScanPermit};
use std::sync::Arc;
use tokio::{runtime::Handle, sync::watch};

#[derive(Clone, Debug)]
pub struct Config {
    pub policy: jobs::Policy,
    pub limits: jobs::Limits,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            policy: jobs::Policy {
                counter: Some(1.into()),
                rate: Some(50.into()),
                max_size: None,
                max_time_ms: None,
            },
            limits: Default::default(),
        }
    }
}
struct Admission {
    queue: jobs::Handle,
    runtime: Handle,
    stopped: watch::Sender<bool>,
}
impl std::fmt::Debug for Admission {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RawGcScanAdmission")
            .field("stopped", &*self.stopped.borrow())
            .finish_non_exhaustive()
    }
}
pub(crate) fn admission(queue: jobs::Handle) -> Arc<dyn ScanAdmission> {
    Arc::new(Admission {
        queue,
        runtime: Handle::current(),
        stopped: watch::channel(false).0,
    })
}
impl ScanAdmission for Admission {
    fn acquire(&self) -> Result<Option<Box<dyn ScanPermit>>, ae_chain::repository::Error> {
        let mut stopped = self.stopped.subscribe();
        // Invoked only by the dedicated storage worker, never a Tokio worker.
        self.runtime.block_on(async {
            if *stopped.borrow() { return Ok(None); }
            tokio::select! {
                biased;
                _ = stopped.changed() => Ok(None),
                result = self.queue.ask() => result
                    .map(|lease| Some(Box::new(lease) as Box<dyn ScanPermit>))
                    .map_err(|error| ae_chain::repository::Error::Backend(format!("gc_scan admission: {error:?}"))),
            }
        })
    }
    fn cancel(&self) {
        self.stopped.send_replace(true);
    }
}

#[cfg(test)]
pub(crate) mod tests;
