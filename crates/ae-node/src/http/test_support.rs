// A per-listener observation of the real response writer, available only in
// opt-in test builds. It cannot supply a response or replace admitted work.
use std::sync::{Arc, Mutex};
use tokio::sync::oneshot;

#[derive(Debug)]
struct Gate {
    entered: oneshot::Sender<u16>,
    release: oneshot::Receiver<()>,
}

#[derive(Debug, Clone, Default)]
pub struct OutputProbe(Arc<Mutex<Option<Gate>>>);

pub struct OutputHold {
    entered: oneshot::Receiver<u16>,
    release: oneshot::Sender<()>,
}

impl OutputProbe {
    // Dropping the hold also releases the paused writer. The normal write
    // timeout and listener shutdown can cancel it independently.
    pub fn hold_next(&self) -> OutputHold {
        let (entered, arrived) = oneshot::channel();
        let (release, released) = oneshot::channel();
        assert!(
            self.0
                .lock()
                .unwrap()
                .replace(Gate {
                    entered,
                    release: released,
                })
                .is_none(),
            "only one pending output observation per listener"
        );
        OutputHold {
            entered: arrived,
            release,
        }
    }

    pub(super) async fn before_write(&self, status: u16) {
        let gate = self.0.lock().unwrap().take();
        if let Some(gate) = gate {
            let _ = gate.entered.send(status);
            let _ = gate.release.await;
        }
    }
}

impl OutputHold {
    pub async fn entered(&mut self) -> Result<u16, oneshot::error::RecvError> {
        (&mut self.entered).await
    }

    pub fn release(self) -> bool {
        self.release.send(()).is_ok()
    }

    pub async fn cancelled(&mut self) {
        self.release.closed().await;
    }
}
