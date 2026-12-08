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

// Observe the real shared queue and pause only an actually admitted callback.
// This cannot grant credit, produce responses or replace backend work.
#[derive(Default)]
struct ReadState {
    queue: Option<crate::channels::websocket::jobs::Handle>,
    gate: Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>,
}
#[derive(Clone, Default)]
pub struct ReadProbe(Arc<Mutex<ReadState>>);
impl std::fmt::Debug for ReadProbe {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReadProbe").finish_non_exhaustive()
    }
}
pub struct ReadHold {
    entered: oneshot::Receiver<()>,
    release: oneshot::Sender<()>,
}
impl ReadProbe {
    pub(super) fn bind(&self, queue: crate::channels::websocket::jobs::Handle) {
        self.0.lock().unwrap().queue = Some(queue);
    }
    pub fn status(&self) -> Option<crate::channels::websocket::jobs::Status> {
        self.0.lock().unwrap().queue.as_ref().map(|q| q.status())
    }
    pub fn hold_next(&self) -> ReadHold {
        let (entered, arrived) = oneshot::channel();
        let (release, released) = oneshot::channel();
        assert!(
            self.0
                .lock()
                .unwrap()
                .gate
                .replace((entered, released))
                .is_none()
        );
        ReadHold {
            entered: arrived,
            release,
        }
    }
    pub(super) async fn after_admit(&self) {
        let gate = self.0.lock().unwrap().gate.take();
        if let Some((entered, release)) = gate {
            let _ = entered.send(());
            let _ = release.await;
        }
    }
}
impl ReadHold {
    pub async fn entered(&mut self) -> Result<(), oneshot::error::RecvError> {
        (&mut self.entered).await
    }
    pub fn release(self) -> bool {
        self.release.send(()).is_ok()
    }
    pub async fn cancelled(&mut self) {
        self.release.closed().await;
    }
}

// Independent observations of actual update admission and a real submitted
// mutation ticket. Neither gate supplies a result or grants queue capacity.
#[derive(Clone, Debug, Default)]
pub struct UpdateProbe {
    admission: ReadProbe,
    submitted: ReadProbe,
}
impl UpdateProbe {
    pub(super) fn bind(&self, queue: crate::channels::websocket::jobs::Handle) {
        self.admission.bind(queue);
    }
    pub fn status(&self) -> Option<crate::channels::websocket::jobs::Status> {
        self.admission.status()
    }
    pub fn hold_next(&self) -> ReadHold {
        self.admission.hold_next()
    }
    pub fn hold_submitted(&self) -> ReadHold {
        self.submitted.hold_next()
    }
    pub(super) async fn after_admit(&self) {
        self.admission.after_admit().await;
    }
    pub(super) async fn after_submit(&self) {
        self.submitted.after_admit().await;
    }
}
