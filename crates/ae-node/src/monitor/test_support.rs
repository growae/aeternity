// Per-owner observation barrier for small local lifecycle tests. It cannot
// inject a journal entry, alter chain data, or replace an observation result.
use std::{
    sync::{Arc, Mutex, mpsc},
    time::Duration,
};
use tokio::sync::oneshot;
struct Gate {
    entered: oneshot::Sender<()>,
    release: mpsc::Receiver<()>,
}
#[derive(Clone, Default)]
pub struct ObservationProbe(Arc<Mutex<Option<Gate>>>);
pub struct ObservationHold {
    entered: oneshot::Receiver<()>,
    release: mpsc::Sender<()>,
}
impl ObservationProbe {
    pub fn hold_next(&self) -> ObservationHold {
        let (entered, waiting) = oneshot::channel();
        let (release, receiver) = mpsc::channel();
        assert!(
            self.0
                .lock()
                .unwrap()
                .replace(Gate {
                    entered,
                    release: receiver
                })
                .is_none(),
            "one pending observation hold"
        );
        ObservationHold {
            entered: waiting,
            release,
        }
    }
    pub(super) fn before_observation(&self) {
        let gate = self.0.lock().unwrap().take();
        if let Some(gate) = gate {
            let _ = gate.entered.send(());
            // Both explicit release and dropping the test's hold unblock it.
            let _ = gate.release.recv_timeout(Duration::from_secs(30));
        }
    }
}
impl ObservationHold {
    pub async fn entered(&mut self) -> Result<(), oneshot::error::RecvError> {
        (&mut self.entered).await
    }
    pub fn release(self) -> Result<(), mpsc::SendError<()>> {
        self.release.send(())
    }
}

// Publication barriers pause the real publisher; they cannot manufacture a
// pool result, modify a signed transaction, or cancel an admitted receipt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PublicationPoint {
    BeforeAdmission,
    BeforeReceipt,
}
#[derive(Clone, Default)]
pub struct PublicationProbe(Arc<Mutex<Option<(PublicationPoint, Gate)>>>);
impl PublicationProbe {
    pub fn hold_next(&self, point: PublicationPoint) -> ObservationHold {
        let (entered, waiting) = oneshot::channel();
        let (release, receiver) = mpsc::channel();
        assert!(
            self.0
                .lock()
                .unwrap()
                .replace((
                    point,
                    Gate {
                        entered,
                        release: receiver
                    }
                ))
                .is_none(),
            "one pending publication hold"
        );
        ObservationHold {
            entered: waiting,
            release,
        }
    }
    pub(super) fn at(&self, point: PublicationPoint) {
        let gate = {
            let mut pending = self.0.lock().unwrap();
            if pending
                .as_ref()
                .is_some_and(|(expected, _)| *expected == point)
            {
                pending.take().map(|(_, gate)| gate)
            } else {
                None
            }
        };
        if let Some(gate) = gate {
            let _ = gate.entered.send(());
            let _ = gate.release.recv_timeout(Duration::from_secs(30));
        }
    }
}
