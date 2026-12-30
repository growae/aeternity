// Per-owner observation barrier for small local lifecycle tests. It cannot
// inject a journal entry or alter chain data. Query-failure hooks below are
// limited to ordinary read failures; they never create successful effects.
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
pub struct ObservationProbe(
    Arc<Mutex<Option<Gate>>>,
    Arc<Mutex<Option<(ObservationQuery, Gate)>>>,
    Arc<Mutex<Option<ObservationQuery>>>,
);
pub use super::observe::Query as ObservationQuery;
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
    // Delay completion without blocking the coordinator or inventing a
    // registry result. Dropping the Start also drops its receiver.
    pub(super) fn registration_held(&self, pending: &mut Option<mpsc::Receiver<()>>) -> bool {
        if pending.is_none() {
            let Some(gate) = self.0.lock().unwrap().take() else {
                return false;
            };
            let _ = gate.entered.send(());
            *pending = Some(gate.release);
        }
        matches!(
            pending.as_ref().unwrap().try_recv(),
            Err(mpsc::TryRecvError::Empty)
        )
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
    #[cfg(test)]
    BeforePolicy,
    BeforePreparation,
    BeforeAdmission,
    BeforeReceipt,
    AfterReceipt,
    BeforeCompletion,
    SubmittingCore,
    ObservingCore,
}
#[derive(Clone, Default)]
pub struct PublicationProbe(
    Arc<Mutex<Option<(PublicationPoint, Gate)>>>,
    Arc<Mutex<Option<PublicationPoint>>>,
);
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

impl From<super::publisher_owner::Boundary> for PublicationPoint {
    fn from(point: super::publisher_owner::Boundary) -> Self {
        use super::publisher_owner::Boundary;
        match point {
            Boundary::BeforePreparation => Self::BeforePreparation,
            Boundary::BeforeAdmission => Self::BeforeAdmission,
            Boundary::BeforeReceipt => Self::BeforeReceipt,
            Boundary::AfterReceipt => Self::AfterReceipt,
            Boundary::BeforeCompletion => Self::BeforeCompletion,
            Boundary::SubmittingCore => Self::SubmittingCore,
            Boundary::ObservingCore => Self::ObservingCore,
        }
    }
}
impl PublicationProbe {
    // Requests one real child panic at an explicit production phase boundary. It
    // cannot alter a pool result, signed bytes, journal event or transaction.
    pub fn exit_next(&self, point: PublicationPoint) {
        assert!(
            self.1.lock().unwrap().replace(point).is_none(),
            "one pending child exit"
        );
    }
    pub(super) fn take_exit(&self, point: PublicationPoint) -> bool {
        let mut pending = self.1.lock().unwrap();
        if *pending == Some(point) {
            pending.take();
            true
        } else {
            false
        }
    }
}

impl ObservationProbe {
    pub fn hold_query(&self, query: ObservationQuery) -> ObservationHold {
        let (entered, waiting) = oneshot::channel();
        let (release, receiver) = mpsc::channel();
        assert!(
            self.1
                .lock()
                .unwrap()
                .replace((
                    query,
                    Gate {
                        entered,
                        release: receiver
                    }
                ))
                .is_none(),
            "one pending observation query hold"
        );
        ObservationHold {
            entered: waiting,
            release,
        }
    }
    pub fn fail_next_query(&self, query: ObservationQuery) {
        assert!(
            self.2.lock().unwrap().replace(query).is_none(),
            "one pending observation read failure"
        );
    }
    pub(super) fn before_query(
        &self,
        query: ObservationQuery,
    ) -> Result<(), ae_chain::repository::Error> {
        let gate = {
            let mut gate = self.1.lock().unwrap();
            if gate.as_ref().is_some_and(|(point, _)| *point == query) {
                gate.take().map(|(_, gate)| gate)
            } else {
                None
            }
        };
        if let Some(gate) = gate {
            let _ = gate.entered.send(());
            let _ = gate.release.recv_timeout(Duration::from_secs(30));
        }
        let mut pending = self.2.lock().unwrap();
        if *pending == Some(query) {
            pending.take();
            Err(ae_chain::repository::Error::Backend(
                "monitor observation read fault".into(),
            ))
        } else {
            Ok(())
        }
    }
}

// Clean read-only child retirement/holds. This never raises a panic, supplies
// successful data, mutates a metric/cursor, or accesses a publication receipt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatisticsPoint {
    BeforeAcquisition,
    AfterReply,
}
#[derive(Clone, Default)]
pub struct StatisticsProbe(
    Arc<Mutex<Option<(StatisticsPoint, Gate)>>>,
    Arc<Mutex<Option<StatisticsPoint>>>,
);
impl StatisticsProbe {
    pub fn hold_next(&self, point: StatisticsPoint) -> ObservationHold {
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
                .is_none()
        );
        ObservationHold {
            entered: waiting,
            release,
        }
    }
    pub fn retire_next(&self, point: StatisticsPoint) {
        assert!(self.1.lock().unwrap().replace(point).is_none());
    }
    pub(super) fn at(&self, point: StatisticsPoint) -> bool {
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
        let mut pending = self.1.lock().unwrap();
        if *pending == Some(point) {
            pending.take();
            true
        } else {
            false
        }
    }
}
