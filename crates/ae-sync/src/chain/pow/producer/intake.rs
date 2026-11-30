use super::*;

type Result = std::result::Result<chain::Report, chain::Failure>;
type Resume = Box<dyn FnOnce() + Send>;
type Action = Box<dyn FnOnce(std::result::Result<Writing, chain::Error>) + Send>;

#[derive(Clone)]
pub(in crate::chain) struct Route(
    std::sync::Weak<Shared>,
    Arc<Mutex<ae_protocol::ConsensusAlgorithm>>,
);
impl Route {
    pub(super) fn new(shared: &Arc<Shared>) -> Self {
        Self(Arc::downgrade(shared), shared.consensus.clone())
    }
    pub(in crate::chain) fn check_consensus(
        &self,
        incoming: ae_protocol::ConsensusAlgorithm,
    ) -> std::result::Result<(), chain::Error> {
        let active = *lock(&self.1);
        // Native handle_add_block checks the active module before its known
        // block shortcut and strict-parent policy. Already dispatched writes
        // keep their receipt even if this producer is retiring.
        if active == ae_protocol::ConsensusAlgorithm::OnDemand && incoming != active {
            Err(chain::Error::SpecialConsensusActive)
        } else {
            Ok(())
        }
    }
    pub(in crate::chain) fn enqueue(&self, request: Request) {
        let Some(shared) = self.0.upgrade() else {
            return;
        };
        let mut state = lock(&shared.state);
        if state.shutdown || !state.status.accepting || !state.status.activated {
            return;
        }
        let Some(revision) = state.status.request_revision.checked_add(1) else {
            return;
        };
        // Each request retains its importer's original input/output credit.
        // It needs no second control credit that could deadlock older work.
        state.operations.push_back(control::Operation {
            revision,
            after: shared.database.events().info().status.revision,
            kind: control::Kind::Import(Box::new(request)),
        });
        state.status.request_revision = revision;
        state.status.controls_pending += 1;
        shared.wake.notify_all();
    }
}
#[derive(Default)]
struct Receipt {
    action: Option<Action>,
    dispatched: bool,
    detached: bool,
    result: Option<Result>,
    resume: Option<Resume>,
}
pub(in crate::chain) struct Request {
    receipt: Arc<Mutex<Receipt>>,
    cancel: crate::blocking::Cancellation,
}
impl Request {
    pub(in crate::chain) fn new(cancel: crate::blocking::Cancellation, action: Action) -> Self {
        Self {
            receipt: Arc::new(Mutex::new(Receipt {
                action: Some(action),
                ..Default::default()
            })),
            cancel,
        }
    }
    pub(super) fn dispatch(&mut self) {
        let (action, cancelled) = {
            let mut receipt = lock(&self.receipt);
            let Some(action) = receipt.action.take() else {
                return;
            };
            let cancelled = self.cancel.cancelled();
            receipt.dispatched = !cancelled;
            if cancelled {
                receipt.result = Some(Err(chain::Failure {
                    progress: Some(chain::Report::default()),
                    error: chain::Error::Cancelled,
                }));
            }
            (action, cancelled)
        };
        if cancelled {
            action(Err(chain::Error::Cancelled));
        } else {
            action(Ok(Writing {
                receipt: self.receipt.clone(),
                finished: false,
            }));
        }
    }
    pub(super) fn poll(&self) -> Option<Result> {
        lock(&self.receipt).result.clone()
    }
    pub(super) fn dispatched(&self) -> bool {
        lock(&self.receipt).dispatched
    }
    pub(super) fn started(&self) -> bool {
        lock(&self.receipt).action.is_none()
    }
    pub(super) fn complete(&self) {
        let resume = lock(&self.receipt).resume.take();
        if let Some(resume) = resume {
            resume();
        }
    }
}
impl Drop for Request {
    fn drop(&mut self) {
        detach(&self.receipt);
    }
}
fn detach(receipt: &Mutex<Receipt>) {
    let (action, resume) = {
        let mut receipt = lock(receipt);
        receipt.detached = true;
        let action = receipt.action.take();
        if action.is_some() {
            receipt.result = Some(Err(chain::Failure {
                progress: Some(chain::Report::default()),
                error: chain::Error::Closed,
            }));
        }
        (action, receipt.resume.take())
    };
    if let Some(action) = action {
        action(Err(chain::Error::Closed));
    }
    if let Some(resume) = resume {
        resume();
    }
}
// Importer stop can close parked work without waiting for a blocked producer
// callback. Dispatched writes keep their actual result and completion owner.
#[derive(Default)]
pub(in crate::chain) struct Registry {
    closed: bool,
    entries: Vec<std::sync::Weak<Mutex<Receipt>>>,
}
impl Registry {
    pub(in crate::chain) fn register(&mut self, request: &Request) -> bool {
        if self.closed {
            return false;
        }
        self.entries.retain(|entry| entry.strong_count() > 0);
        self.entries.push(Arc::downgrade(&request.receipt));
        true
    }
    pub(in crate::chain) fn close(registry: &Mutex<Self>) {
        let entries = {
            let mut registry = lock(registry);
            registry.closed = true;
            std::mem::take(&mut registry.entries)
        };
        for entry in entries {
            if let Some(receipt) = entry.upgrade() {
                detach(&receipt);
            }
        }
    }
}
pub(in crate::chain) struct Writing {
    receipt: Arc<Mutex<Receipt>>,
    finished: bool,
}
impl Writing {
    pub(in crate::chain) fn finish(mut self, result: Result, resume: Resume) {
        self.finished = true;
        let detached = {
            let mut receipt = lock(&self.receipt);
            receipt.result = Some(result);
            if !receipt.detached {
                receipt.resume = Some(resume);
                return;
            }
            receipt.detached
        };
        if detached {
            resume();
        }
    }
}
impl Drop for Writing {
    fn drop(&mut self) {
        if !self.finished {
            lock(&self.receipt).result = Some(Err(chain::Failure {
                progress: None,
                error: if std::thread::panicking() {
                    chain::Error::WorkerPanicked
                } else {
                    chain::Error::Closed
                },
            }));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ae_protocol::ConsensusAlgorithm;

    #[test]
    fn native_active_module_gate_survives_owner_exit() {
        let native: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/erlang_active_consensus.json"
        ))
        .unwrap();
        let algorithm = |v: &serde_json::Value| match v.as_str().unwrap() {
            "cuckoo" => ConsensusAlgorithm::Cuckoo,
            "on_demand" => ConsensusAlgorithm::OnDemand,
            _ => panic!(),
        };
        assert_eq!(native["rows"].as_array().unwrap().len(), 432);
        for row in native["rows"].as_array().unwrap() {
            let owner = Arc::new(Mutex::new(algorithm(&row["active"])));
            let route = Route(std::sync::Weak::new(), owner.clone());
            drop(owner);
            assert!(route.0.upgrade().is_none());
            let result = route.check_consensus(algorithm(&row["incoming"]));
            if row["reply"] == "special_consensus_active" {
                assert_eq!(result, Err(chain::Error::SpecialConsensusActive), "{row}");
                assert_eq!(row["insert_calls"], 0);
            } else {
                assert_eq!(result, Ok(()), "{row}");
            }
        }
    }
}
