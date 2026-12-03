use super::super::update_service as updates;
use super::*;
use tokio::{
    sync::{Notify, watch},
    task::JoinHandle,
    time::{Instant, timeout_at},
};
#[derive(Clone, Debug)]
pub enum Status {
    Running,
    Handoff,
    Released,
    Stopped(updates::Stopped),
    Failed(Arc<service::Error>),
}
struct Shared {
    handle: service::Handle,
    parked: Mutex<Option<updates::Handoff>>,
    wake: Notify,
}
#[derive(Clone)]
pub struct Resident {
    shared: Arc<Shared>,
    status: watch::Receiver<Status>,
}
impl Resident {
    pub fn id(&self) -> Id {
        self.shared.handle.id()
    }
    pub fn handle(&self) -> &service::Handle {
        &self.shared.handle
    }
    pub fn status(&self) -> Status {
        self.status.borrow().clone()
    }
    pub fn stop(&self) {
        self.shared.handle.stop();
    }
    pub async fn changed(&mut self, deadline: Instant) -> Result<Status, service::Error> {
        timeout_at(deadline, self.status.changed())
            .await
            .map_err(|_| service::Error::Timeout)?
            .map_err(|_| service::Error::Completed)?;
        Ok(self.status())
    }
    // Ownership is moved synchronously, so cancellation cannot consume a live
    // outcome. After this explicit transfer the caller owns the session again.
    pub fn take_handoff(&self) -> Option<updates::Handoff> {
        let mut parked = self.shared.parked.lock().unwrap_or_else(|e| e.into_inner());
        if self.shared.handle.stopping() {
            return None;
        }
        let result = parked.take();
        if result.is_some() {
            self.shared.wake.notify_one();
        }
        result
    }
}
pub(super) struct Task {
    pub(super) resident: Resident,
    pub(super) join: JoinHandle<()>,
}
impl Hub {
    pub(super) fn retain(&self, owner: &mut Option<service::Running>) -> Result<Resident, Error> {
        let running = owner.as_ref().ok_or(Error::Binding)?;
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if state.closed {
            return Err(Error::Closed);
        }
        let id = running.handle.id();
        if !state.entries.contains_key(&id) {
            return Err(Error::Binding);
        }
        if state.tasks.contains_key(&id) {
            return Err(Error::AlreadyRetained);
        }
        let runtime = tokio::runtime::Handle::try_current().map_err(|_| Error::Closed)?;
        let stopped = running.handle.stopped();
        let (publish, status) = watch::channel(Status::Running);
        let shared = Arc::new(Shared {
            handle: running.handle.clone(),
            parked: Mutex::new(None),
            wake: Notify::new(),
        });
        let resident = Resident {
            shared: shared.clone(),
            status,
        };
        let running = owner.take().expect("validated service owner");
        let join = runtime.spawn(supervise(running, shared, stopped, publish));
        state.tasks.insert(
            id,
            Task {
                resident: resident.clone(),
                join,
            },
        );
        Ok(resident)
    }
}
async fn stopped(signal: &mut watch::Receiver<bool>) {
    if !*signal.borrow() {
        let _ = signal.changed().await;
    }
}
async fn supervise(
    mut running: service::Running,
    shared: Arc<Shared>,
    mut stop: watch::Receiver<bool>,
    publish: watch::Sender<Status>,
) {
    let result = tokio::select! {
        biased;
        _=stopped(&mut stop)=>{running.stop();running.join().await},
        result=running.join()=>result,
    };
    match result {
        Ok(updates::Outcome::Handoff(handoff)) => {
            *shared.parked.lock().unwrap_or_else(|e| e.into_inner()) = Some(*handoff);
            publish.send_replace(Status::Handoff);
            loop {
                if *stop.borrow() {
                    let handoff = shared
                        .parked
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .take();
                    if let Some(handoff) = handoff {
                        handoff
                            .session
                            .terminate(
                                client::ExitReason::Local("stopped".into()),
                                Instant::now() + running.operation_timeout(),
                            )
                            .await;
                    }
                    publish.send_replace(Status::Failed(Arc::new(service::Error::Stopped)));
                    return;
                }
                if shared
                    .parked
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .is_none()
                {
                    publish.send_replace(Status::Released);
                    return;
                }
                tokio::select! {_ = stopped(&mut stop)=>(),_ = shared.wake.notified()=>()}
            }
        }
        Ok(updates::Outcome::Stopped(result)) => {
            publish.send_replace(Status::Stopped(result));
        }
        Err(error) => {
            publish.send_replace(Status::Failed(Arc::new(error)));
        }
    }
}
