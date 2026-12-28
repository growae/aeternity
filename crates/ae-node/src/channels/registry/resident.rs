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
    pending: Mutex<Pending>,
    wake: Notify,
}
#[derive(Default)]
struct Pending {
    handoff: Option<updates::Handoff>,
    ready: Option<Ready>,
}
struct Ready {
    running: updates::Running,
    operation_timeout: std::time::Duration,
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
        let mut pending = self
            .shared
            .pending
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if self.shared.handle.stopping() {
            return None;
        }
        let result = pending.handoff.take();
        if result.is_some() {
            self.shared.wake.notify_one();
        }
        result
    }
    // Admission and transfer are synchronous. A rejected retry keeps the live
    // handoff parked; an accepted retry belongs to the supervisor immediately,
    // even if every Resident is dropped before that supervisor is scheduled.
    pub fn resume(
        &self,
        parent: &runtime::Handle,
        config: updates::Config,
    ) -> Result<(), updates::Error> {
        let mut pending = self
            .shared
            .pending
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if self.shared.handle.stopping() {
            return Err(updates::Error::Stopped);
        }
        if pending.handoff.is_none() {
            return Err(updates::Error::Completed);
        }
        let operation_timeout = config.operation_timeout;
        let running = parent.resume_channel_updates_with_delivery(
            &mut pending.handoff,
            config,
            updates::InbandDelivery::Managed,
        )?;
        pending.ready = Some(Ready {
            running,
            operation_timeout,
        });
        self.shared.wake.notify_one();
        Ok(())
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
            pending: Mutex::new(Pending::default()),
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
    let mut result = tokio::select! {
        biased;
        _=stopped(&mut stop)=>{running.stop();running.join().await},
        result=running.join()=>result,
    };
    let mut operation_timeout = running.operation_timeout();
    loop {
        running.publish_outcome(matches!(result, Ok(updates::Outcome::Handoff(_))));
        match result {
            Ok(updates::Outcome::Handoff(handoff)) => {
                shared
                    .pending
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .handoff = Some(*handoff);
                publish.send_replace(Status::Handoff);
                loop {
                    if *stop.borrow() {
                        let pending = std::mem::take(
                            &mut *shared.pending.lock().unwrap_or_else(|e| e.into_inner()),
                        );
                        if let Some(handoff) = pending.handoff {
                            handoff
                                .session
                                .terminate(
                                    client::ExitReason::Local("stopped".into()),
                                    Instant::now() + operation_timeout,
                                )
                                .await;
                        }
                        if let Some(ready) = pending.ready {
                            // Stop may win before an accepted retry is observed.
                            // The queued owner must still be stopped and joined.
                            let _ = join_ready(ready, &mut stop).await;
                        }
                        running.publish_outcome(false);
                        publish.send_replace(Status::Failed(Arc::new(service::Error::Stopped)));
                        return;
                    }
                    let (ready, parked) = {
                        let mut pending = shared.pending.lock().unwrap_or_else(|e| e.into_inner());
                        (pending.ready.take(), pending.handoff.is_some())
                    };
                    if let Some(ready) = ready {
                        operation_timeout = ready.operation_timeout;
                        running.publish_updates(ready.running.handle.clone());
                        publish.send_replace(Status::Running);
                        result = join_ready(ready, &mut stop).await;
                        break;
                    }
                    if !parked {
                        publish.send_replace(Status::Released);
                        return;
                    }
                    tokio::select! {_ = stopped(&mut stop)=>(),_ = shared.wake.notified()=>()}
                }
            }
            Ok(updates::Outcome::Stopped(result)) => {
                publish.send_replace(Status::Stopped(result));
                return;
            }
            Err(error) => {
                publish.send_replace(Status::Failed(Arc::new(error)));
                return;
            }
        }
    }
}
async fn join_ready(
    mut ready: Ready,
    stop: &mut watch::Receiver<bool>,
) -> Result<updates::Outcome, service::Error> {
    tokio::select! {
        biased;
        _=stopped(stop)=>{
            ready.running.stop();
            if let Ok(updates::Outcome::Handoff(handoff))=ready.running.join().await {
                handoff.session.terminate(client::ExitReason::Local("stopped".into()),Instant::now()+ready.operation_timeout).await;
            }
            Err(service::Error::Stopped)
        },
        result=ready.running.join()=>result.map_err(service::Error::Updates),
    }
}
