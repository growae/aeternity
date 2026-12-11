use super::{
    startup::fresh::Settings,
    websocket::{self, jobs},
};
use crate::{
    configuration::{channels, resolution::Resolved},
    runtime,
};
use ae_channels::{
    admission::{self, Admission},
    listener::{self, manager},
    noise::cleanup,
    noise::session::Budget,
    routing::Router,
};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use tokio::{net::TcpStream, sync::watch, task::JoinHandle};

#[cfg(feature = "test-support")]
pub mod test_support;
#[cfg(test)]
mod tests;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    RestartIntensity,
    SupervisorLost,
    Configuration,
    Admission(admission::Error),
    Listeners(manager::Error),
    Jobs(jobs::Error),
    SocketCleanup(std::io::ErrorKind),
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for Error {}
#[derive(Debug, Clone)]
pub struct Status {
    pub failure: Option<Error>,
    pub websockets: usize,
    pub admitted: usize,
    pub retiring: usize,
    pub socket_cleanup: cleanup::Status,
    pub jobs: jobs::Status,
    pub listeners: manager::Snapshot,
    pub closed: bool,
    pub joined: bool,
}
struct Shared {
    recording: super::recording::Control,
    restarts: super::supervision::Restarts,
    clients: websocket::clients::Registry,
    manager: manager::Manager,
    jobs: jobs::Owner,
    socket_cleanup: cleanup::Owner,
    settings: Arc<Settings>,
    closed: AtomicBool,
    stopping: watch::Sender<bool>,
    watcher_done: AtomicBool,
    failure: Mutex<Option<Error>>,
    retirements: Mutex<Option<Arc<super::registry::retirement::Registry>>>,
    #[cfg(test)]
    task_control: tests::TaskControl,
}
impl Shared {
    fn retiring(&self) -> usize {
        self.retirements
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .map_or(0, |registry| registry.count())
    }
    fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.recording.begin_close();
        self.clients.close();
        self.stopping.send_replace(true);
        self.settings.admission.close();
        self.jobs.close();
        self.manager.close();
        self.socket_cleanup.close();
    }
}
// Only this node owner determines service lifetime. Handles retained by HTTP or
// actors cannot keep admission or listener creation open after it is dropped.
pub(crate) struct Owner(Arc<Shared>, Option<JoinHandle<()>>);
#[derive(Clone)]
pub(crate) struct Handle(Arc<Shared>);
#[derive(Clone)]
pub(crate) struct Updates {
    listeners: watch::Receiver<()>,
    admission: watch::Receiver<()>,
}
impl Updates {
    pub(crate) async fn changed(&mut self) -> Result<(), watch::error::RecvError> {
        tokio::select! {
            result = self.listeners.changed() => result,
            result = self.admission.changed() => result,
        }
    }
}
impl Owner {
    pub fn prepare(
        resolved: &Resolved<'_>,
        diagnostics: Option<Arc<dyn ae_channels::diagnostics::Output>>,
    ) -> Result<Self, Error> {
        let plan = channels::Plan::resolve(resolved).map_err(|_| Error::Configuration)?;
        let recording = super::recording::Control::new(diagnostics);
        let diagnostics = Some(recording.output());
        let jobs = jobs::Owner::new(
            jobs::Policy::resolve(resolved).map_err(Error::Jobs)?,
            Default::default(),
        )
        .map_err(Error::Jobs)?;
        let router = Router::new(Default::default()).map_err(|_| Error::Configuration)?;
        let budget = Budget::new(64 << 20, 64 << 20).map_err(|_| Error::Configuration)?;
        // Native port authorization belongs to aesc_checks at admission time.
        // The manager must also serve newly allowed ports after a policy update.
        let manager = manager::Manager::new(
            router.clone(),
            budget.clone(),
            listener::Intake::new(128).map_err(|_| Error::Configuration)?,
            listener::Config {
                diagnostics: diagnostics.clone(),
                ..Default::default()
            },
            manager::Config {
                owners: 4096,
                ..Default::default()
            },
        )
        .map_err(Error::Listeners)?;
        manager.supervise().map_err(Error::Listeners)?;
        manager
            .prepare_initial(&plan.listeners)
            .map_err(Error::Listeners)?;
        let socket_cleanup =
            cleanup::Owner::new(4096, 4).map_err(|error| Error::SocketCleanup(error.kind()))?;
        let settings = Arc::new(Settings {
            configuration: None,
            admission: Admission::new(plan.policy.limit(), 4096),
            ports: plan.policy.ports,
            listeners: manager.handle(),
            router,
            budget,
            bind: ([0, 0, 0, 0]).into(),
            transport: ae_channels::opening::Config {
                diagnostics,
                socket_cleanup: Some(socket_cleanup.handle()),
                ..Default::default()
            },
            service: Default::default(),
        });
        Ok(Self(
            Arc::new(Shared {
                recording,
                restarts: Default::default(),
                clients: Default::default(),
                manager,
                jobs,
                socket_cleanup,
                settings,
                closed: AtomicBool::new(false),
                stopping: watch::channel(false).0,
                watcher_done: AtomicBool::new(true),
                failure: Mutex::new(None),
                retirements: Mutex::new(None),
                #[cfg(test)]
                task_control: Default::default(),
            }),
            None,
        ))
    }
    pub fn set_configuration(
        &mut self,
        configuration: Option<crate::configuration::updates::Client>,
    ) {
        Arc::get_mut(
            &mut Arc::get_mut(&mut self.0)
                .expect("unpublished channel owner")
                .settings,
        )
        .expect("unpublished channel settings")
        .configuration = configuration.map(channels::Live::new);
    }
    pub fn handle(&self) -> Handle {
        Handle(self.0.clone())
    }
    pub fn activate(&self) {
        self.0
            .manager
            .activate()
            .expect("unpublished prepared listeners");
    }
    pub fn bind(&mut self, mut parent: runtime::Handle) {
        struct Done(Arc<Shared>, runtime::Handle);
        impl Done {
            fn close(&self) {
                // Claim closure before reporting task loss, so an intentional
                // shutdown that already closed admission is never a new fault.
                let unexpected =
                    !self.0.closed.swap(true, Ordering::AcqRel) && self.1.runtime_running();
                let exhausted = self.0.restarts.exhausted();
                let failed = {
                    let mut failure = self.0.failure.lock().unwrap_or_else(|e| e.into_inner());
                    if unexpected && !exhausted {
                        failure.get_or_insert(Error::SupervisorLost);
                    }
                    failure.is_some() || exhausted
                };
                self.0.close();
                if failed {
                    self.1.request_shutdown();
                }
            }
        }
        impl Drop for Done {
            fn drop(&mut self) {
                #[cfg(test)]
                self.0.task_control.finished();
                self.0.watcher_done.store(true, Ordering::Release);
                self.close();
            }
        }
        assert!(self.1.is_none());
        *self.0.retirements.lock().unwrap_or_else(|e| e.into_inner()) =
            Some(parent.information.channel_registry.1.clone());
        self.0.watcher_done.store(false, Ordering::Release);
        // This guard is captured before spawning, including when the task is
        // cancelled before its future receives a first poll.
        let done = Done(self.0.clone(), parent.clone());
        let mut stopping = self.0.stopping.subscribe();
        let task = async move {
            let mut retry = None;
            while !*stopping.borrow() && parent.runtime_running() {
                if let Err(error) = done.0.settings.admission.check() {
                    if !done.0.closed.load(Ordering::Acquire) {
                        *done.0.failure.lock().unwrap_or_else(|e| e.into_inner()) =
                            Some(Error::Admission(error));
                    }
                    break;
                }
                if retry.is_none_or(|at| tokio::time::Instant::now() >= at) {
                    match done.0.manager.recover(|| {
                        !done.0.closed.load(Ordering::Acquire) && done.0.restarts.admit()
                    }) {
                        Ok(_) => retry = None,
                        Err(manager::Error::RecoveryDenied) => break,
                        Err(manager::Error::Closed) if done.0.closed.load(Ordering::Acquire) => {
                            break;
                        }
                        Err(manager::Error::Listener(_)) => {
                            // A failed bind is another restart attempt, with a
                            // bounded delay rather than a tight retry loop.
                            retry = Some(
                                tokio::time::Instant::now() + std::time::Duration::from_millis(100),
                            );
                        }
                        Err(error) => {
                            *done.0.failure.lock().unwrap_or_else(|e| e.into_inner()) =
                                Some(Error::Listeners(error));
                            break;
                        }
                    }
                }
                tokio::select! {
                    _=stopping.changed()=>break,
                    changed=parent.changed()=>if changed.is_err() { break; },
                    _=async { tokio::time::sleep_until(retry.expect("scheduled retry")).await }, if retry.is_some()=>(),
                }
            }
            done.close();
            parent.information.channel_registry.finish().await;
            done.0.manager.finish().await;
            done.0.jobs.finish().await;
            done.0.socket_cleanup.finish().await;
        };
        #[cfg(test)]
        let task = tests::observe_task(self.0.clone(), task);
        self.1 = Some(tokio::spawn(task));
    }
    pub async fn finish(mut self, frontends_joined: bool) {
        self.0.close();
        if let Some(task) = self.1.take() {
            let _ = task.await;
        }
        self.0.manager.finish().await;
        self.0.jobs.finish().await;
        self.0.socket_cleanup.finish().await;
        self.0
            .recording
            .finish_close(if frontends_joined && Handle(self.0.clone()).joined() {
                super::recording::Completion::Joined
            } else {
                super::recording::Completion::Incomplete
            });
    }
}
impl Drop for Owner {
    fn drop(&mut self) {
        self.0.close();
        if let Some(task) = self.1.take() {
            task.abort();
        }
        self.0.recording.close();
    }
}
impl Handle {
    pub(crate) fn recording(&self) -> &super::recording::Control {
        &self.0.recording
    }
    pub(super) fn socket_cleanup(&self) -> cleanup::Handle {
        self.0.socket_cleanup.handle()
    }
    pub(crate) fn failure(&self) -> Option<Error> {
        if self.0.restarts.exhausted() {
            Some(Error::RestartIntensity)
        } else if self.0.socket_cleanup.handle().status().failed {
            Some(Error::SocketCleanup(std::io::ErrorKind::Other))
        } else {
            self.0
                .failure
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone()
        }
    }
    pub(crate) fn subscribe(&self) -> Updates {
        Updates {
            listeners: self.0.manager.subscribe(),
            admission: self.0.settings.admission.subscribe(),
        }
    }
    pub(crate) fn readiness(&self) -> Result<bool, Error> {
        if let Some(error) = self.failure() {
            return Err(error);
        }
        if self.0.closed.load(Ordering::Acquire) {
            return Ok(false);
        }
        self.0
            .settings
            .admission
            .check()
            .map_err(Error::Admission)?;
        let listeners = self.0.manager.snapshot().map_err(Error::Listeners)?;
        if listeners.closed {
            return Err(Error::Listeners(manager::Error::Closed));
        }
        if listeners
            .bindings
            .iter()
            .any(|b| b.preconfigured && b.status != manager::Status::Listening)
        {
            return Err(Error::Listeners(manager::Error::Unavailable));
        }
        Ok(true)
    }
    pub(super) fn restart_worker(&self) -> bool {
        if self.0.closed.load(Ordering::Acquire) {
            return false;
        }
        if self.0.restarts.admit() {
            true
        } else {
            self.0.close();
            false
        }
    }
    pub(crate) fn clients(&self) -> websocket::clients::Registry {
        self.0.clients.clone()
    }
    pub fn live_policy(&self, enabled: bool) {
        if let Some(policy) = &self.0.settings.configuration {
            policy.set_enabled(enabled);
        }
    }
    pub fn close(&self) {
        self.0.close();
    }
    pub fn joined(&self) -> bool {
        let jobs = self.0.jobs.handle().status();
        self.0.closed.load(Ordering::Acquire)
            && self.0.clients.count() == 0
            && self.0.watcher_done.load(Ordering::Acquire)
            && self.0.settings.admission.joined()
            && self.0.retiring() == 0
            && jobs.active == 0
            && jobs.waiting == 0
            && self.0.manager.joined()
            && self.0.socket_cleanup.handle().status().joined
    }
    pub fn status(&self) -> Result<Status, Error> {
        let websockets = self.0.clients.count();
        let admitted = self
            .0
            .settings
            .admission
            .admitted()
            .map_err(Error::Admission)?;
        let jobs = self.0.jobs.handle().status();
        let listeners = self.0.manager.snapshot().map_err(Error::Listeners)?;
        let retiring = self.0.retiring();
        let socket_cleanup = self.0.socket_cleanup.handle().status();
        let closed = self.0.closed.load(Ordering::Acquire);
        let joined = closed
            && websockets == 0
            && self.0.watcher_done.load(Ordering::Acquire)
            && admitted == 0
            && retiring == 0
            && socket_cleanup.joined
            && jobs.active == 0
            && jobs.waiting == 0
            && listeners.closed
            && listeners.bindings.is_empty()
            && listeners.owned_leases == 0;
        Ok(Status {
            socket_cleanup,
            failure: self.readiness().err(),
            websockets,
            admitted,
            retiring,
            jobs,
            listeners,
            closed,
            joined,
        })
    }
    pub async fn serve(
        &self,
        stream: TcpStream,
        parent: runtime::Handle,
        config: websocket::Config,
    ) {
        if self.0.closed.load(Ordering::Acquire) {
            return;
        }
        let _ = websocket::serve_queued(
            stream,
            parent,
            self.0.settings.clone(),
            config,
            self.0.jobs.handle(),
        )
        .await;
    }
}
