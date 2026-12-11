use super::{Exit, Handle, Status};
use ae_sync::observe::{self, process, registry, reporter, statsd};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
};
use tokio::sync::{oneshot, watch};

#[derive(Clone)]
pub(super) struct Settings {
    pub output: statsd::Settings,
    pub probes: crate::configuration::metrics::probes::Selection,
    pub provider: Arc<dyn crate::configuration::metrics::probes::Provider>,
}
pub(super) enum PrepareError {
    Output(observe::Error),
    Probes(crate::configuration::metrics::probes::Failure),
}
impl From<observe::Error> for PrepareError {
    fn from(error: observe::Error) -> Self {
        Self::Output(error)
    }
}
#[derive(Clone, Default)]
struct State {
    ready: bool,
    done: bool,
    error: Option<observe::Error>,
}
#[derive(Clone)]
pub(super) struct View {
    pub client: statsd::Client,
    pub process: Option<process::Client>,
    reporter: Option<reporter::Client>,
    registry: Option<registry::Client>,
    closing: Arc<AtomicBool>,
    stopping: watch::Sender<bool>,
    state: watch::Receiver<State>,
}
impl View {
    pub fn stop(&self) {
        self.closing.store(true, Ordering::Release);
        if let Some(process) = &self.process {
            process.shutdown();
        }
        if let Some(registry) = &self.registry {
            registry.shutdown();
        }
        self.stopping.send_replace(true);
    }
    pub fn apply(&self, mut status: Status) -> Status {
        let info = self.client.info();
        let state = self.state.borrow();
        status.ready &=
            state.ready && !self.closing.load(Ordering::Acquire) && (info.ready || !info.running);
        if let Some(reporter) = self.client.reporter() {
            status.ready &= reporter.info().running;
            status.joined &= reporter.info().joined;
        }
        if let Some(registry) = &self.registry {
            let info = registry.info();
            status.ready &=
                info.running && !info.closing && info.managers.iter().all(|m| m.running);
            status.joined &= info.joined;
        }
        if let Some(process) = &self.process {
            let info = process.info();
            status.ready &= info.ready && info.running && !info.closing;
            status.joined &= info.joined;
        }
        status.joined &= info.joined && state.done;
        status.running |= !state.done;
        if let Some(error) = &state.error {
            status.metrics_error = Some(error.clone());
        }
        status.metrics = Some(info);
        status
    }
    pub fn done(&self) -> bool {
        self.state.borrow().done
    }
    pub async fn changed(&mut self) {
        tokio::select! { _ = self.client.changed() => (), _ = self.state.changed() => (), _ = async { self.reporter.as_mut().expect("configured reporter").changed().await }, if self.reporter.is_some() => (), _ = async { self.registry.as_mut().expect("configured registry").changed().await }, if self.registry.is_some() => (), _ = async { self.process.as_mut().expect("configured process collector").changed().await }, if self.process.is_some() => () }
    }
    pub fn exit(&self, exit: Exit) -> Exit {
        Exit::Application {
            inner: Box::new(exit),
            metrics: self.client.info(),
            error: self.state.borrow().error.clone(),
        }
    }
}
pub(super) struct Owner {
    view: View,
    parent: Option<Handle>,
    abandon: watch::Sender<bool>,
    bind: Option<oneshot::Sender<Handle>>,
    thread: Option<thread::JoinHandle<()>>,
}
impl Owner {
    pub fn prepare(
        settings: Settings,
        prefix: String,
        database: &Arc<ae_storage::Database>,
    ) -> Result<Self, PrepareError> {
        let Settings {
            output: settings,
            probes,
            provider,
        } = settings;
        let pipeline = settings.pipeline.clone();
        let budget = observe::supervision::Budget::default();
        let worker = if pipeline.is_some() {
            statsd::supervision::Owner::prepare_with_parent(settings, budget.clone())?
        } else {
            statsd::supervision::Owner::prepare(settings)?
        };
        let (registry, reporter, client, binding, process) = if pipeline.is_some() {
            let limits = reporter::Limits::default();
            // 8 predefined +16 queue +15 optional-monitor probes =39. Adding
            // twelve queue probes preserves the previous five-owner headroom.
            // Only this application constructor uses 44; shared byte/request
            // limits and the standalone Store default 32 remain unchanged.
            let store = Arc::new(
                reporter::Store::with_histogram_owners(limits, 44)
                    .map_err(observe::Error::Reporter)?,
            );
            let registry = registry::Owner::spawn_with_parent(store.clone(), budget.clone())
                .map_err(observe::Error::Registry)?;
            let feed = registry::predefined::Feed::install(store.clone())
                .map_err(observe::Error::Registry)?;
            store
                .configure_probe_catalog()
                .map_err(observe::Error::Registry)?;
            probes
                .install(&store, database, provider.as_ref())
                .map_err(PrepareError::Probes)?;
            crate::http::jobs::metrics::install(&store);
            let process = matches!(
                &probes,
                crate::configuration::metrics::probes::Selection::RustDefault
            )
            .then(|| process::Owner::spawn(&store))
            .transpose()
            .map_err(|_| observe::Error::Configuration)?;
            let binding = database
                .instrumentation()
                .bind(feed.clone())
                .map_err(|_| observe::Error::Configuration)?;
            let reporter =
                reporter::Owner::spawn_with_parent(limits, store.clone(), worker.client(), budget)
                    .map_err(observe::Error::Reporter)?;
            let client = worker
                .client()
                .with_reporter(store, reporter.client())
                .with_registry(registry.client())
                .with_predefined(feed);
            (
                Some(registry),
                Some(reporter),
                client,
                Some(binding),
                process,
            )
        } else {
            (None, None, worker.client(), None, None)
        };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .map_err(|e| observe::Error::Io(e.kind()))?;
        let (bind, parent) = oneshot::channel();
        let (abandon, abandoned) = watch::channel(false);
        let (state, view) = watch::channel(State::default());
        let closing = Arc::new(AtomicBool::new(false));
        let stopped = closing.clone();
        let (stopping, requested) = watch::channel(false);
        let process_client = process.as_ref().map(process::Owner::client);
        let thread = thread::Builder::new()
            .name("ae-application-metrics".into())
            .spawn(move || {
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    runtime.block_on(run(
                        worker,
                        parent,
                        Control {
                            state: &state,
                            closing: stopped,
                            abandoned,
                            stopping: requested,
                            pipeline,
                            prefix,
                            binding,
                            process,
                        },
                        reporter,
                        registry,
                    ))
                }));
                state.send_modify(|s| {
                    if result.is_err() {
                        s.error = Some(observe::Error::Io(std::io::ErrorKind::Other));
                    }
                    s.done = true;
                });
            })
            .map_err(|e| observe::Error::Io(e.kind()))?;
        Ok(Self {
            view: View {
                reporter: client.reporter(),
                registry: client.registry(),
                client,
                process: process_client,
                closing,
                stopping,
                state: view,
            },
            parent: None,
            abandon,
            bind: Some(bind),
            thread: Some(thread),
        })
    }
    pub fn view(&self) -> View {
        self.view.clone()
    }
    pub fn bind(&mut self, mut parent: Handle) {
        // The monitor observes the concrete family root, never its own view.
        parent.metrics = None;
        self.parent = Some(parent.clone());
        let _ = self
            .bind
            .take()
            .expect("single application owner binding")
            .send(parent);
    }
    pub async fn finish(&mut self) {
        while !self.view.done() {
            let _ = self.view.state.changed().await;
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}
impl Drop for Owner {
    fn drop(&mut self) {
        self.view.stop();
        if let Some(parent) = &self.parent {
            parent.request_shutdown();
        }
        self.bind.take();
        self.abandon.send_replace(true);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}
struct Control<'a> {
    state: &'a watch::Sender<State>,
    closing: Arc<AtomicBool>,
    abandoned: watch::Receiver<bool>,
    stopping: watch::Receiver<bool>,
    pipeline: Option<observe::pipeline::Config>,
    prefix: String,
    binding: Option<ae_chain::instrumentation::Binding>,
    process: Option<process::Owner>,
}
async fn run(
    mut worker: statsd::supervision::Owner,
    parent: oneshot::Receiver<Handle>,
    control: Control<'_>,
    mut reporter: Option<reporter::Owner>,
    mut registry: Option<registry::Owner>,
) {
    let Control {
        state,
        closing,
        mut abandoned,
        mut stopping,
        pipeline,
        prefix,
        binding,
        mut process,
    } = control;
    let Ok(parent) = parent.await else {
        if let Some(reporter) = &mut reporter {
            reporter.finish().await;
        }
        worker.finish().await;
        if let Some(process) = &mut process {
            process.finish();
        }
        drop(binding);
        if let Some(registry) = &mut registry {
            registry.finish().await;
        }
        return;
    };
    struct Root(Handle);
    impl Drop for Root {
        fn drop(&mut self) {
            self.0.request_shutdown();
        }
    }
    let _root = Root(parent.clone());
    let mut parent = parent;
    let mut activated = false;
    let mut prepared_stop = false;
    let mut report_client = reporter.as_ref().map(|r| r.client());
    let mut registry_client = registry.as_ref().map(|r| r.client());
    let mut process_client = process.as_ref().map(process::Owner::client);
    loop {
        let root = parent.status();
        if !root.running || *abandoned.borrow() {
            break;
        }
        if let Some(process) = &process_client
            && !process.info().running
            && !prepared_stop
            && !closing.load(Ordering::Acquire)
        {
            state.send_modify(|s| s.error = Some(observe::Error::Io(std::io::ErrorKind::Other)));
            closing.store(true, Ordering::Release);
        }
        if root.ready
            && !activated
            && !closing.load(Ordering::Acquire)
            && process_client.as_ref().is_none_or(|p| p.info().ready)
        {
            if let Some(registry) = &registry_client {
                let admission = if let Some(pow) = parent.pow() {
                    pow.workers().map(|w| w.bindings().admission)
                } else {
                    parent
                        .hyperchain()
                        .and_then(|h| h.workers())
                        .map(|w| w.bindings().admission)
                };
                let result = admission
                    .ok_or(registry::Error::NotFound)
                    .and_then(|admission| registry.bind_pool_probes(admission));
                if let Err(error) = result {
                    state.send_modify(|s| s.error = Some(observe::Error::Registry(error)));
                    closing.store(true, Ordering::Release);
                    continue;
                }
            }
            if let Some(config) = &pipeline {
                let routing = if let Some(pow) = parent.pow() {
                    pow.workers().and_then(|w| w.bindings().routing)
                } else {
                    parent
                        .hyperchain()
                        .and_then(|h| h.workers())
                        .and_then(|w| w.bindings().routing)
                };
                config.set_routing(routing.map(observe::pipeline::Routing::Managed));
            }
            worker.activate();
            if let Some(owner) = &mut reporter {
                let client = owner.client();
                let result = async {
                    client
                        .add(reporter::Config {
                            options: observe::report::Options {
                                prefix: ae_sync::routing::Part::text(&prefix),
                                ..Default::default()
                            },
                            ..Default::default()
                        })?
                        .await?;
                    client
                        .subscribe_application("aec_metrics_main".into())?
                        .await
                }
                .await;
                if let Err(error) = result {
                    state.send_modify(|s| s.error = Some(observe::Error::Reporter(error)));
                }
            }
            activated = true;
            state.send_modify(|s| s.ready = true);
        }
        if let Some(registry) = &registry_client {
            let info = registry.info();
            if !info.running && !prepared_stop && !closing.load(Ordering::Acquire) {
                state.send_modify(|s| {
                    s.error = Some(observe::Error::Registry(
                        info.last_error.unwrap_or(registry::Error::Closed),
                    ))
                });
                closing.store(true, Ordering::Release);
            }
        }
        if closing.load(Ordering::Acquire) && !prepared_stop {
            prepared_stop = true;
            if let Some(process) = &process_client {
                process.shutdown();
            }
            if let Some(registry) = &registry_client {
                registry.shutdown();
            }
            if let Some(owner) = &mut reporter {
                if activated {
                    let result = match owner.client().enable("aec_metrics_main".into(), false) {
                        Ok(ticket) => ticket.await,
                        Err(error) => Err(error),
                    };
                    if let Err(error) = result {
                        state.send_modify(|s| s.error = Some(observe::Error::Reporter(error)));
                    }
                }
                // Close admission and join every reporter callback before input
                // disable, including when a control receipt could not be admitted.
                owner.finish().await;
            }
            if activated && let Some(input) = worker.client().input() {
                let result = match input.prepare_stop() {
                    Ok(ticket) => {
                        tokio::time::timeout(std::time::Duration::from_secs(5), ticket.wait())
                            .await
                            .map_err(|_| observe::Error::Timeout)
                            .and_then(|r| r.map_err(observe::Error::Pipeline))
                    }
                    Err(observe::pipeline::Error::Closed) => Ok(()),
                    Err(e) => Err(observe::Error::Pipeline(e)),
                };
                if let Err(error) = result {
                    state.send_modify(|s| s.error = Some(error));
                }
            }
            // Keep routing and all family workers alive through the input /
            // filter acknowledgement. Final logger retirement joins resources.
            parent.request_shutdown();
            worker.client().request_shutdown();
        }
        if let Some(owner) = &reporter {
            let info = owner.client().info();
            if !info.running && !info.recovering && !prepared_stop {
                state.send_modify(|s| {
                    s.error = Some(observe::Error::Reporter(
                        info.last_error.unwrap_or(reporter::Error::Closed),
                    ))
                });
            }
        }
        worker.poll().await;
        let error = worker.handle().status().last_error;
        if error.is_some() && state.borrow().error != error {
            // Logger startup/recovery is independent of the family root.
            // The supervision handle also exposes an exhausted parent boundary.
            state.send_modify(|s| s.error = error);
        }
        tokio::select! { _ = async { report_client.as_mut().expect("configured reporter").changed().await }, if report_client.is_some() && !prepared_stop => (), _ = async { registry_client.as_mut().expect("configured registry").changed().await }, if registry_client.is_some() && !prepared_stop => (), _ = async { process_client.as_mut().expect("configured process collector").changed().await }, if process_client.is_some() && !prepared_stop => (), _ = abandoned.changed() => break, _ = parent.changed() => (), _ = worker.changed() => (), _ = stopping.changed(), if !prepared_stop => () }
    }
    if let Some(owner) = &mut reporter {
        owner.finish().await;
    }
    worker.finish().await;
    if let Some(process) = &mut process {
        process.finish();
    }
    drop(binding);
    if let Some(registry) = &mut registry {
        registry.finish().await;
    }
}
