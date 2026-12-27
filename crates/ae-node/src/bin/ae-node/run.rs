use super::{application, emit};
use ae_node::release::control;
use std::{
    collections::BTreeMap, ffi::OsString, future::Future, path::PathBuf, pin::Pin, time::Duration,
};

#[path = "run/logging.rs"]
mod logging;
#[path = "run/reload.rs"]
mod reload;
#[path = "run/sync_failures.rs"]
mod sync_failures;
use reload::{Active, Transition};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
struct Launch {
    arguments: application::command::Arguments,
    cwd: PathBuf,
    environment: BTreeMap<OsString, OsString>,
    executable: PathBuf,
    logging: std::sync::OnceLock<ae_node::operational_log::Handle>,
}

pub(super) async fn run(
    arguments: application::command::Arguments,
    notification: Option<ae_node::release::daemon::Notification>,
) -> Result<()> {
    inner(arguments, notification, Progress::default()).await
}
#[derive(Default)]
struct Progress {
    #[cfg(unix)]
    monitor: Option<ae_node::release::supervision::Node>,
}
impl Progress {
    async fn ready(&self) -> std::io::Result<()> {
        #[cfg(unix)]
        if let Some(monitor) = &self.monitor {
            monitor.ready().await?;
        }
        Ok(())
    }
}
#[cfg(unix)]
pub(super) async fn monitored(
    arguments: application::command::Arguments,
    monitor: ae_node::release::supervision::Node,
) -> Result<()> {
    inner(
        arguments,
        None,
        Progress {
            monitor: Some(monitor),
        },
    )
    .await
}
async fn inner(
    arguments: application::command::Arguments,
    mut notification: Option<ae_node::release::daemon::Notification>,
    progress: Progress,
) -> Result<()> {
    #[cfg(unix)]
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    #[cfg(unix)]
    let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
    #[cfg(unix)]
    let mut lost = progress.monitor.as_ref().map(|m| m.loss());
    let supervisor_lost = async {
        #[cfg(unix)]
        if let Some(lost) = &mut lost {
            while !*lost.borrow_and_update() {
                if lost.changed().await.is_err() {
                    break;
                }
            }
            return;
        }
        std::future::pending::<()>().await;
    };
    let shutdown = async {
        #[cfg(unix)]
        tokio::select! { _ = terminate.recv() => (), _ = interrupt.recv() => (), _ = supervisor_lost => () }
        #[cfg(not(unix))]
        tokio::select! {_ = tokio::signal::ctrl_c()=>(), _ = supervisor_lost=>()}
    };
    tokio::pin!(shutdown);
    let launch = Launch {
        arguments,
        cwd: std::env::current_dir()?,
        environment: std::env::vars_os().collect(),
        executable: std::env::current_exe()?,
        logging: Default::default(),
    };
    let mut owner = control::Owner::new();
    let control = launch
        .arguments
        .control_socket
        .as_deref()
        .map(|p| control::Server::bind(p, owner.handle()))
        .transpose()?;
    let mut log_owner = None;
    let result: Result<()> = async {
        loop {
            if !generation(
                &launch,
                &mut log_owner,
                &mut owner,
                control.as_ref(),
                &mut notification,
                &progress,
                shutdown.as_mut(),
            )
            .await?
            {
                return Ok(());
            }
            // A signal during joined teardown prevents a requested restart.
            tokio::select! {
                biased;
                _ = shutdown.as_mut() => return Ok(()),
                _ = tokio::task::yield_now() => (),
            }
        }
    }
    .await;
    owner.close();
    let joined = match control {
        Some(server) => server.join().await,
        None => Ok(()),
    };
    logging::event(
        &launch,
        if result.is_ok() && joined.is_ok() {
            ae_node::operational_log::Level::Info
        } else {
            ae_node::operational_log::Level::Error
        },
        "release services joined",
    );
    let logged = match log_owner {
        Some(owner) => owner.shutdown().await.map(|_| ()),
        None => Ok(()),
    };
    #[cfg(unix)]
    if let Some(monitor) = progress.monitor {
        let notified = monitor
            .finish(result.is_ok() && joined.is_ok() && logged.is_ok())
            .await;
        if result.is_ok() && joined.is_ok() && logged.is_ok() {
            notified?;
        }
    }
    result?;
    joined?;
    logged?;
    Ok(())
}
async fn generation<F: Future<Output = ()>>(
    launch: &Launch,
    log_owner: &mut Option<ae_node::operational_log::Owner>,
    owner: &mut control::Owner,
    control: Option<&control::Server>,
    notification: &mut Option<ae_node::release::daemon::Notification>,
    progress: &Progress,
    mut shutdown: Pin<&mut F>,
) -> Result<bool> {
    // Capture before binding the generation's admin listener. Ordinary JSON
    // reloads reuse this snapshot; the next full generation reads fresh files.
    let operator =
        launch
            .arguments
            .capture_operator(&launch.cwd, &launch.environment, &launch.executable)?;
    let retained = operator.retained_only().len();
    if retained != 0 {
        eprintln!(
            "operator configuration: {retained} application settings retained without runtime application"
        );
    }
    let mut listener = launch
        .arguments
        .admin_socket
        .as_deref()
        .map(ae_node::admin::Listener::bind)
        .transpose()?;
    let admin_path = listener
        .as_ref()
        .map(|l| l.path().to_string_lossy().into_owned());
    let mut plan = launch.arguments.clone().stage_with_operator(
        &launch.cwd,
        &launch.environment,
        &launch.executable,
        &operator,
    )?;
    logging::prepare(launch, log_owner, &plan)?;
    logging::event(
        launch,
        ae_node::operational_log::Level::Info,
        "node generation starting",
    );
    let mut prepared = plan.clone().open()?;
    logging::bind(launch, &mut prepared)?;
    let identity = prepared.configured().chain().identity().clone();
    let mut active = Active::new(prepared.launch()?);
    let mut handle = active.running.as_ref().unwrap().handle();
    let mut requested = None;
    let started = tokio::select! {
        biased;
        _ = shutdown.as_mut() => None,
        action = owner.next() => { requested=action; None },
        result = active.running.as_mut().unwrap().start_http() => Some(result),
    };
    let mut failure: Option<Box<dyn std::error::Error>> = None;
    match started {
        None => (),
        Some(Err(error)) => failure = Some(Box::new(error)),
        Some(Ok(listeners)) => {
            // Initial start_http activates the owned application publication.
            // Reload candidates instead become accepted only at true commit.
            active.accepted(launch);
            active.admin = listener
                .take()
                .map(|l| logging::start_admin(launch, l, active.running.as_ref().unwrap()));
            let sync = handle
                .connections()
                .and_then(|c| c.current())
                .and_then(|g| g.network.status().listening)
                .map(|a| a.to_string());
            let mut ready = owner.ready().and_then(|()| emit(
                serde_json::json!({"event":"ready","network_id":String::from_utf8_lossy(&identity.network),"genesis":ae_codec::api::encode(ae_codec::api::ApiType::KeyBlockHash,identity.genesis.as_ref()),"family":format!("{:?}",handle.status().family),"active_consensus":handle.status().active_consensus.map(|algorithm|format!("{algorithm:?}")),"sync":sync,"stratum":handle.pow().and_then(|h|h.stratum()).map(|s|s.transport.address().to_string()),"http":listeners.iter().map(|h|h.status().address.to_string()).collect::<Vec<_>>(),"admin":admin_path}),
            ));
            if ready.is_ok()
                && let Some(notification) = notification.take()
            {
                ready = tokio::select! {
                    biased;
                    _ = shutdown.as_mut() => {owner.quiesce(false);Err(std::io::Error::new(std::io::ErrorKind::Interrupted,"daemon startup interrupted"))},
                    _ = owner.receive_stop() => Err(std::io::Error::new(std::io::ErrorKind::Interrupted,"daemon startup stopped")),
                    result = notification.ready() => result,
                };
            }
            if ready.is_ok() {
                ready = tokio::select! {
                    biased;
                    _=shutdown.as_mut()=>{owner.quiesce(false);Err(std::io::Error::new(std::io::ErrorKind::Interrupted,"supervised startup interrupted"))},
                    _=owner.receive_stop()=>Err(std::io::Error::new(std::io::ErrorKind::Interrupted,"supervised startup stopped")),
                    result=progress.ready()=>result,
                };
            }
            if let Err(error) = ready {
                if owner.is_stopping() {
                    requested = Some(control::Action::Stop);
                } else {
                    failure = Some(Box::new(error));
                }
            } else {
                logging::database_access(launch, &plan);
                logging::activated(launch, &handle, "node generation ready");
                let mut failures = sync_failures::Sampler::default();
                loop {
                    // Terminal receipts free bounded production output capacity.
                    logging::drain(launch, &handle);
                    failures.sample(launch, &handle);
                    let status = handle.status();
                    if !status.running || status.failure.is_some() {
                        break;
                    }
                    if control.is_some_and(|c| c.is_finished()) {
                        failure = Some("release control stopped unexpectedly".into());
                        break;
                    }
                    if active.admin.as_ref().is_some_and(|a| a.is_finished()) {
                        failure = Some("admin service stopped unexpectedly".into());
                        break;
                    }
                    tokio::select! {
                        biased;
                        _ = shutdown.as_mut() => break,
                        action = owner.next() => {
                            if action == Some(control::Action::Reload) {
                                let mut transition = Transition { launch, owner, control, progress, shutdown: shutdown.as_mut() };
                                match transition.reload(&mut active, &mut plan, &operator).await {
                                    Ok(true)=>handle=active.running.as_ref().unwrap().handle(),
                                    Ok(false)=>{requested=Some(control::Action::Stop);break;},
                                    Err(error)=>{failure=Some(error);break;},
                                }
                            } else { requested=action; break; }
                        },
                        Some(change) = active.next_transition() => {
                            let mut transition = Transition { launch, owner, control, progress, shutdown: shutdown.as_mut() };
                            match transition.admin(&mut active, &mut plan, change).await {
                                Ok(true)=>handle=active.running.as_ref().unwrap().handle(),
                                Ok(false)=>{requested=Some(control::Action::Stop);break;},
                                Err(error)=>{failure=Some(error);break;},
                            }
                        },
                        result = handle.changed() => { if result.is_err() { break; } },
                        _ = tokio::time::sleep(Duration::from_millis(20)) => (),
                    }
                }
            }
        }
    }
    let restart = requested == Some(control::Action::Restart);
    owner.quiesce(restart);
    drop(listener);
    let failed = Transition {
        launch,
        owner,
        control,
        progress,
        shutdown: shutdown.as_mut(),
    }
    .stop(&mut active, failure.is_some())
    .await?;
    if let Some(error) = failure {
        return Err(error);
    }
    if failed {
        return Err("node stopped with a runtime failure".into());
    }
    Ok(restart && !owner.is_stopping())
}
