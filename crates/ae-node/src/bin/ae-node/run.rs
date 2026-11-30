use super::{application, emit};
use ae_node::release::control;
use std::{
    collections::BTreeMap, ffi::OsString, future::Future, path::PathBuf, pin::Pin, time::Duration,
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
struct Launch {
    arguments: application::command::Arguments,
    cwd: PathBuf,
    environment: BTreeMap<OsString, OsString>,
    executable: PathBuf,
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
    };
    let mut owner = control::Owner::new();
    let control = launch
        .arguments
        .control_socket
        .as_deref()
        .map(|p| control::Server::bind(p, owner.handle()))
        .transpose()?;
    let result: Result<()> = async {
        loop {
            if !generation(
                &launch,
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
    #[cfg(unix)]
    if let Some(monitor) = progress.monitor {
        let notified = monitor.finish(result.is_ok() && joined.is_ok()).await;
        if result.is_ok() && joined.is_ok() {
            notified?;
        }
    }
    result?;
    joined?;
    Ok(())
}
async fn generation<F: Future<Output = ()>>(
    launch: &Launch,
    owner: &mut control::Owner,
    control: Option<&control::Server>,
    notification: &mut Option<ae_node::release::daemon::Notification>,
    progress: &Progress,
    mut shutdown: Pin<&mut F>,
) -> Result<bool> {
    let mut listener = launch
        .arguments
        .admin_socket
        .as_deref()
        .map(ae_node::admin::Listener::bind)
        .transpose()?;
    let admin_path = listener
        .as_ref()
        .map(|l| l.path().to_string_lossy().into_owned());
    let prepared =
        launch
            .arguments
            .clone()
            .prepare(&launch.cwd, &launch.environment, &launch.executable)?;
    let identity = prepared.configured().chain().identity().clone();
    let mut running = prepared.launch()?;
    let mut handle = running.handle();
    let mut requested = None;
    let started = tokio::select! {
        biased;
        _ = shutdown.as_mut() => None,
        action = owner.next() => { requested=action; None },
        result = running.start_http() => Some(result),
    };
    let mut failure: Option<Box<dyn std::error::Error>> = None;
    let mut admin = None;
    match started {
        None => (),
        Some(Err(error)) => failure = Some(Box::new(error)),
        Some(Ok(listeners)) => {
            admin = listener.take().map(|l| l.start(handle.clone()));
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
                    _ = shutdown.as_mut() => Err(std::io::Error::new(std::io::ErrorKind::Interrupted,"daemon startup interrupted")),
                    result = notification.ready() => result,
                };
            }
            if ready.is_ok() {
                ready = tokio::select! {
                    biased;
                    _=shutdown.as_mut()=>Err(std::io::Error::new(std::io::ErrorKind::Interrupted,"supervised startup interrupted")),
                    result=progress.ready()=>result,
                };
            }
            if let Err(error) = ready {
                failure = Some(Box::new(error));
            } else {
                loop {
                    // Terminal receipts free bounded production output capacity.
                    while handle.try_output().is_some() {}
                    let status = handle.status();
                    if !status.running || status.failure.is_some() {
                        break;
                    }
                    if control.is_some_and(|c| c.is_finished()) {
                        failure = Some("release control stopped unexpectedly".into());
                        break;
                    }
                    if admin.as_ref().is_some_and(|a| a.is_finished()) {
                        failure = Some("admin service stopped unexpectedly".into());
                        break;
                    }
                    tokio::select! {
                        biased;
                        _ = shutdown.as_mut() => break,
                        action = owner.next() => { requested=action; break; },
                        result = handle.changed() => { if result.is_err() { break; } },
                        _ = tokio::time::sleep(Duration::from_millis(20)) => (),
                    }
                }
            }
        }
    }
    let restart = requested == Some(control::Action::Restart);
    owner.quiesce(restart);
    if let Some(admin) = &admin {
        admin.stop_accepting();
    }
    drop(listener);
    let exit = running.shutdown().await;
    if let Some(admin) = admin
        && let Err(error) = admin.join().await
    {
        failure = Some(Box::new(error));
    }
    let exit = exit?;
    let status = exit.status();
    emit(
        serde_json::json!({"event":"stopped","joined":status.joined,"failed":status.failure.is_some() || failure.is_some()}),
    )?;
    if let Some(error) = failure {
        return Err(error);
    }
    if !status.joined || status.failure.is_some() {
        return Err("node stopped with a runtime failure".into());
    }
    Ok(restart)
}
