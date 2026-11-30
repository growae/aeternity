#![forbid(unsafe_code)]
use ae_node::application::{
    self,
    command::{Command, USAGE},
};
use std::{
    io::{self, Write},
    process::ExitCode,
    time::Duration,
};

fn emit(value: serde_json::Value) -> io::Result<()> {
    let mut out = io::stdout().lock();
    serde_json::to_writer(&mut out, &value)?;
    writeln!(out)?;
    out.flush()
}
fn main() -> ExitCode {
    if let Some(code) = ae_node::release::identity_command(ae_node::release::Binary::Node) {
        return code;
    }
    let command = match Command::parse(std::env::args_os().skip(1)) {
        Ok(Command::Version) => {
            return if writeln!(io::stdout().lock(), "{}", env!("CARGO_PKG_VERSION")).is_ok() {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            };
        }
        Ok(Command::CheckConfig(arguments)) => {
            return ae_node::configuration::checker::run(
                arguments,
                ae_node::configuration::checker::Interface::Release,
            );
        }
        Ok(Command::Help) => {
            println!(
                "{USAGE}\n\n{}\n\n{}",
                ae_node::admin::USAGE,
                ae_node::cli::session::USAGE
            );
            return ExitCode::SUCCESS;
        }
        Err(error) => {
            eprintln!(
                "{error}: {}\n{USAGE}\n\n{}\n\n{}",
                error.detail(),
                ae_node::admin::USAGE,
                ae_node::cli::session::USAGE
            );
            return ExitCode::from(2);
        }
        Ok(command) => command,
    };
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("Cannot start async runtime: {error}");
            return ExitCode::FAILURE;
        }
    };
    let result = match command {
        Command::Run(args) => runtime.block_on(run(*args)).map(|()| ExitCode::SUCCESS),
        Command::Import(args) => runtime.block_on(import(*args)),
        Command::Admin(args) => runtime.block_on(admin(*args)),
        Command::Cli(args) => runtime
            .block_on(ae_node::cli::session::run(args))
            .map(ExitCode::from)
            .map_err(Into::into),
        Command::Help | Command::Version | Command::CheckConfig(_) => {
            unreachable!("handled before runtime startup")
        }
    };
    match result {
        Ok(code) => code,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}
async fn admin(
    arguments: ae_node::admin::Arguments,
) -> Result<ExitCode, Box<dyn std::error::Error>> {
    let status = arguments.is_status();
    let response = ae_node::admin::execute(arguments).await?;
    if response.success {
        io::stdout().lock().write_all(response.text.as_bytes())?;
        Ok(ExitCode::SUCCESS)
    } else {
        if status {
            io::stdout().lock().write_all(response.text.as_bytes())?;
        } else {
            io::stderr().lock().write_all(response.text.as_bytes())?;
        }
        Ok(ExitCode::FAILURE)
    }
}
async fn import(
    arguments: application::command::ImportArguments,
) -> Result<ExitCode, Box<dyn std::error::Error>> {
    use ae_storage::replay::Phase;
    #[cfg(unix)]
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    #[cfg(unix)]
    let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
    let shutdown = async {
        #[cfg(unix)]
        {
            tokio::select! { _ = terminate.recv() => 143, _ = interrupt.recv() => 130 }
        }
        #[cfg(not(unix))]
        {
            let _ = tokio::signal::ctrl_c().await;
            130
        }
    };
    tokio::pin!(shutdown);
    let prepared = arguments.prepare(
        &std::env::current_dir()?,
        &std::env::vars_os().collect(),
        &std::env::current_exe()?,
        Default::default(),
    )?;
    let mut import = prepared.start()?;
    fn status(import: &application::import::Import, event: &str) -> serde_json::Value {
        let progress = import.progress();
        let manifest = import.manifest();
        let phase = match progress.phase {
            Phase::Replay => "replay",
            Phase::Verify => "verify",
            Phase::Complete => "complete",
        };
        serde_json::json!({"event":event,"manifest":hex::encode(manifest.id().0),"network_id":String::from_utf8_lossy(&manifest.network),"blocks":progress.blocks,"total_blocks":manifest.blocks,"chunk":progress.chunk,"phase":phase,"height":manifest.height,"anchor":hex::encode(manifest.anchor.0)})
    }
    emit(status(&import, "import_started"))?;
    let mut last = std::time::Instant::now();
    while import.progress().phase != Phase::Complete {
        // Yield to the signal driver before accepting the next bounded block
        // or verification page. A committed prefix remains resumable on exit.
        tokio::select! {
            biased;
            code = &mut shutdown => {
                emit(status(&import, "import_interrupted"))?;
                return Ok(ExitCode::from(code));
            }
            _ = tokio::task::yield_now() => (),
        }
        let now = u64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_millis(),
        )?;
        let prior = import.progress().phase;
        import.step(1, now)?;
        if import.progress().phase != Phase::Complete
            && (prior != import.progress().phase || last.elapsed() >= Duration::from_secs(1))
        {
            emit(status(&import, "import_progress"))?;
            last = std::time::Instant::now();
        }
    }
    let complete = status(&import, "import_complete");
    drop(import.finish()?);
    emit(complete)?;
    Ok(ExitCode::SUCCESS)
}
async fn run(arguments: application::command::Arguments) -> Result<(), Box<dyn std::error::Error>> {
    // Install handlers before opening storage or launching children.
    #[cfg(unix)]
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    #[cfg(unix)]
    let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
    let shutdown = async {
        #[cfg(unix)]
        tokio::select! { _ = terminate.recv() => (), _ = interrupt.recv() => () }
        #[cfg(not(unix))]
        let _ = tokio::signal::ctrl_c().await;
    };
    tokio::pin!(shutdown);
    let mut listener = arguments
        .admin_socket
        .as_deref()
        .map(ae_node::admin::Listener::bind)
        .transpose()?;
    let admin_path = listener
        .as_ref()
        .map(|l| l.path().to_string_lossy().into_owned());
    let prepared = arguments.prepare(
        &std::env::current_dir()?,
        &std::env::vars_os().collect(),
        &std::env::current_exe()?,
    )?;
    let identity = prepared.configured().chain().identity().clone();
    let mut running = prepared.launch()?;
    let mut handle = running.handle();
    let started = tokio::select! {
        biased;
        _ = &mut shutdown => None,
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
            let ready = emit(
                serde_json::json!({"event":"ready","network_id":String::from_utf8_lossy(&identity.network),"genesis":ae_codec::api::encode(ae_codec::api::ApiType::KeyBlockHash,identity.genesis.as_ref()),"family":format!("{:?}",handle.status().family),"active_consensus":handle.status().active_consensus.map(|algorithm|format!("{algorithm:?}")),"sync":sync,"stratum":handle.pow().and_then(|h|h.stratum()).map(|s|s.transport.address().to_string()),"http":listeners.iter().map(|h|h.status().address.to_string()).collect::<Vec<_>>(),"admin":admin_path}),
            );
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
                    if admin.as_ref().is_some_and(|a| a.is_finished()) {
                        failure = Some("admin service stopped unexpectedly".into());
                        break;
                    }
                    tokio::select! {
                        _ = &mut shutdown => break,
                        result = handle.changed() => { if result.is_err() { break; } },
                        _ = tokio::time::sleep(Duration::from_millis(20)) => (),
                    }
                }
            }
        }
    }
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
    Ok(())
}
