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
fn daemon_process(command: &Command) -> bool {
    #[cfg(unix)]
    if matches!(command, Command::SupervisorDaemon(..)) {
        return true;
    }
    matches!(command, Command::DaemonChild(_))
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
        Ok(Command::MessagesHash) => return ae_node::release::messages_hash::run(),
        Ok(Command::KeysGen(arguments)) => return ae_node::release::keys_gen::run(arguments),
        Ok(Command::CheckConfig(arguments)) => {
            return ae_node::configuration::checker::run(
                arguments,
                ae_node::configuration::checker::Interface::Release,
            );
        }
        Ok(Command::Repair(arguments)) => return repair::run(*arguments),
        Ok(Command::CreateWhitelist(Err(error))) => {
            let _ = writeln!(
                io::stdout().lock(),
                "{error}\nUsage: {}",
                ae_node::admin::whitelist::USAGE
            );
            return ExitCode::FAILURE;
        }
        Ok(Command::Help) => {
            println!(
                "{USAGE}\n\n{}\n\n{}\n\n{}\n\n{}",
                ae_node::admin::USAGE,
                ae_node::cli::session::USAGE,
                ae_node::release::control::USAGE,
                ae_node::release::daemon::USAGE
            );
            #[cfg(unix)]
            println!("\n{}", ae_node::release::supervision::USAGE);
            println!("\n{}", ae_node::admin::whitelist::USAGE);
            return ExitCode::SUCCESS;
        }
        Err(error) => {
            eprintln!(
                "{error}: {}\n{USAGE}\n\n{}\n\n{}\n\n{}\n\n{}",
                error.detail(),
                ae_node::admin::USAGE,
                ae_node::cli::session::USAGE,
                ae_node::release::control::USAGE,
                ae_node::release::daemon::USAGE
            );
            return ExitCode::from(2);
        }
        Ok(command) => command,
    };
    if daemon_process(&command)
        && let Err(error) = ae_node::release::daemon::detach()
    {
        eprintln!("Cannot detach daemon: {error}");
        return ExitCode::FAILURE;
    }
    if daemon_process(&command)
        && let Err(error) =
            emit(serde_json::json!({"event":"daemon_starting","pid":std::process::id()}))
    {
        eprintln!("Cannot write daemon log: {error}");
        return ExitCode::FAILURE;
    }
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
        Command::Run(args) => runtime
            .block_on(run::run(*args, None))
            .map(|()| ExitCode::SUCCESS),
        Command::Daemon(args) => runtime
            .block_on(ae_node::release::daemon::launch(*args))
            .map(|child| {
                drop(child); // The launcher exits; the OS adopts the detached node.
                ExitCode::SUCCESS
            })
            .map_err(Into::into),
        Command::DaemonChild(args) => runtime
            .block_on(async {
                let notification =
                    ae_node::release::daemon::Notification::connect(&args.notification).await?;
                run::run(*args.runtime, Some(notification)).await
            })
            .map(|()| ExitCode::SUCCESS),
        #[cfg(unix)]
        Command::Supervise(args) => runtime
            .block_on(ae_node::release::supervision::run(*args, None))
            .map(|()| ExitCode::SUCCESS)
            .map_err(Into::into),
        #[cfg(unix)]
        Command::SupervisorDaemon(args, path) => runtime
            .block_on(async {
                let notification = ae_node::release::daemon::Notification::connect(&path).await?;
                ae_node::release::supervision::run(*args, Some(notification)).await
            })
            .map(|()| ExitCode::SUCCESS)
            .map_err(Into::into),
        #[cfg(unix)]
        Command::SupervisedChild(args) => runtime
            .block_on(async {
                let monitor =
                    ae_node::release::supervision::Node::connect(&args.notification).await?;
                run::monitored(*args.runtime, monitor).await
            })
            .map(|()| ExitCode::SUCCESS),
        Command::Import(args) => runtime.block_on(import(*args)),
        Command::Control(args) => Ok(runtime.block_on(ae_node::release::control::execute(args))),
        Command::Admin(args) => runtime.block_on(admin(*args)),
        Command::CreateWhitelist(Ok(args)) => runtime.block_on(async {
            let path = args.write().await?;
            writeln!(io::stdout().lock(), "Writing to file: {}", path.display())?;
            Ok(ExitCode::SUCCESS)
        }),
        Command::Cli(args) => runtime
            .block_on(ae_node::cli::session::run(args))
            .map(ExitCode::from)
            .map_err(Into::into),
        Command::Help
        | Command::CreateWhitelist(Err(_))
        | Command::Version
        | Command::MessagesHash
        | Command::KeysGen(_)
        | Command::CheckConfig(_)
        | Command::Repair(_) => {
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
    #[cfg(unix)]
    let response = ae_node::admin::execute_with_progress(arguments, |text| {
        let mut out = io::stdout().lock();
        out.write_all(text.as_bytes())?;
        out.flush()
    })
    .await?;
    #[cfg(not(unix))]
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

#[path = "ae-node/run.rs"]
mod run;

#[path = "ae-node/repair.rs"]
mod repair;
