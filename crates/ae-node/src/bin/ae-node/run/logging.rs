use super::*;
use ae_node::operational_log::{
    Error, Handle, Level, Limits, Owner, RuntimeSource, Settings, Sink,
};

pub(super) fn start_admin(
    launch: &Launch,
    listener: ae_node::admin::Listener,
    running: &application::Running,
) -> ae_node::admin::Server {
    listener
        .with_mode_changes()
        .with_rollbacks()
        .with_migrations()
        .with_logging(launch.logging.get().cloned())
        .start_with_plugins(
            running.handle(),
            running.storage().configuration(),
            running.plugins(),
        )
}

pub(super) fn prepare(
    launch: &Launch,
    owner: &mut Option<Owner>,
    plan: &application::Plan,
) -> Result<()> {
    let settings = plan.logging()?;
    check(launch, &settings)?;
    if let Some(log) = launch.logging.get() {
        log.configure(settings)?;
    } else {
        let next = Owner::open(settings, Limits::default())?;
        launch
            .logging
            .set(next.handle())
            .map_err(|_| Error::Worker)?;
        *owner = Some(next);
    }
    if let Some(log) = launch.logging.get() {
        warn_immutable_beneficiaries(
            log,
            plan.auxiliary().network(),
            plan.configuration().resolved().user_map(),
        );
    }
    Ok(())
}

// aec_dev_reward:immutable_beneficiaries/1 checks presence, even for an
// empty list. Changing just the enable flag does not produce a warning.
pub(super) fn warn_immutable_beneficiaries(log: &Handle, network: &[u8], user: &serde_json::Value) {
    if user.pointer("/chain/protocol_beneficiaries").is_none() {
        return;
    }
    let message = match network {
        b"ae_mainnet" => r#"Protocol beneficiaries cannot be set for <<"ae_mainnet">>"#,
        b"ae_uat" => r#"Protocol beneficiaries cannot be set for <<"ae_uat">>"#,
        _ => return,
    };
    let _ = log.record(Sink::General, Level::Warning, message);
}

pub(super) fn check(launch: &Launch, settings: &Settings) -> std::result::Result<(), Error> {
    if launch
        .logging
        .get()
        .is_some_and(|log| log.settings().root != settings.root)
    {
        return Err(Error::RootChanged);
    }
    if launch
        .logging
        .get()
        .is_some_and(|log| log.settings().history_layout != settings.history_layout)
    {
        return Err(Error::HistoryLayoutChanged);
    }
    Ok(())
}
pub(super) fn database_access(launch: &Launch, plan: &application::Plan) {
    let Some(log) = launch.logging.get() else {
        return;
    };
    let access = plan.database_access();
    use ae_node::bootstrap::configured::RequestedAccess;
    let (level, path) = match access.requested_path() {
        RequestedAccess::Memory => (Level::Info, "memory"),
        RequestedAccess::Direct => (Level::Info, "direct RocksDB"),
        RequestedAccess::Mnesia => (Level::Warning, "Mnesia disk copies"),
        RequestedAccess::CommitBypass => (Level::Warning, "Mnesia with RocksDB commit bypass"),
        RequestedAccess::Transactional => (Level::Warning, "Mnesia transactions over RocksDB"),
    };
    let store = match access.backend {
        ae_node::bootstrap::configured::LogicalBackend::Memory => "in-memory RocksDB",
        _ => "the Rust RocksDB disk layout",
    };
    let message = format!(
        "Database configuration requests {path} (db_direct_access={}, db_commit_bypass={}, db_safe_access={}). This node uses {store} directly, commits each chain update in one synchronous batch and checks stored tree nodes on every lookup.",
        access.direct_access, access.commit_bypass, access.safe_access
    );
    let _ = log.record(Sink::General, level, &message);
}

pub(super) fn bind(launch: &Launch, prepared: &mut application::Prepared) -> Result<()> {
    if let Some(log) = launch.logging.get() {
        if let Some(warning) = prepared.take_candidate_warning() {
            let _ = log.record(Sink::General, Level::Warning, warning);
        }
        prepared.configure_development_logging(Some(log.clone()));
        prepared.configure_monitor_logging(Some(log.clone()));
        prepared.configure_channel_logging(Some(log.clone()));
        prepared.configure_gc_logging(Some(log.clone()));
        prepared.configure_sync_logging(Some(log.clone()));
        prepared.configure_peer_logging(Some(log.clone()));
        prepared.configure_plugin_logging(Some(log.clone()));
        prepared.configure_cpu_logging(Some(log.clone()));
        prepared.configure_metrics_output(Some(Box::new(log.metrics_output())))?;
    }
    Ok(())
}
#[track_caller]
pub(super) fn event(launch: &Launch, level: Level, message: &'static str) {
    if let Some(log) = launch.logging.get() {
        // Record admission never waits on file/console I/O. An output failure is
        // retained in logger status and returned by the final owned join.
        let _ = log.record_runtime(
            RuntimeSource::controller(&launch.environment),
            level,
            message,
        );
    }
}

// Only published generations emit these diagnostics. A staged replacement
// must not be reported as the active runtime before its policy commits.
#[track_caller]
pub(super) fn activated(
    launch: &Launch,
    runtime: &ae_node::runtime::Handle,
    message: &'static str,
) {
    event(launch, Level::Info, message);
    let Some(log) = launch.logging.get() else {
        return;
    };
    let controller = RuntimeSource::controller(&launch.environment);
    if log.runtime_debug_enabled(controller) {
        let status = runtime.status();
        let _ = log.record_runtime(
            controller,
            Level::Debug,
            &format!(
                "application running={} ready={}",
                status.running, status.ready
            ),
        );
    }
    let metrics = RuntimeSource::metrics(&launch.environment);
    if log.runtime_debug_enabled(metrics) {
        let message = match runtime.metrics() {
            Some(client) if client.info().ready => "metrics client ready=true",
            Some(_) => "metrics client ready=false",
            None => "metrics client unavailable",
        };
        let _ = log.record_runtime(metrics, Level::Debug, message);
    }
}
pub(super) fn drain(launch: &Launch, runtime: &ae_node::runtime::Handle) {
    while let Some(output) = runtime.try_output() {
        if let Some(log) = launch.logging.get() {
            output_summary(log, &output);
        }
        // Releasing the actual output also releases bounded production credit.
    }
}
fn output_summary(log: &Handle, output: &ae_node::runtime::Output) {
    use ae_node::{pow, runtime};
    let (sink, message) = match output {
        runtime::Output::Cuckoo(value) | runtime::Output::OnDemand(value) => match value {
            pow::Output::Stratum(_) => (Sink::Stratum, "Stratum output received"),
            pow::Output::StratumRetired(_) => (Sink::Stratum, "Stratum generation retired"),
            pow::Output::Production(_) => (Sink::Mining, "block production output received"),
            pow::Output::Retired(_) => (Sink::Mining, "block production generation retired"),
            pow::Output::Command { .. } => (Sink::Mining, "block production command completed"),
            pow::Output::CommandsRetired { .. } => {
                (Sink::Mining, "block production command generation retired")
            }
        },
        runtime::Output::Hyperchain(_) => (Sink::Mining, "Hyperchain conductor output received"),
        runtime::Output::HyperchainProduction(_) => {
            (Sink::Mining, "Hyperchain production notice received")
        }
    };
    // These bounded Rust summaries intentionally do not serialize arbitrary
    // runtime/configuration bodies or promise Lager's historical text format.
    let _ = log.record(sink, Level::Info, message);
}
