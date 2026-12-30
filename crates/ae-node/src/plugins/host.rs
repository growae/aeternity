use super::{Error, Package, Plan, configuration};
use crate::{
    configuration::updates,
    operational_log::{Handle as Log, Level, Sink},
    runtime,
};
use serde_json::{Value, json};
use std::sync::Arc;

impl From<updates::CacheError> for Error {
    fn from(error: updates::CacheError) -> Self {
        Self::Cache(error)
    }
}

pub(super) struct Host {
    pub package: Arc<Package>,
    pub plan: Plan,
    pub cache: updates::Client,
    pub parent: runtime::Handle,
    pub logging: Option<Log>,
    schema: Option<Value>,
}
impl Host {
    pub fn new(
        package: Arc<Package>,
        plan: Plan,
        cache: updates::Client,
        parent: runtime::Handle,
        logging: Option<Log>,
    ) -> Self {
        Self {
            package,
            plan,
            cache,
            parent,
            logging,
            schema: None,
        }
    }
    pub fn checked(&mut self) -> Result<configuration::Checked, Error> {
        let configuration = self.cache.snapshot().map_err(Error::Cache)?.configuration;
        let checked = configuration::check(
            &self.package,
            &configuration,
            &self.plan.context,
            &self.plan.environment,
            &self.plan.limits,
        )?;
        self.schema = Some(checked.schema.clone());
        Ok(checked)
    }
    pub fn start(&mut self) -> Result<super::protocol::HostFrame, Error> {
        let configuration = self.cache.snapshot().map_err(Error::Cache)?.configuration;
        let configuration = configuration::startup(
            &self.package,
            &configuration,
            &self.plan.context,
            &self.plan.environment,
            &self.plan.limits,
        )?
        .map(|checked| {
            self.schema = Some(checked.schema);
            checked.os_checked
        });
        let (data, log) =
            configuration::directories(&self.package.name, &self.plan.context, &self.plan.cwd)?;
        Ok(super::protocol::HostFrame::Start {
            name: self.package.name.clone(),
            version: self.package.version.to_string(),
            configuration,
            data_directory: data.to_str().ok_or(Error::Resolution)?.into(),
            log_directory: log.to_str().ok_or(Error::Resolution)?.into(),
        })
    }
    pub fn request(
        &mut self,
        operation: &str,
        args: &Value,
        accepting: impl FnOnce() -> bool,
    ) -> Result<Value, Error> {
        let value = self.request_inner(operation, args, accepting)?;
        configuration::bounded(&value, self.plan.limits.frame_bytes.saturating_sub(256))?;
        Ok(value)
    }
    fn request_inner(
        &mut self,
        operation: &str,
        args: &Value,
        accepting: impl FnOnce() -> bool,
    ) -> Result<Value, Error> {
        match operation {
            "check_config" => match (args.get("schema_filename"), args.get("environment_prefix")) {
                (None, None) => Ok(self.checked()?.os_checked),
                (Some(Value::String(filename)), Some(Value::String(prefix))) => {
                    let configuration = self.cache.snapshot().map_err(Error::Cache)?.configuration;
                    let checked = configuration::check_file(
                        &self.package,
                        &configuration,
                        &self.plan.context,
                        &self.plan.environment,
                        std::path::Path::new(filename),
                        prefix,
                        &self.plan.limits,
                    )?;
                    // Failed selection, file/schema or environment checks must
                    // leave the last successfully checked schema available.
                    self.schema = Some(checked.schema);
                    Ok(checked.os_checked)
                }
                _ => Err(Error::Protocol),
            },
            "validate_config" => {
                let candidate = args.get("candidate").ok_or(Error::Protocol)?;
                // Bound the borrowed request value before the owned API copy.
                configuration::bounded(candidate, self.plan.limits.configuration_bytes)?;
                match args.get("schema_filename") {
                    None => configuration::validate_declared(
                        &self.package,
                        candidate.clone(),
                        &self.plan.limits,
                    ),
                    Some(Value::String(filename)) => configuration::validate_file(
                        &self.package,
                        candidate.clone(),
                        std::path::Path::new(filename),
                        &self.plan.limits,
                    ),
                    Some(_) => Err(Error::Protocol),
                }
            }
            "find_config" => {
                let keys = path(args, true)?;
                let refs = keys.iter().map(String::as_str).collect::<Vec<_>>();
                for step in args
                    .get("steps")
                    .and_then(Value::as_array)
                    .ok_or(Error::Protocol)?
                {
                    let found = match step.as_str() {
                        // Match aeu_env's non-final plugins-list boundary,
                        // independently of check_config's selected raw map.
                        Some("user") => None,
                        Some("schema_default") => self
                            .schema
                            .as_ref()
                            .and_then(|s| configuration::schema_default(s, &refs))
                            .cloned(),
                        None if step.get("application").is_some() => {
                            // Native {env, App, EnvKey} is independent of the
                            // requested config key. Omission retains the
                            // existing host form derived from that key.
                            let application_keys = if step.get("path").is_some() {
                                path(step, true)?
                            } else {
                                keys.clone()
                            };
                            let application_refs = application_keys
                                .iter()
                                .map(String::as_str)
                                .collect::<Vec<_>>();
                            let app = step
                                .get("application")
                                .and_then(Value::as_str)
                                .ok_or(Error::Protocol)?;
                            let context = &self.plan.context;
                            // A worker can read its own release settings and
                            // ordinary node parameters. Keep other applications
                            // on the specific projections already published.
                            if app == self.package.name
                                || matches!(
                                    (app, application_refs.as_slice()),
                                    ("aecore", ["network_id" | "persist" | "block_gas_limit"])
                                )
                            {
                                context.plugin_application_path(app, &application_refs)
                            } else {
                                context.application_path(app, &application_refs)
                            }
                            .map_err(|_| Error::Resolution)?
                        }
                        None if step.get("value").is_some() => step.get("value").cloned(),
                        _ => return Err(Error::Protocol),
                    };
                    if let Some(value) = found {
                        return Ok(json!({"found":true,"value":value}));
                    }
                }
                Ok(json!({"found":false}))
            }
            "suggest_config" => {
                let path = path(args, false)?;
                let value = args.get("value").ok_or(Error::Protocol)?;
                let keys = path.iter().map(String::as_str).collect::<Vec<_>>();
                let applied = self.cache.suggest(
                    &keys,
                    || {
                        // aeu_env:suggest_config checks presence before validating
                        // the proposal. Restrict writes to live policy consumers.
                        if !matches!(
                            keys.as_slice(),
                            [
                                "logging" | "metrics" | "monitoring" | "mempool" | "sync",
                                ..
                            ] | ["http", "cache", ..]
                        ) {
                            return Err(Error::RestartRequired);
                        }
                        configuration::patch(&path, value.clone())
                    },
                    accepting,
                )?;
                Ok(json!({"applied":applied}))
            }
            "directories" => {
                let (data, log) = configuration::directories(
                    &self.package.name,
                    &self.plan.context,
                    &self.plan.cwd,
                )?;
                Ok(
                    json!({"data":data.to_str().ok_or(Error::Resolution)?,"log":log.to_str().ok_or(Error::Resolution)?}),
                )
            }
            "mode" | "is_dev_mode" => {
                let configuration = self.cache.snapshot().map_err(Error::Cache)?.configuration;
                let mode = configuration
                    .resolve(&self.plan.context)
                    .map_err(|_| Error::Resolution)?
                    .mode()
                    .map_err(|_| Error::Resolution)?;
                // aecore_env:is_dev_mode is independent of the effective
                // application mode, including offline and maintenance.
                if operation == "is_dev_mode" {
                    return Ok(json!(mode.development));
                }
                use crate::configuration::resolution::ApplicationMode;
                Ok(json!(match mode.application() {
                    ApplicationMode::Normal => "normal",
                    ApplicationMode::Offline => "offline",
                    ApplicationMode::Development => "development",
                    ApplicationMode::Maintenance => "maintenance",
                }))
            }
            "node_status" => {
                let status = self.parent.status();
                Ok(
                    json!({"ready":status.ready,"running":status.running,"joined":status.joined,"failed":status.failure.is_some()}),
                )
            }
            "log" => {
                let message = args
                    .get("message")
                    .and_then(Value::as_str)
                    .ok_or(Error::Protocol)?;
                let level = match args.get("level").and_then(Value::as_str) {
                    Some("debug") => Level::Debug,
                    Some("info") => Level::Info,
                    Some("warning") => Level::Warning,
                    Some("error") => Level::Error,
                    _ => return Err(Error::Protocol),
                };
                let accepted = self.logging.as_ref().is_some_and(|log| {
                    log.record(
                        Sink::General,
                        level,
                        &format!("plugin {}: {message}", self.package.name),
                    )
                    .is_ok()
                });
                Ok(json!({"accepted":accepted}))
            }
            _ => Err(Error::Unsupported("host operation")),
        }
    }
    pub fn report(logging: Option<&Log>, name: &str, result: Result<(), &Error>) {
        if let Some(log) = logging {
            let (level, message) = match result {
                Ok(()) => (Level::Info, format!("plugin {name} started")),
                Err(error) => (Level::Error, format!("plugin {name} failed: {error}")),
            };
            let _ = log.record(Sink::General, level, &message);
        }
    }
}
fn path(value: &Value, lookup: bool) -> Result<Vec<String>, Error> {
    let path = value
        .get("path")
        .and_then(Value::as_array)
        .ok_or(Error::Protocol)?;
    if (!lookup && path.is_empty()) || path.len() > 64 {
        return Err(Error::Protocol);
    }
    path.iter()
        .map(|v| {
            v.as_str()
                .filter(|s| lookup || !s.is_empty())
                .map(str::to_owned)
                .ok_or(Error::Protocol)
        })
        .collect()
}
