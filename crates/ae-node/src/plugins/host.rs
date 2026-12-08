use super::{Error, Package, Plan, configuration};
use crate::{
    configuration::updates,
    operational_log::{Handle as Log, Level, Sink},
    runtime,
};
use serde_json::{Value, json};
use std::sync::Arc;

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
        let configuration = match self.checked() {
            Ok(checked) => Some(checked.os_checked),
            Err(Error::NotConfigured) => None,
            Err(error) => return Err(error),
        };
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
            "check_config" => Ok(self.checked()?.os_checked),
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
                let path = path(args)?;
                let refs = path.iter().map(String::as_str).collect::<Vec<_>>();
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
                        None if step.get("application").is_some() => self
                            .plan
                            .context
                            .application_path(
                                step.get("application")
                                    .and_then(Value::as_str)
                                    .ok_or(Error::Protocol)?,
                                &refs,
                            )
                            .map_err(|_| Error::Resolution)?,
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
                let path = path(args)?;
                // Only settings with existing live optional-service consumers
                // may be suggested after activation. Startup descriptor/chain
                // changes are staged through a full application replacement.
                if !path.first().is_some_and(|p| {
                    matches!(
                        p.as_str(),
                        "logging" | "metrics" | "monitoring" | "mempool" | "sync"
                    )
                }) {
                    return Err(Error::RestartRequired);
                }
                let patch =
                    configuration::patch(&path, args.get("value").ok_or(Error::Protocol)?.clone())?;
                let path = path.iter().map(String::as_str).collect::<Vec<_>>();
                let applied = self
                    .cache
                    .suggest(&path, patch, accepting)
                    .map_err(Error::Cache)?;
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
            "mode" => {
                let configuration = self.cache.snapshot().map_err(Error::Cache)?.configuration;
                let mode = configuration
                    .resolve(&self.plan.context)
                    .map_err(|_| Error::Resolution)?
                    .mode()
                    .map_err(|_| Error::Resolution)?
                    .application();
                use crate::configuration::resolution::ApplicationMode;
                Ok(json!(match mode {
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
    pub fn failure(&self, error: &Error) {
        if let Some(log) = &self.logging {
            let _ = log.record(
                Sink::General,
                Level::Error,
                &format!("plugin {} failed: {error}", self.package.name),
            );
        }
    }
}
fn path(value: &Value) -> Result<Vec<String>, Error> {
    let path = value
        .get("path")
        .and_then(Value::as_array)
        .ok_or(Error::Protocol)?;
    if path.is_empty() || path.len() > 64 {
        return Err(Error::Protocol);
    }
    path.iter()
        .map(|v| {
            v.as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .ok_or(Error::Protocol)
        })
        .collect()
}
