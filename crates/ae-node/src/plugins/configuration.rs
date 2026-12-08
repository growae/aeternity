use super::{Error, Limits, Package};
use crate::configuration::{Configuration, resolution::Context};
use serde_json::{Map, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
};

/// Successful check results are distinct from the accepted raw user map.
#[derive(Clone)]
pub struct Checked {
    pub raw_user: Value,
    pub os_checked: Value,
    pub schema: Value,
}
pub enum Step<'a> {
    /// Native user_config lookup through the plugins list returns absence.
    /// Read raw_user directly for the map selected by check_config instead.
    User,
    SchemaDefault,
    Application {
        app: &'a str,
        path: &'a [&'a str],
    },
    Value(&'a Value),
}
impl Checked {
    pub fn find(
        &self,
        path: &[&str],
        steps: &[Step<'_>],
        context: &Context,
    ) -> Result<Option<Value>, Error> {
        for step in steps {
            let value = match step {
                // Original aeu_plugins uses [system, plugins, tuple | path].
                // aeu_env:nested_map_get does not descend from a map into
                // a non-final list, so ordinary JSON plugin config is absent
                // for this lookup step. check_config still returns that map.
                Step::User => None,
                Step::SchemaDefault => schema_default(&self.schema, path).cloned(),
                Step::Application { app, path } => context
                    .application_path(app, path)
                    .map_err(|_| Error::Resolution)?,
                Step::Value(value) => Some((*value).clone()),
            };
            if value.is_some() {
                return Ok(value);
            }
        }
        Ok(None)
    }
}
pub(crate) fn selected(
    configuration: &Configuration,
    context: &Context,
    limits: &Limits,
) -> Result<Vec<String>, Error> {
    let mut names = BTreeSet::new();
    let resolved = configuration
        .resolve(context)
        .map_err(|_| Error::Resolution)?;
    let value = resolved
        .find(
            &["system", "plugins"],
            &[
                crate::configuration::resolution::Strategy::User,
                crate::configuration::resolution::Strategy::SchemaDefault,
            ],
        )
        .map_err(|_| Error::Resolution)?
        .unwrap_or_else(|| Value::Array(Vec::new()));
    let entries = value
        .as_array()
        .ok_or(Error::Manifest("configured plugins"))?;
    if entries.len() > limits.active_packages {
        return Err(Error::Limit("selected packages"));
    }
    let mut ordered = Vec::new();
    for entry in entries {
        let name = super::catalog::name(
            entry
                .get("name")
                .and_then(Value::as_str)
                .ok_or(Error::Manifest("configured plugin name"))?,
        )?;
        if !names.insert(name.clone()) {
            return Err(Error::Manifest("duplicate configured plugin"));
        }
        ordered.push(name);
    }
    Ok(ordered)
}
pub(crate) fn user(
    name: &str,
    configuration: &Configuration,
    context: &Context,
) -> Result<Value, Error> {
    let mut found = None;
    let resolved = configuration
        .resolve(context)
        .map_err(|_| Error::Resolution)?;
    if let Some(entries) = resolved
        .get(&["system", "plugins"])
        .map_err(|_| Error::Resolution)?
        .and_then(Value::as_array)
    {
        for entry in entries {
            if entry.get("name").and_then(Value::as_str) == Some(name) {
                if found.is_some() {
                    return Err(Error::Manifest("duplicate configured plugin"));
                }
                found = Some(
                    entry
                        .get("config")
                        .cloned()
                        .unwrap_or_else(|| Value::Object(Map::new())),
                );
            }
        }
    }
    found.ok_or(Error::NotConfigured)
}
pub(crate) fn check(
    package: &Package,
    configuration: &Configuration,
    context: &Context,
    environment: &BTreeMap<String, String>,
    limits: &Limits,
) -> Result<Checked, Error> {
    let raw_user = user(&package.name, configuration, context)?;
    bounded(&raw_user, limits.configuration_bytes)?;
    let schema = package
        .schema
        .clone()
        .unwrap_or_else(|| serde_json::json!({"type":"object"}));
    let os_checked = crate::configuration::plugin_checked(
        &raw_user,
        &schema,
        &package.environment_prefix,
        environment,
    )?;
    bounded(&os_checked, limits.configuration_bytes)?;
    Ok(Checked {
        raw_user,
        os_checked,
        schema,
    })
}
/// Validate a supplied JSON object using the package's declared schema snapshot.
/// This does not consult configured values, environment overrides or checked
/// schema caches, and does not insert schema defaults into the returned value.
pub fn validate_declared(
    package: &Package,
    candidate: Value,
    limits: &Limits,
) -> Result<Value, Error> {
    bounded(&candidate, limits.configuration_bytes)?;
    let schema = package
        .schema
        .as_ref()
        .ok_or(Error::Unsupported("declared plugin schema"))?;
    crate::configuration::custom::validate(candidate.clone(), schema.clone())?;
    Ok(candidate)
}

/// Validate a supplied candidate against a freshly read JSON schema file.
/// Relative filenames are resolved in this package's `priv` directory;
/// absolute filenames are used unchanged. The declared schema snapshot and
/// checked configuration are not changed by this operation.
pub fn validate_file(
    package: &Package,
    candidate: Value,
    schema_filename: &Path,
    limits: &Limits,
) -> Result<Value, Error> {
    bounded(&candidate, limits.configuration_bytes)?;
    let path = if schema_filename.is_absolute() {
        schema_filename.to_path_buf()
    } else {
        package.directory.join("priv").join(schema_filename)
    };
    let bytes = super::catalog::read(&path, limits.configuration_bytes)?;
    let schema = serde_json::from_slice(&bytes).map_err(|_| Error::Manifest("schema JSON"))?;
    crate::configuration::custom::validate(candidate.clone(), schema)?;
    Ok(candidate)
}

pub(crate) fn schema_default<'a>(schema: &'a Value, path: &[&str]) -> Option<&'a Value> {
    path.iter()
        .try_fold(schema, |s, key| s.get("properties")?.get(*key))?
        .get("default")
}
pub(crate) fn bounded(value: &Value, limit: usize) -> Result<(), Error> {
    crate::configuration::plugin_budget(value)?;
    // A counting writer avoids a second serialized allocation.
    struct Count {
        n: usize,
        limit: usize,
    }
    impl std::io::Write for Count {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.n = self
                .n
                .checked_add(bytes.len())
                .filter(|n| *n <= self.limit)
                .ok_or_else(|| std::io::Error::other("plugin JSON limit"))?;
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    serde_json::to_writer(Count { n: 0, limit }, value)
        .map_err(|_| Error::Limit("plugin JSON bytes"))
}
pub(crate) fn patch(path: &[String], value: Value) -> Result<Configuration, Error> {
    if path.is_empty() || path.len() > 64 || path.iter().any(String::is_empty) {
        return Err(Error::Manifest("configuration path"));
    }
    let value = path.iter().rev().fold(value, |v, key| {
        Value::Object(Map::from_iter([(key.clone(), v)]))
    });
    Ok(Configuration::from_value(value)?)
}
pub fn directories(
    name: &str,
    context: &Context,
    cwd: &std::path::Path,
) -> Result<(PathBuf, PathBuf), Error> {
    super::catalog::name(name)?;
    let path = |variable: String| -> Result<PathBuf, Error> {
        let value = context
            .expand("setup", &Value::String(variable))
            .map_err(|_| Error::Resolution)?;
        let path = value.as_str().ok_or(Error::Resolution)?;
        Ok(cwd.join(path).join(name))
    };
    Ok((path("$DATA_DIR".into())?, path("$LOG_DIR".into())?))
}
