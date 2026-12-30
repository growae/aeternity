//! Installed Rust extensions, owned by the full application assembly.
//! The versioned process protocol is an explicit replacement interface; it does
//! not execute BEAM packages or reproduce OTP hot-code upgrade semantics.
use std::{collections::BTreeMap, path::PathBuf, sync::Arc, time::Duration};

pub mod catalog;
pub mod configuration;
mod host;
mod owner;
pub mod protocol;
pub use catalog::{Catalog, Package, Version};
pub use owner::{Handle, Owner, PackageStatus, Phase, Reply, Status, Ticket};

#[derive(Clone, Debug)]
pub struct Limits {
    pub catalog_entries: usize,
    pub active_packages: usize,
    pub dependency_edges: usize,
    pub manifest_bytes: usize,
    pub configuration_bytes: usize,
    pub executable_bytes: usize,
    pub frame_bytes: usize,
    pub queued_calls: usize,
    pub total_frame_bytes: usize,
    pub startup: Duration,
    pub call: Duration,
    pub stop: Duration,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            catalog_entries: 256,
            active_packages: 16,
            dependency_edges: 128,
            manifest_bytes: 64 << 10,
            configuration_bytes: 1 << 20,
            executable_bytes: 64 << 20,
            frame_bytes: 1 << 20,
            queued_calls: 8,
            total_frame_bytes: 16 << 20,
            startup: Duration::from_secs(10),
            call: Duration::from_secs(10),
            stop: Duration::from_secs(5),
        }
    }
}
impl Limits {
    fn validate(&self) -> Result<(), Error> {
        if self.catalog_entries == 0
            || self.active_packages == 0
            || self.active_packages > self.catalog_entries
            || self.dependency_edges == 0
            || self.manifest_bytes == 0
            || self.configuration_bytes == 0
            || self.executable_bytes == 0
            || self.frame_bytes == 0
            || self.frame_bytes > (u32::MAX as usize / 2) - 4
            || self.queued_calls == 0
            || self
                .queued_calls
                .checked_add(1)
                .is_none_or(|n| n > tokio::sync::Semaphore::MAX_PERMITS)
            || self.total_frame_bytes > u32::MAX as usize
            || self.total_frame_bytes > tokio::sync::Semaphore::MAX_PERMITS
            || self.total_frame_bytes
                < self
                    .frame_bytes
                    .checked_add(4)
                    .and_then(|n| n.checked_mul(4))
                    .ok_or(Error::Limit("frame credits"))?
            || self.startup.is_zero()
            || self.call.is_zero()
            || self.stop.is_zero()
            || [self.startup, self.call, self.stop]
                .into_iter()
                .any(|d| std::time::Instant::now().checked_add(d).is_none())
        {
            return Err(Error::Limit("plugin limits"));
        }
        Ok(())
    }
}

// No configuration or reply payloads in diagnostics.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Error {
    Io(std::io::ErrorKind),
    Limit(&'static str),
    Manifest(&'static str),
    LegacyRuntimeUnsupported,
    Missing(String),
    MissingDependencies(Vec<String>),
    VersionConflict(String),
    DependencyCycle(String),
    ChangedPackage(String),
    NotConfigured,
    Configuration(crate::configuration::Error),
    Resolution,
    Cache(crate::configuration::updates::CacheError),
    RestartRequired,
    Unsupported(&'static str),
    Closed,
    Unavailable,
    Busy,
    NotStarted,
    UnknownOutcome,
    Protocol,
    Timeout,
    StartFailed,
    Rejected(String),
    DependencyFailed(String),
    Child(ae_sync::child_process::Error),
    Join,
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "plugin error: {self:?}")
    }
}
impl std::error::Error for Error {}
impl From<std::io::Error> for Error {
    fn from(value: std::io::Error) -> Self {
        Self::Io(value.kind())
    }
}
impl From<crate::configuration::Error> for Error {
    fn from(value: crate::configuration::Error) -> Self {
        Self::Configuration(value)
    }
}

#[derive(Clone)]
pub struct Plan {
    pub(crate) packages: Vec<Arc<Package>>,
    unavailable_dependencies: Arc<BTreeMap<String, String>>,
    pub(crate) context: Arc<crate::configuration::resolution::Context>,
    pub(crate) environment: Arc<BTreeMap<String, String>>,
    pub(crate) limits: Limits,
    pub(crate) cwd: PathBuf,
}
impl Plan {
    /// Reads package data only. No extension is started during planning.
    pub fn prepare(
        configuration: &crate::configuration::Configuration,
        context: Arc<crate::configuration::resolution::Context>,
        cwd: PathBuf,
        environment: BTreeMap<String, String>,
        limits: Limits,
    ) -> Result<(crate::configuration::Configuration, Self), Error> {
        limits.validate()?;
        let mut configuration = configuration.clone();
        let resolved = configuration
            .resolve(&context)
            .map_err(|_| Error::Resolution)?;
        let path = resolved
            .find(
                &["system", "plugin_path"],
                &[
                    crate::configuration::resolution::Strategy::User,
                    crate::configuration::resolution::Strategy::SchemaDefault,
                ],
            )
            .map_err(|_| Error::Resolution)?
            .ok_or(Error::Manifest("plugin path"))?;
        let path = path.as_str().ok_or(Error::Manifest("plugin path"))?;
        let names = if path.is_empty() {
            Vec::new()
        } else {
            configuration::selected(&configuration, &context, &limits)?
        };
        let packages = if path.is_empty() {
            Vec::new()
        } else {
            // aeu_plugins:maybe_expand_relpath/1 patches only relative roots.
            // Absolute expansions are used for discovery without freezing the
            // user's setup variables in the stored configuration.
            let root = if std::path::Path::new(path).is_absolute() {
                PathBuf::from(path)
            } else {
                // filename:absname drops redundant separators and interior
                // dots, keeping parent components and a final literal dot.
                let mut root: PathBuf = cwd.join(path).components().collect();
                if path.rsplit(std::path::is_separator).next() == Some(".") {
                    root.push(".");
                }
                let root_text = root
                    .to_str()
                    .ok_or(Error::Manifest("plugin path encoding"))?;
                let patch = crate::configuration::Configuration::from_value(
                    serde_json::json!({"system":{"plugin_path":root_text}}),
                )?;
                configuration = configuration.update(patch, false)?.into_configuration();
                root
            };
            if names.is_empty() {
                Vec::new()
            } else {
                Catalog::configured(&root, &names, &limits)?
            }
        };
        let environment = if packages.is_empty() {
            BTreeMap::new()
        } else {
            environment
        };
        let environment_bytes = environment.iter().try_fold(0usize, |n, (k, v)| {
            n.checked_add(k.len())
                .and_then(|n| n.checked_add(v.len()))
                .filter(|n| *n <= limits.configuration_bytes)
                .ok_or(Error::Limit("plugin environment"))
        })?;
        let _ = environment_bytes;
        // Dependencies precede their consumers. Preserve the first missing
        // application's name through data-only and executable packages.
        // A blocked plugin cannot contribute startup settings.
        let installed: std::collections::BTreeSet<_> =
            packages.iter().map(|p| p.name.as_str()).collect();
        let mut unavailable_dependencies = BTreeMap::<String, String>::new();
        for package in &packages {
            if let Some(missing) = package.plugin_dependencies().find_map(|(name, _)| {
                unavailable_dependencies.get(name).cloned().or_else(|| {
                    (!installed.contains(name.as_str())
                        && !package.optional_applications.contains(name))
                    .then(|| name.clone())
                })
            }) {
                unavailable_dependencies.insert(package.name.clone(), missing);
                continue;
            }
            for (path, value) in &package.suggestions {
                if configuration
                    .get(&path.iter().map(String::as_str).collect::<Vec<_>>())
                    .is_none()
                {
                    let patch = configuration::patch(path, value.clone())?;
                    configuration = configuration.update(patch, false)?.into_configuration();
                }
            }
            if names.contains(&package.name) {
                let _ = configuration::startup(
                    package,
                    &configuration,
                    &context,
                    &environment,
                    &limits,
                )?;
            }
        }
        Ok((
            configuration,
            Self {
                packages,
                unavailable_dependencies: Arc::new(unavailable_dependencies),
                context,
                environment: Arc::new(environment),
                limits,
                cwd,
            },
        ))
    }
    pub fn packages(&self) -> impl Iterator<Item = &Package> {
        self.packages.iter().map(Arc::as_ref)
    }
}

#[cfg(test)]
mod tests;
