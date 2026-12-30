use super::{Error, Limits};
use num_bigint::BigUint;
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File,
    io::Read,
    path::{Component, Path, PathBuf},
    sync::Arc,
};

// Pins and dependency conflicts use numeric components. The worker and
// package status must still see the exact version of the chosen application.
#[derive(Clone, Debug, Eq)]
pub struct Version {
    components: Vec<BigUint>,
    spelling: String,
}
impl PartialEq for Version {
    fn eq(&self, other: &Self) -> bool {
        self.components == other.components
    }
}
impl Ord for Version {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.components.cmp(&other.components)
    }
}
impl PartialOrd for Version {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Version {
    pub fn parse(text: &str) -> Result<Self, Error> {
        if text.is_empty() || text.len() > 256 {
            return Err(Error::Manifest("numeric version"));
        }
        let parts = text
            .split('.')
            .map(|s| {
                if s.is_empty() || !s.bytes().all(|c| c.is_ascii_digit()) {
                    return Err(Error::Manifest("numeric version"));
                }
                BigUint::parse_bytes(s.as_bytes(), 10).ok_or(Error::Manifest("numeric version"))
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self {
            components: parts,
            spelling: text.to_owned(),
        })
    }
}
impl std::fmt::Display for Version {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.spelling)
    }
}

#[derive(Clone)]
struct Identity {
    path: PathBuf,
    digest: ae_types::Hash256,
    limit: usize,
}
#[derive(Clone)]
pub struct Package {
    pub name: String,
    pub version: Version,
    pub directory: PathBuf,
    pub executable: Option<PathBuf>,
    pub dependencies: Vec<(String, Option<Version>)>,
    // OTP optional_applications modifies startup of existing dependency edges.
    // It does not introduce extra applications to select.
    pub optional_applications: BTreeSet<String>,
    pub(crate) schema: Option<Value>,
    pub(crate) environment_prefix: String,
    pub(crate) suggestions: Vec<(Vec<String>, Value)>,
    identities: Vec<Identity>,
}
impl Identity {
    fn checked(&self, name: &str) -> Result<Vec<u8>, Error> {
        let bytes = read(&self.path, self.limit)?;
        if ae_crypto::blake2b_256(&bytes) != self.digest {
            return Err(Error::ChangedPackage(name.into()));
        }
        Ok(bytes)
    }
}
// aeu_plugins:select_dirs/2 leaves already loaded applications to the
// host. Only kernel and stdlib are unconditional in every OTP boot.
// A Rust version pin explicitly requests an installed package.
fn supplied_by_host(name: &str, version: Option<&Version>) -> bool {
    version.is_none() && matches!(name, "kernel" | "stdlib")
}

impl Package {
    pub(super) fn plugin_dependencies(&self) -> impl Iterator<Item = &(String, Option<Version>)> {
        self.dependencies
            .iter()
            .filter(|(name, version)| !supplied_by_host(name, version.as_ref()))
    }

    pub(crate) fn verify(&self) -> Result<(), Error> {
        for identity in &self.identities {
            identity.checked(&self.name)?;
        }
        Ok(())
    }
}

enum Candidate {
    Loaded(Arc<Package>),
    Indexed(Identity),
    Malformed(Error),
    Legacy,
}

pub struct Catalog {
    packages: BTreeMap<String, BTreeMap<Version, Candidate>>,
}
#[derive(Clone, Copy)]
enum Selection<'a> {
    All,
    Direct(&'a BTreeSet<&'a str>),
    Staged(&'a BTreeMap<&'a str, &'a Arc<Package>>),
}
impl Catalog {
    fn contains(&self, name: &str) -> bool {
        self.packages.contains_key(name)
    }
    pub fn discover(root: &Path, limits: &Limits) -> Result<Self, Error> {
        Self::scan(root, limits, true)
    }
    pub(super) fn configured(
        root: &Path,
        names: &[String],
        limits: &Limits,
    ) -> Result<Vec<Arc<Package>>, Error> {
        // setup:choose_bundles/1 and aeu_plugins:select_dirs/2 choose the
        // version and application before consulting its descriptor. Keep
        // identifiable broken bundles in the ranking so a damaged winning
        // version still fails startup instead of silently downgrading.
        Self::scan(root, limits, false)?.resolve_configured(names, limits)
    }
    fn scan(root: &Path, limits: &Limits, eager: bool) -> Result<Self, Error> {
        let mut packages: BTreeMap<String, BTreeMap<Version, Candidate>> = BTreeMap::new();
        let entries = match std::fs::read_dir(root) {
            Ok(entries) => entries,
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
                ) =>
            {
                return Ok(Self { packages });
            }
            Err(error) => return Err(error.into()),
        };
        let mut paths = Vec::new();
        for entry in entries {
            if paths.len() >= limits.catalog_entries {
                return Err(Error::Limit("catalog entries"));
            }
            paths.push(entry?.path());
        }
        paths.sort();
        let mut identities = BTreeSet::new();
        let mut legacy = Vec::new();
        for directory in paths {
            let manifest = directory.join("plugin.json");
            if !manifest.is_file() {
                let archive = directory.extension().is_some_and(|e| e == "ez");
                if archive || directory.join("ebin").is_dir() {
                    if eager {
                        return Err(Error::LegacyRuntimeUnsupported);
                    }
                    // Keep an unsupported bundle visible to selection without
                    // consulting its descriptor or opening an archive.
                    if let Some((name, version)) = legacy_bundle(&directory, archive) {
                        legacy.push((name, version, archive));
                    }
                }
                continue;
            }
            let bytes = read(&manifest, limits.manifest_bytes)?;
            let value =
                serde_json::from_slice::<Value>(&bytes).map_err(|_| Error::Manifest("JSON"));
            let header = value
                .as_ref()
                .map_err(Clone::clone)
                .and_then(manifest_header);
            let (name, version, descriptor) = match header {
                Ok((name, version)) => (name, version, value),
                Err(error) if !eager => {
                    let Some((name, version)) = damaged_bundle(&directory, value.as_ref().ok())
                    else {
                        return Err(error);
                    };
                    (name, version, Err(error))
                }
                Err(error) => return Err(error),
            };
            // Two manifests with the same identity have no unambiguous
            // bundle equivalent, even if a different spelling outranks both.
            if !identities.insert((name.clone(), version.spelling.clone())) {
                return Err(Error::Manifest("duplicate package version"));
            }
            let versions = packages.entry(name.clone()).or_default();
            if let Some((old, _)) = versions.get_key_value(&version) {
                if eager {
                    return Err(Error::Manifest("duplicate package version"));
                }
                // setup:choose_bundles/1 compares full bundle names after
                // numeric versions. With equal names, compare the original
                // version strings, independent of the Rust install paths.
                if old.spelling > version.spelling {
                    continue;
                }
                // BTreeMap::insert retains an equal key. Replace the key
                // as well so the loaded version matches its manifest.
                versions.remove(&version);
            }
            let package = match descriptor {
                Err(error) => Candidate::Malformed(error),
                Ok(value) => {
                    let manifest = identity(manifest, &bytes, limits.manifest_bytes);
                    if eager {
                        Candidate::Loaded(Self::load(&name, &version, manifest, value, limits)?)
                    } else {
                        Candidate::Indexed(manifest)
                    }
                }
            };
            versions.insert(version, package);
        }
        for (name, version, archive) in legacy {
            let versions = packages.entry(name).or_default();
            // setup:choose_bundles ranks unversioned directories as [0].
            // At a numeric tie an unpacked bundle wins over an archive,
            // then the full spelling breaks ties between directories.
            let unversioned = version.is_none();
            let version = match version {
                Some(version) => version,
                None => Version::parse("0")?,
            };
            if let Some((installed, _)) = versions.get_key_value(&version)
                && (archive || unversioned || installed.spelling > version.spelling)
            {
                continue;
            }
            versions.insert(version, Candidate::Legacy);
        }
        Ok(Self { packages })
    }
    fn load(
        name: &str,
        version: &Version,
        manifest: Identity,
        value: Value,
        limits: &Limits,
    ) -> Result<Arc<Package>, Error> {
        let directory = manifest
            .path
            .parent()
            .ok_or(Error::Manifest("package directory"))?
            .to_owned();
        let mut identities = vec![manifest];
        let executable = match value.get("runtime") {
            None | Some(Value::Null) => None,
            Some(runtime) => {
                if runtime.get("kind").and_then(Value::as_str) != Some("process-v1") {
                    return Err(Error::Manifest("runtime"));
                }
                let path = relative(
                    &directory,
                    runtime
                        .get("executable")
                        .and_then(Value::as_str)
                        .ok_or(Error::Manifest("executable"))?,
                )?;
                let bytes = read(&path, limits.executable_bytes)?;
                identities.push(identity(path.clone(), &bytes, limits.executable_bytes));
                Some(path)
            }
        };
        let mut dependencies = Vec::new();
        if let Some(entries) = value.get("dependencies") {
            for entry in entries.as_array().ok_or(Error::Manifest("dependencies"))? {
                if dependencies.len() >= limits.dependency_edges {
                    return Err(Error::Limit("dependency edges"));
                }
                if let Some(service) = entry.get("service") {
                    if !matches!(
                        service.as_str(),
                        Some("configuration" | "logging" | "node-status")
                    ) || entry.get("version").and_then(Value::as_u64) != Some(1)
                    {
                        return Err(Error::Unsupported("host service dependency"));
                    }
                    continue;
                }
                let dependency = self::name(
                    entry
                        .get("name")
                        .and_then(Value::as_str)
                        .ok_or(Error::Manifest("dependency name"))?,
                )?;
                let version = entry
                    .get("version")
                    .map(|v| {
                        Version::parse(v.as_str().ok_or(Error::Manifest("dependency version"))?)
                    })
                    .transpose()?;
                dependencies.push((dependency, version));
            }
        }
        let mut optional_applications = BTreeSet::new();
        if let Some(entries) = value.get("optional_applications") {
            let names = entries
                .as_array()
                .ok_or(Error::Manifest("optional applications"))?;
            if names.len() > limits.dependency_edges {
                return Err(Error::Limit("optional applications"));
            }
            for entry in names {
                let app = entry
                    .as_str()
                    .ok_or(Error::Manifest("optional application name"))?;
                optional_applications.insert(self::name(app)?);
            }
        }
        let schema = if let Some(path) = value.get("configuration").and_then(|c| c.get("schema")) {
            let path = relative(
                &directory,
                path.as_str().ok_or(Error::Manifest("schema path"))?,
            )?;
            let bytes = read(&path, limits.configuration_bytes)?;
            let schema =
                serde_json::from_slice(&bytes).map_err(|_| Error::Manifest("schema JSON"))?;
            identities.push(identity(path, &bytes, limits.configuration_bytes));
            Some(schema)
        } else {
            None
        };
        let environment_prefix = value
            .get("configuration")
            .and_then(|c| c.get("environment_prefix"))
            .map(|p| {
                p.as_str()
                    .map(str::to_owned)
                    .ok_or(Error::Manifest("environment prefix"))
            })
            .transpose()?
            .unwrap_or_else(|| name.to_uppercase());
        // Plugin names may contain hyphens. The environment lookup
        // normalizes them across the prefix and each schema key.
        if environment_prefix.is_empty()
            || environment_prefix.len() > 128
            || !environment_prefix
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
        {
            return Err(Error::Manifest("environment prefix"));
        }
        let mut suggestions = Vec::new();
        if let Some(entries) = value.get("suggestions") {
            for entry in entries.as_array().ok_or(Error::Manifest("suggestions"))? {
                let path = entry
                    .get("path")
                    .and_then(Value::as_array)
                    .ok_or(Error::Manifest("suggestion path"))?
                    .iter()
                    .map(|v| {
                        v.as_str()
                            .filter(|s| !s.is_empty())
                            .map(str::to_owned)
                            .ok_or(Error::Manifest("suggestion path"))
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                if path.is_empty()
                    || path.len() > 64
                    || path.first().is_some_and(|s| s == "system")
                        && path
                            .get(1)
                            .is_some_and(|s| s == "plugins" || s == "plugin_path")
                {
                    return Err(Error::Manifest("recursive plugin suggestion"));
                }
                suggestions.push((
                    path,
                    entry
                        .get("value")
                        .ok_or(Error::Manifest("suggestion value"))?
                        .clone(),
                ));
            }
        }
        Ok(Arc::new(Package {
            name: name.to_owned(),
            version: version.clone(),
            directory,
            executable,
            dependencies,
            optional_applications,
            schema,
            environment_prefix,
            suggestions,
            identities,
        }))
    }
    fn select(
        &self,
        name: &str,
        required: Option<&Version>,
        limits: &Limits,
    ) -> Result<Arc<Package>, Error> {
        let versions = self
            .packages
            .get(name)
            .ok_or_else(|| Error::Missing(name.into()))?;
        let (version, candidate) = match required {
            Some(v) => versions
                .get_key_value(v)
                .ok_or_else(|| Error::VersionConflict(name.into()))?,
            None => versions
                .last_key_value()
                .ok_or_else(|| Error::Missing(name.into()))?,
        };
        match candidate {
            Candidate::Legacy => Err(Error::LegacyRuntimeUnsupported),
            Candidate::Malformed(error) => Err(error.clone()),
            Candidate::Loaded(package) => Ok(Arc::clone(package)),
            Candidate::Indexed(manifest) => {
                // Keep only a bounded identity for unused versions. Recheck
                // the selected manifest before opening any package resources.
                let bytes = manifest.checked(name)?;
                let value = serde_json::from_slice(&bytes).map_err(|_| Error::Manifest("JSON"))?;
                Self::load(name, version, manifest.clone(), value, limits)
            }
        }
    }
    pub fn resolve(&self, names: &[String], limits: &Limits) -> Result<Vec<Arc<Package>>, Error> {
        self.resolve_roots(names, limits, Selection::All)
    }
    pub(super) fn resolve_configured(
        &self,
        names: &[String],
        limits: &Limits,
    ) -> Result<Vec<Arc<Package>>, Error> {
        let configured = names.iter().map(String::as_str).collect();
        // aeu_plugins:select_dirs/2 collects only the configured applications
        // and their direct dependencies. Startup can use any package in that
        // set, including dependencies of a root listed later in the config.
        let packages = self.resolve_roots(names, limits, Selection::Direct(&configured))?;
        // select_dirs/2 reports the complete sorted set of unlisted direct
        // dependencies, including optional applications, before activation.
        // Explicitly named and transitive omissions are handled at startup.
        let missing: BTreeSet<_> = packages
            .iter()
            .filter(|p| configured.contains(p.name.as_str()))
            .flat_map(|p| p.plugin_dependencies())
            .map(|(name, _)| name.as_str())
            .filter(|name| !configured.contains(name) && !self.contains(name))
            .collect();
        if missing.len() > 1 {
            return Err(Error::MissingDependencies(
                missing.into_iter().map(str::to_owned).collect(),
            ));
        }
        if let Some(name) = missing.into_iter().next() {
            return Err(Error::Missing(name.to_owned()));
        }
        let staged = packages.iter().map(|p| (p.name.as_str(), p)).collect();
        self.resolve_roots(names, limits, Selection::Staged(&staged))
    }
    fn resolve_roots(
        &self,
        names: &[String],
        limits: &Limits,
        selection: Selection<'_>,
    ) -> Result<Vec<Arc<Package>>, Error> {
        let mut selected = BTreeMap::new();
        let mut visiting = BTreeSet::new();
        let mut output = Vec::new();
        let mut edges = 0;
        for name in names {
            if !matches!(selection, Selection::All) && !self.contains(name) {
                continue;
            }
            self.visit(
                name,
                None,
                limits,
                &mut selected,
                &mut visiting,
                &mut output,
                &mut edges,
                selection,
            )?;
        }
        Ok(output)
    }
    #[allow(clippy::too_many_arguments)]
    fn visit(
        &self,
        name: &str,
        required: Option<&Version>,
        limits: &Limits,
        selected: &mut BTreeMap<String, Version>,
        visiting: &mut BTreeSet<String>,
        output: &mut Vec<Arc<Package>>,
        edges: &mut usize,
        selection: Selection<'_>,
    ) -> Result<(), Error> {
        if visiting.contains(name) {
            return Err(Error::DependencyCycle(name.into()));
        }
        if let Some(version) = selected.get(name) {
            return if required.is_none_or(|r| r == version) {
                Ok(())
            } else {
                Err(Error::VersionConflict(name.into()))
            };
        }
        if selected.len() >= limits.active_packages {
            return Err(Error::Limit("active packages"));
        }
        let package = match selection {
            Selection::Staged(staged) => {
                let package = staged[name];
                if required.is_some_and(|r| r != &package.version) {
                    return Err(Error::VersionConflict(name.into()));
                }
                Arc::clone(package)
            }
            _ => self.select(name, required, limits)?,
        };
        selected.insert(name.into(), package.version.clone());
        visiting.insert(name.into());
        for (name, version) in &package.dependencies {
            *edges = edges
                .checked_add(1)
                .filter(|n| *n <= limits.dependency_edges)
                .ok_or(Error::Limit("dependency edges"))?;
            // Count every declared edge, even if no package is needed.
            if supplied_by_host(name, version.as_ref()) {
                continue;
            }
            match selection {
                Selection::All
                    if !self.contains(name) && package.optional_applications.contains(name) =>
                {
                    continue;
                }
                Selection::Direct(roots) => {
                    // Defer missing-name checks until all configured roots
                    // and their available direct dependencies are known.
                    if !self.contains(name)
                        || (!roots.contains(name.as_str())
                            && !roots.contains(package.name.as_str()))
                    {
                        continue;
                    }
                }
                Selection::Staged(staged) if !staged.contains_key(name.as_str()) => continue,
                _ => {}
            }
            self.visit(
                name,
                version.as_ref(),
                limits,
                selected,
                visiting,
                output,
                edges,
                selection,
            )?;
        }
        visiting.remove(name);
        output.push(package);
        Ok(())
    }
}
fn manifest_header(value: &Value) -> Result<(String, Version), Error> {
    if value.get("format").and_then(Value::as_str) != Some("aeternity-rust-plugin-v1") {
        return Err(Error::Manifest("format"));
    }
    let name = name(
        value
            .get("name")
            .and_then(Value::as_str)
            .ok_or(Error::Manifest("name"))?,
    )?;
    let version = Version::parse(
        value
            .get("version")
            .and_then(Value::as_str)
            .ok_or(Error::Manifest("version"))?,
    )?;
    Ok((name, version))
}

// A fully readable Rust manifest can live in an arbitrary directory. For a
// broken one only a conventional name-version directory supplies a rank, and
// any usable part of the declared identity must agree with that directory.
fn damaged_bundle(path: &Path, value: Option<&Value>) -> Option<(String, Version)> {
    let (app, version) = legacy_bundle(path, false)?;
    let version = version?;
    if let Some(value) = value {
        if let Some(declared) = value
            .get("name")
            .and_then(Value::as_str)
            .and_then(|s| name(s).ok())
            && declared != app
        {
            return None;
        }
        if let Some(declared) = value
            .get("version")
            .and_then(Value::as_str)
            .and_then(|s| Version::parse(s).ok())
            && declared.spelling != version.spelling
        {
            return None;
        }
    }
    Some((app, version))
}

fn legacy_bundle(path: &Path, archive: bool) -> Option<(String, Option<Version>)> {
    let file = path.file_name()?.to_str()?;
    let stem = if archive {
        file.strip_suffix(".ez")?
    } else {
        file
    };
    if let Some((app, suffix)) = stem.rsplit_once('-')
        && let Ok(version) = Version::parse(suffix)
    {
        return Some((name(app).ok()?, Some(version)));
    }
    Some((name(stem).ok()?, None))
}

fn identity(path: PathBuf, bytes: &[u8], limit: usize) -> Identity {
    Identity {
        path,
        digest: ae_crypto::blake2b_256(bytes),
        limit,
    }
}
pub(crate) fn read(path: &Path, limit: usize) -> Result<Vec<u8>, Error> {
    let file = File::open(path)?;
    if !file.metadata()?.is_file() {
        return Err(Error::Manifest("regular package file"));
    }
    let mut bytes = Vec::new();
    file.take(limit.checked_add(1).ok_or(Error::Limit("file bound"))? as u64)
        .read_to_end(&mut bytes)?;
    if bytes.len() > limit {
        return Err(Error::Limit("package file bytes"));
    }
    Ok(bytes)
}
pub(crate) fn name(text: &str) -> Result<String, Error> {
    if text.is_empty()
        || text.len() > 128
        || !text
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
    {
        return Err(Error::Manifest("package name"));
    }
    Ok(text.into())
}
fn relative(root: &Path, text: &str) -> Result<PathBuf, Error> {
    let path = Path::new(text);
    if text.is_empty() || !path.components().all(|c| matches!(c, Component::Normal(_))) {
        return Err(Error::Manifest("relative package path"));
    }
    Ok(root.join(path))
}
