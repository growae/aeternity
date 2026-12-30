// Runtime lookup and expansion from aeu_env and setup 2.1.1. Resolution uses
// explicit caller-owned snapshots; no ambient environment or I/O is consulted.
use super::{Configuration, MAX_BYTES, MAX_DEPTH, MAX_NODES, budget, schema_default};
use fancy_regex::Regex;
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    path::PathBuf,
    sync::Arc,
};

mod expand;
mod pattern;
mod services;
mod text;
mod typed;
pub(crate) fn connection_input_value(
    term: &super::application_input::Term,
) -> Result<Value, Error> {
    typed::connection_input_value(term)
}
pub use services::{ApplicationMode, Mode};
pub(crate) use typed::PeerPool;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    Limit,
    Encoding,
    Cycle,
    VariablePattern,
    Directory,
    Lookup,
    Setup(&'static str),
    SetupCycle(String),
    UnsupportedExpansion(&'static str),
    Field(&'static str),
    Mining(ae_sync::chain::pow::configuration::Error),
    Hyperchain(ae_sync::chain::hyperchain::configuration::Error),
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "configuration resolution error: {self:?}")
    }
}
impl std::error::Error for Error {}

#[derive(Clone)]
pub enum Variable {
    Literal(Value),
    Expand(Value),
}
#[derive(Clone)]
pub struct Definition {
    name: String,
    pattern: Regex,
    value: Variable,
}
impl Definition {
    pub fn new(name: String, value: Variable) -> Result<Self, Error> {
        if name.len() > 1024 {
            return Err(Error::Limit);
        }
        let bytes_pattern = pattern::adapt(&name);
        let pattern = fancy_regex::RegexBuilder::new(&format!("^{bytes_pattern}"))
            .backtrack_limit(10_000)
            .delegate_size_limit(1 << 16)
            .delegate_dfa_size_limit(1 << 16)
            .build()
            .map_err(|_| Error::VariablePattern)?;
        let v = match &value {
            Variable::Literal(v) | Variable::Expand(v) => v,
        };
        budget(v).map_err(|_| Error::Limit)?;
        Ok(Self {
            name,
            pattern,
            value,
        })
    }
}
// Paths are resolved release resources, supplied by the enclosing node owner.
// They are distinct from the OS HOME used by file discovery.
#[derive(Clone)]
pub struct Directories {
    pub home: String,
    pub data: String,
    pub log: String,
}
#[derive(Clone)]
pub struct Context {
    pub(crate) database_open_files: Option<std::num::NonZeroU32>,
    operator_environment: Option<Arc<super::application_input::Environment>>,
    directories: Directories,
    applications: BTreeMap<String, BTreeMap<String, Value>>,
    jobs_sampler_selection: Option<ae_sync::tx_pool_feedback::Sampling>,
    jobs_cpu_levels: Option<Vec<(ae_sync::jobs::sampler::cpu::Number, num_bigint::BigInt)>>,
    known_names: BTreeSet<String>,
    global: Vec<Definition>,
    global_explicit: bool,
    private: BTreeMap<String, Vec<Definition>>,
    libraries: BTreeMap<String, (String, String)>,
}
impl fmt::Debug for Context {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ConfigurationContext { .. }")
    }
}
impl Context {
    pub(crate) fn set_operator_environment(
        &mut self,
        environment: Arc<super::application_input::Environment>,
    ) {
        self.operator_environment = Some(environment);
    }
    pub fn operator_environment(&self) -> Option<&super::application_input::Environment> {
        self.operator_environment.as_deref()
    }
    // Check both sources without triggering expansion or treating defaults as overrides.
    pub(super) fn has_explicit_setting(&self, app: &str, key: &str) -> bool {
        self.applications
            .get(app)
            .is_some_and(|values| values.contains_key(key))
            || self
                .operator_environment()
                .is_some_and(|env| env.get(app, key).is_some())
    }
    pub(crate) fn operator_path(&self, app: &str, key: &str) -> Result<Option<PathBuf>, Error> {
        let Some(term) = typed::application_term(self, app, &[key])? else {
            return Ok(None);
        };
        let path = term
            .text()
            .or_else(|| {
                term.binary()
                    .and_then(|b| std::str::from_utf8(b).ok())
                    .map(str::to_owned)
            })
            .ok_or(Error::Directory)?;
        if path.contains('\0') {
            return Err(Error::Directory);
        }
        Ok(Some(path.into()))
    }
    pub(crate) fn pool_interval_value(&self) -> Result<super::application_input::Term, Error> {
        typed::connection_value(self, "mempool_sync_interval")
    }
    pub(crate) fn gossip_height_value(&self) -> Result<super::application_input::Term, Error> {
        typed::connection_value(self, "gossip_allowed_height_from_top")
    }
    pub(crate) fn gossip_quota_value(&self) -> Result<super::application_input::Term, Error> {
        typed::connection_value(self, "sync_max_gossip")
    }
    pub(crate) fn gossip_capacity_value(&self) -> Result<super::application_input::Term, Error> {
        // This bounded pure interpreter is reused, not its cached connection input.
        typed::connection_value(self, "cache_size")
    }

    pub fn new(directories: Directories) -> Result<Self, Error> {
        let result = Self {
            database_open_files: None,
            operator_environment: None,
            directories,
            applications: BTreeMap::new(),
            jobs_sampler_selection: None,
            jobs_cpu_levels: None,
            known_names: [
                "home",
                "data_dir",
                "log_dir",
                "true",
                "false",
                "undefined",
                "null",
            ]
            .map(String::from)
            .into(),
            global: Vec::new(),
            global_explicit: false,
            private: BTreeMap::new(),
            libraries: BTreeMap::new(),
        };
        result.validate()?;
        Ok(result)
    }
    // Existing atom membership affects setup's malformed/missing $env syntax.
    // Interning is explicit and bounded; removing a setting retains its name.
    pub fn intern(&mut self, name: String) -> Result<(), Error> {
        if self.known_names.contains(&name) {
            return Ok(());
        }
        if name.len() > 1024 || self.known_names.len() >= MAX_NODES {
            return Err(Error::Limit);
        }
        self.known_names.insert(name.clone());
        if let Err(e) = self.validate() {
            self.known_names.remove(&name);
            return Err(e);
        }
        Ok(())
    }
    pub fn set(&mut self, app: String, key: String, value: Value) -> Result<(), Error> {
        if app.len() > 1024 || key.len() > 1024 {
            return Err(Error::Limit);
        }
        budget(&value).map_err(|_| Error::Limit)?;
        let existed = self.known_names.contains(&key);
        self.intern(key.clone())?;
        let old = self
            .applications
            .entry(app.clone())
            .or_default()
            .insert(key.clone(), value);
        if let Err(error) = self.validate() {
            let m = self.applications.get_mut(&app).expect("inserted");
            if let Some(old) = old {
                m.insert(key.clone(), old);
            } else {
                m.remove(&key);
            }
            if m.is_empty() {
                self.applications.remove(&app);
            }
            if !existed {
                self.known_names.remove(&key);
            }
            return Err(error);
        }
        Ok(())
    }
    // Set only after a typed operator sampler declaration has been checked.
    // None (no operator input) is distinct from an absent/empty native list.
    pub fn set_jobs_sampler_selection(&mut self, selection: ae_sync::tx_pool_feedback::Sampling) {
        self.jobs_sampler_selection = Some(selection);
    }
    pub(crate) fn set_jobs_cpu_levels(
        &mut self,
        levels: Vec<(ae_sync::jobs::sampler::cpu::Number, num_bigint::BigInt)>,
    ) {
        self.jobs_cpu_levels = Some(levels);
    }
    pub fn remove(&mut self, app: &str, key: &str) {
        if let Some(map) = self.applications.get_mut(app) {
            map.remove(key);
            if map.is_empty() {
                self.applications.remove(app);
            }
        }
    }
    pub fn set_global_variables(&mut self, definitions: Vec<Definition>) -> Result<(), Error> {
        let old = std::mem::replace(&mut self.global, definitions);
        let was_explicit = std::mem::replace(&mut self.global_explicit, true);
        if let Err(e) = self.validate() {
            self.global = old;
            self.global_explicit = was_explicit;
            return Err(e);
        }
        Ok(())
    }
    pub fn set_private_variables(
        &mut self,
        app: String,
        definitions: Vec<Definition>,
    ) -> Result<(), Error> {
        if app.len() > 1024 {
            return Err(Error::Limit);
        }
        let old = self.private.insert(app.clone(), definitions);
        if let Err(e) = self.validate() {
            if let Some(old) = old {
                self.private.insert(app, old);
            } else {
                self.private.remove(&app);
            }
            return Err(e);
        }
        Ok(())
    }
    pub fn set_library(
        &mut self,
        app: String,
        library: String,
        private: String,
    ) -> Result<(), Error> {
        if app.len() > 1024 || library.len() + private.len() > MAX_BYTES {
            return Err(Error::Limit);
        }
        let old = self.libraries.insert(app.clone(), (library, private));
        if let Err(e) = self.validate() {
            if let Some(old) = old {
                self.libraries.insert(app, old);
            } else {
                self.libraries.remove(&app);
            }
            return Err(e);
        }
        Ok(())
    }
    pub fn expand(&self, app: &str, value: &Value) -> Result<Value, Error> {
        self.validate()?;
        budget(value).map_err(|_| Error::Limit)?;
        expand::State::new(self).value(app, value, &[], 0)
    }
    pub(crate) fn monitoring_value(
        &self,
        key: &str,
    ) -> Result<super::application_input::Term, Error> {
        typed::monitoring_value(self, key)
    }
    pub(crate) fn http_application_value(
        &self,
        path: &[&str],
    ) -> Result<Option<super::application_input::Term>, Error> {
        typed::application_term(self, "aehttp", path)
    }
    pub(crate) fn mine_rate_value(&self) -> Result<Option<super::application_input::Term>, Error> {
        typed::application_term(self, "aecore", &["expected_mine_rate"])
    }
    // aeu_plugins delegates {env, App, Key} to setup through aeu_env.
    // Preserve an embedding's explicit top-level replacement, even when a
    // nested key is absent. Otherwise expand the captured OTP term first.
    pub(crate) fn plugin_application_path(
        &self,
        app: &str,
        path: &[&str],
    ) -> Result<Option<Value>, Error> {
        let key = *path.first().ok_or(Error::Lookup)?;
        if self
            .applications
            .get(app)
            .is_some_and(|values| values.contains_key(key))
            || self
                .operator_environment()
                .and_then(|env| env.get(app, key))
                .is_none()
        {
            return self.application_path(app, path);
        }
        let Some(term) = typed::application_term(self, app, path)? else {
            return Ok(None);
        };
        let value = typed::plugin_input_value(&term)?;
        budget(&value).map_err(|_| Error::Limit)?;
        Ok(Some(value))
    }
    pub fn application(&self, app: &str, key: &str) -> Result<Option<Value>, Error> {
        self.validate()?;
        let Some(value) = self.applications.get(app).and_then(|m| m.get(key)) else {
            return if typed::connection_key(app, key) {
                typed::connection_application(self, key)
            } else if typed::registry_key(app, key) {
                typed::registry_scalar(self, app, key)
            } else if app == "aecore"
                && matches!(key, "autostart" | "beneficiary" | "mining_attempt_timeout")
            {
                typed::production(self, key)
            } else if typed::pool_policy_key(app, key) {
                typed::pool_policy(self, app, key)
            } else if (app, key) == ("aecore", "name_claim_bid_timeout") {
                typed::auction_timeout(self)
            } else if (typed::sync_listener_key(app, key) && key != "sync_max_inbound_hard")
                || typed::metrics_key(app, key)
                || (app == "aecore"
                    && matches!(
                        key,
                        "micro_block_cycle" | "expected_mine_rate" | "beneficiary_reward_delay"
                    ))
            {
                typed::application_path(self, app, &[key])
            } else {
                Ok(None)
            };
        };
        // setup:get_env/2 starts with an empty visited set, unlike recursive
        // $env references. The interpreter adds names at that later boundary.
        expand::State::new(self).value(app, value, &[], 0).map(Some)
    }
    // aeu_env:get_env/2 with a key path traverses ordered Erlang property lists,
    // not maps. Represent each property tuple as a JSON array, preserving order
    // and duplicate keys; an object is deliberately not a property list.
    pub fn application_path(&self, app: &str, path: &[&str]) -> Result<Option<Value>, Error> {
        let (key, rest) = path.split_first().ok_or(Error::Lookup)?;
        if path.len() > MAX_DEPTH {
            return Err(Error::Limit);
        }
        // Explicit embedding settings preserve their existing JSON-domain
        // behavior and take precedence over the captured operator snapshot.
        if !self
            .applications
            .get(app)
            .is_some_and(|values| values.contains_key(*key))
            && (typed::http_path(app, path) || typed::http_scalar_path(app, path))
        {
            return if typed::http_scalar_path(app, path) {
                typed::application_term(self, app, path)?
                    .as_ref()
                    .map(super::http::input::native_json)
                    .transpose()
            } else {
                typed::application_path(self, app, path)
            };
        }
        let Some(mut value) = self.application(app, key)? else {
            return Ok(None);
        };
        for key in rest {
            let Some(list) = value.as_array() else {
                return Ok(None);
            };
            let pair = list
                .iter()
                .filter_map(Value::as_array)
                .find(|p| p.first().and_then(Value::as_str) == Some(*key));
            let Some(pair) = pair else { return Ok(None) };
            if pair.len() != 2 {
                return Err(Error::Lookup);
            }
            value = pair[1].clone();
        }
        Ok(Some(value))
    }
    fn validate(&self) -> Result<(), Error> {
        let mut bytes =
            self.directories.home.len() + self.directories.data.len() + self.directories.log.len();
        let mut nodes = self.known_names.len();
        for name in &self.known_names {
            bytes = bytes.checked_add(name.len()).ok_or(Error::Limit)?;
        }
        for (app, map) in &self.applications {
            nodes += 1 + map.len();
            bytes += app.len();
            for (key, value) in map {
                let (n, b, _) = budget(value).map_err(|_| Error::Limit)?;
                nodes += n;
                bytes += b + key.len();
            }
        }
        let mut definitions = 0usize;
        for (app, defs) in std::iter::once(("setup", &self.global))
            .chain(self.private.iter().map(|(a, d)| (a.as_str(), d)))
        {
            nodes += 1 + defs.len();
            bytes += app.len();
            definitions += defs.len();
            if definitions > 1024 {
                return Err(Error::Limit);
            }
            for d in defs {
                let v = match &d.value {
                    Variable::Literal(v) | Variable::Expand(v) => v,
                };
                let (n, b, _) = budget(v).map_err(|_| Error::Limit)?;
                nodes += n;
                bytes += b + d.name.len();
            }
        }
        for (a, (l, p)) in &self.libraries {
            nodes += 1;
            bytes += a.len() + l.len() + p.len();
        }
        if bytes > MAX_BYTES || nodes > MAX_NODES || self.known_names.len() > MAX_NODES {
            Err(Error::Limit)
        } else {
            Ok(())
        }
    }
}

pub enum Strategy<'a> {
    User,
    Application { app: &'a str, key: &'a str },
    ApplicationPath { app: &'a str, path: &'a [&'a str] },
    SchemaDefault,
    Value(&'a Value),
}
pub enum Step<'a> {
    Key(&'a str),
    Select {
        key: &'a str,
        value: &'a Value,
        then: &'a str,
    },
}
pub struct Resolved<'a> {
    user: Arc<Value>,
    context: &'a Context,
}
// A generation owns this immutable snapshot. Request callbacks share it and
// never consult a replacement context or repeat user-variable expansion.
#[derive(Clone)]
pub struct Snapshot {
    user: Arc<Value>,
    context: Arc<Context>,
}
impl Snapshot {
    pub(crate) fn context(&self) -> Arc<Context> {
        self.context.clone()
    }
    pub fn resolved(&self) -> Resolved<'_> {
        Resolved {
            user: self.user.clone(),
            context: &self.context,
        }
    }
}
impl fmt::Debug for Resolved<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ResolvedConfiguration { .. }")
    }
}
impl Configuration {
    pub fn resolve<'a>(&self, context: &'a Context) -> Result<Resolved<'a>, Error> {
        context.validate()?;
        let user = if expand::expandable(&self.value) {
            context.expand("aeutils", &self.value)?
        } else {
            self.value.clone()
        };
        Ok(Resolved {
            user: Arc::new(user),
            context,
        })
    }
    pub fn capture(&self, context: Arc<Context>) -> Result<Snapshot, Error> {
        let user = self.resolve(&context)?.user;
        Ok(Snapshot { user, context })
    }
}
impl Resolved<'_> {
    pub(crate) fn metric_probe_selection(
        &self,
    ) -> Result<Option<super::application_input::Term>, Error> {
        if self.raw_application("aecore", "metrics_probes").is_some() {
            return Err(Error::Setup(
                "metrics_probes requires typed application input",
            ));
        }
        typed::application_term(self.context, "aecore", &["metrics_probes"])
    }
    pub(crate) fn rust_process_metrics(
        &self,
    ) -> Result<Option<super::application_input::Term>, Error> {
        if self
            .raw_application("aecore", "rust_process_metrics")
            .is_some()
        {
            return Err(Error::Setup(
                "rust_process_metrics requires typed application input",
            ));
        }
        typed::application_term(self.context, "aecore", &["rust_process_metrics"])
    }
    pub fn operator_environment(&self) -> Option<&super::application_input::Environment> {
        self.context.operator_environment()
    }

    pub fn snapshot(&self) -> Snapshot {
        Snapshot {
            user: self.user.clone(),
            context: Arc::new(self.context.clone()),
        }
    }
    pub(crate) fn database_open_files(&self) -> Option<std::num::NonZeroU32> {
        self.context.database_open_files
    }
    pub(crate) fn jobs_sampler_selection(&self) -> Option<ae_sync::tx_pool_feedback::Sampling> {
        self.context.jobs_sampler_selection
    }
    pub(crate) fn jobs_cpu_levels(
        &self,
    ) -> Option<&[(ae_sync::jobs::sampler::cpu::Number, num_bigint::BigInt)]> {
        self.context.jobs_cpu_levels.as_deref()
    }
    pub(crate) fn captured_candidate_timeout(
        &self,
    ) -> Result<Option<super::application_input::Term>, Error> {
        typed::application_term(self.context, "aecore", &["micro_block_candidate_timeout"])
    }
    // application:get_env/2 does not apply setup's variable expansion.
    pub(crate) fn raw_application(&self, app: &str, key: &str) -> Option<&Value> {
        self.context
            .applications
            .get(app)
            .and_then(|values| values.get(key))
    }
    // This consumer keeps typed application values instead of coercing atoms,
    // lists or arbitrary-size numeric thresholds through JSON or usize.
    pub(crate) fn listener_maximum(&self) -> Result<ae_p2p::registry::limit::Limit, Error> {
        let from_json =
            |value: &Value| ae_sync::registry::limit::from_json(value).map_err(|_| Error::Limit);
        if let Some(value) = self.get(&["sync", "max_inbound_hard"])? {
            return from_json(value);
        }
        if self
            .raw_application("aecore", "sync_max_inbound_hard")
            .is_some()
        {
            return from_json(
                &self
                    .context
                    .application("aecore", "sync_max_inbound_hard")?
                    .ok_or(Error::Lookup)?,
            );
        }
        Ok(typed::listener_maximum(self.context)?.unwrap_or_else(|| 1000.into()))
    }
    pub(crate) fn captured_peer_pool(&self) -> Option<PeerPool<'_>> {
        if self.raw_application("aecore", "peer_pool").is_some() {
            return None;
        }
        typed::PeerPool::new(self.context)
    }
    pub(crate) fn captured_mine_rate_context(&self) -> Option<Arc<Context>> {
        self.context
            .operator_environment()?
            .get("aecore", "expected_mine_rate")?;
        Some(Arc::new(self.context.clone()))
    }
    pub(crate) fn captured_http_context(&self, key: &str) -> Option<Arc<Context>> {
        self.context.operator_environment()?.get("aehttp", key)?;
        Some(Arc::new(self.context.clone()))
    }
    pub(crate) fn captured_pool_interval_context(&self) -> Option<Arc<Context>> {
        self.context
            .operator_environment()?
            .get("aecore", "mempool_sync_interval")?;
        Some(Arc::new(self.context.clone()))
    }
    pub(crate) fn captured_gossip_height_context(&self) -> Option<Arc<Context>> {
        self.context
            .operator_environment()?
            .get("aecore", "gossip_allowed_height_from_top")?;
        Some(Arc::new(self.context.clone()))
    }
    pub(crate) fn captured_gossip_quota_context(&self) -> Option<Arc<Context>> {
        self.context
            .operator_environment()?
            .get("aecore", "sync_max_gossip")?;
        Some(Arc::new(self.context.clone()))
    }
    pub(crate) fn captured_gossip_context(&self) -> Option<Arc<Context>> {
        self.context
            .operator_environment()?
            .get("aecore", "cache_size")?;
        Some(Arc::new(self.context.clone()))
    }
    pub(crate) fn captured_monitoring(&self, key: &str) -> Option<Arc<Context>> {
        self.context.operator_environment()?.get("aemon", key)?;
        Some(Arc::new(self.context.clone()))
    }
    pub(crate) fn captured_connection(
        &self,
        key: &'static str,
    ) -> Option<(
        Arc<super::application_input::Environment>,
        Result<super::application_input::Term, Error>,
    )> {
        let environment = self.context.operator_environment.as_ref()?;
        environment.get("aecore", key)?;
        Some((
            environment.clone(),
            typed::connection_value(self.context, key),
        ))
    }
    pub(crate) fn captured_registry_maximum(
        &self,
        key: &str,
    ) -> Result<Option<ae_p2p::registry::limit::Limit>, Error> {
        typed::registry_maximum(self.context, key)
    }
    pub fn expand_value(&self, application: &str, value: &Value) -> Result<Value, Error> {
        self.context.expand(application, value)
    }
    pub fn data_directory(&self, application: &str) -> Result<PathBuf, Error> {
        if application.is_empty() || application.contains(['/', '\\', '\0']) {
            return Err(Error::Directory);
        }
        let root = self
            .context
            .expand("setup", &Value::String("$DATA_DIR".into()))?;
        Ok(path(&root)?.join(application))
    }
    pub fn user_map(&self) -> &Value {
        &self.user
    }
    pub fn get(&self, path: &[&str]) -> Result<Option<&Value>, Error> {
        self.select(&path.iter().map(|s| Step::Key(s)).collect::<Vec<_>>())
    }
    pub fn select(&self, path: &[Step<'_>]) -> Result<Option<&Value>, Error> {
        select(&self.user, path)
    }
    pub fn find(&self, path: &[&str], strategies: &[Strategy<'_>]) -> Result<Option<Value>, Error> {
        for s in strategies {
            let value = match s {
                Strategy::User => self.get(path)?.cloned(),
                Strategy::Application { app, key } => self.context.application(app, key)?,
                Strategy::ApplicationPath { app, path } => {
                    self.context.application_path(app, path)?
                }
                Strategy::SchemaDefault => schema_default(path).cloned(),
                Strategy::Value(v) => Some((*v).clone()),
            };
            if value.is_some() {
                return Ok(value);
            }
        }
        Ok(None)
    }
    pub fn user_or_application(
        &self,
        path: &[&str],
        app: &str,
        key: &str,
        fallback: &Value,
    ) -> Result<Value, Error> {
        self.find(
            path,
            &[
                Strategy::User,
                Strategy::Application { app, key },
                Strategy::Value(fallback),
            ],
        )?
        .ok_or(Error::Lookup)
    }
    pub fn config_value(
        &self,
        path: &[&str],
        app: &str,
        key: &str,
        fallback: &Value,
    ) -> Result<Value, Error> {
        self.find(
            path,
            &[
                Strategy::User,
                Strategy::Application { app, key },
                Strategy::SchemaDefault,
                Strategy::Value(fallback),
            ],
        )?
        .ok_or(Error::Lookup)
    }
}
fn select<'a>(value: &'a Value, path: &[Step<'_>]) -> Result<Option<&'a Value>, Error> {
    let Some((step, tail)) = path.split_first() else {
        return Ok(Some(value));
    };
    let next = match (value, step) {
        (Value::Object(m), Step::Key(k)) => m.get(*k),
        (Value::Array(a), _) => {
            let mut found = None;
            for row in a {
                let map = row.as_object().ok_or(Error::Lookup)?;
                match step {
                    Step::Key(k) => {
                        if let Some(v) = map.get(*k) {
                            found = Some(v);
                            break;
                        }
                    }
                    Step::Select { key, value, then } => {
                        if let Some(v) = map.get(*key) {
                            if v != *value {
                                return Err(Error::Lookup);
                            }
                            found = map.get(*then);
                            break;
                        }
                    }
                }
            }
            found
        }
        _ => return Ok(None),
    };
    match next {
        Some(v) if tail.is_empty() => Ok(Some(v)),
        Some(v) if v.is_object() => select(v, tail),
        _ => Ok(None),
    }
}
fn bytes(value: &Value) -> Result<Vec<u8>, Error> {
    text::iolist(value).ok_or(Error::Encoding)
}
fn path(value: &Value) -> Result<PathBuf, Error> {
    path_bytes(bytes(value)?)
}
fn path_bytes(bytes: Vec<u8>) -> Result<PathBuf, Error> {
    if bytes.is_empty() || bytes.contains(&0) {
        return Err(Error::Directory);
    }
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStringExt;
        Ok(std::ffi::OsString::from_vec(bytes).into())
    }
    #[cfg(not(unix))]
    {
        String::from_utf8(bytes)
            .map(PathBuf::from)
            .map_err(|_| Error::Encoding)
    }
}
