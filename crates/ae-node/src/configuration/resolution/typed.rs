// Typed operator values follow setup 2.1.1 before aeu_env's property lookup.
// This path does not reinterpret the existing JSON embedding API.
use super::*;
use crate::configuration::application_input::Term;
use num_traits::ToPrimitive;
use std::rc::Rc;

mod listener;
mod peer_pool;
pub(crate) use peer_pool::PeerPool;
mod registry;
mod startup_peers;
pub(super) use startup_peers::list as startup_peer_list;
#[cfg(test)]
mod tests;
mod value;
pub(super) use listener::{application_maximum as registry_maximum, maximum as listener_maximum};
pub(super) use registry::{key as registry_key, scalar as registry_scalar};

// The conductor reads autostart with application:get_env. Its timeout and
// the consensus beneficiary go through aeu_env, which runs setup expansion.
pub(super) fn production(context: &Context, key: &str) -> Result<Option<Value>, Error> {
    if key == "autostart" {
        let Some(flag) = context
            .operator_environment()
            .and_then(|env| env.get("aecore", key))
        else {
            return Ok(None);
        };
        return match flag.atom() {
            Some("true") => Ok(Some(Value::Bool(true))),
            Some("false") => Ok(Some(Value::Bool(false))),
            _ => Err(Error::Field("autostart")),
        };
    }
    let Some(term) = application_term(context, "aecore", &[key])? else {
        return Ok(None);
    };
    match key {
        "mining_attempt_timeout" if term.atom() == Some("infinity") => {
            Ok(Some(Value::from("infinity")))
        }
        "mining_attempt_timeout" => term
            .integer()
            .and_then(ToPrimitive::to_u64)
            .map(|n| Some(Value::from(n)))
            .ok_or(Error::Field("mining_attempt_timeout")),
        // A malformed address is present. Let the existing automatic and
        // manual consumers distinguish decode failure from no beneficiary.
        "beneficiary" => Ok(Some(
            term.binary()
                .and_then(|b| std::str::from_utf8(b).ok())
                .map_or(Value::Null, Value::from),
        )),
        _ => Err(Error::Lookup),
    }
}

// setup:get_env expands the entire application term. Preserve the original
// tuple and list distinction until aec_mining selects the fields it needs.
pub(super) fn mining_pair(context: &Context) -> Result<Option<[Term; 2]>, Error> {
    context.validate()?;
    let Some(raw) = context
        .operator_environment()
        .and_then(|env| env.get("aecore", "aec_mining"))
    else {
        return Ok(None);
    };
    let Term::Tuple(pair) = State::new(context)?.expand("aecore", raw, &[], 0)? else {
        return Err(Error::Field("aec_mining"));
    };
    pair.try_into()
        .map(Some)
        .map_err(|_| Error::Field("aec_mining"))
}

// aemon_config getters retain their native term domain. Adaptation belongs to
// the selected monitoring reader, not application input capture or expansion.
pub(super) fn monitoring_value(context: &Context, key: &str) -> Result<Term, Error> {
    context.validate()?;
    let raw = context
        .operator_environment()
        .and_then(|environment| environment.get("aemon", key))
        .ok_or(Error::Lookup)?;
    State::new(context)?.expand("aemon", raw, &[], 0)
}

// Select the native leaf before encoding. In particular a map, a tuple and
// a property list have distinct path traversal even when encoded as JSON.
pub(super) fn plugin_input_value(term: &Term) -> Result<Value, Error> {
    match term {
        Term::Atom(atom) => Ok(match atom.as_str() {
            "true" => Value::Bool(true),
            "false" => Value::Bool(false),
            "null" => Value::Null,
            _ => Value::String(atom.clone()),
        }),
        Term::List(items) | Term::Tuple(items) => items
            .iter()
            .map(plugin_input_value)
            .collect::<Result<Vec<_>, _>>()
            .map(Value::Array),
        Term::Map(rows) => {
            let mut values = serde_json::Map::new();
            for (key, item) in rows {
                let name = key
                    .atom()
                    .or_else(|| std::str::from_utf8(key.binary()?).ok())
                    .ok_or(Error::Encoding)?;
                if values
                    .insert(name.to_owned(), plugin_input_value(item)?)
                    .is_some()
                {
                    return Err(Error::Encoding);
                }
            }
            Ok(Value::Object(values))
        }
        Term::Integer(_) | Term::Float(_) | Term::Bits { .. } => value::getter(term),
        Term::Improper(..) | Term::ExternalFun { .. } => Err(Error::Encoding),
    }
}

pub(super) fn connection_input_value(term: &Term) -> Result<Value, Error> {
    value::getter(term)
}

pub(super) fn connection_key(app: &str, key: &str) -> bool {
    app == "aecore"
        && matches!(
            key,
            "sync_connect_timeout"
                | "sync_noise_hs_timeout"
                | "sync_first_ping_timeout"
                | "sync_close_timeout"
                | "gossiped_peers_count"
                | "sync_ping_connected_peer_percentage"
                | "log_peer_connection_count_interval"
        )
}
// The explicit eager Network projection remains eager. Live Plan uses the
// dedicated cached input path below and defers failures to individual readers.
pub(super) fn connection_application(context: &Context, key: &str) -> Result<Option<Value>, Error> {
    if context
        .operator_environment()
        .and_then(|env| env.get("aecore", key))
        .is_none()
    {
        return Ok(None);
    }
    value::getter(&connection_value(context, key)?).map(Some)
}

// Connection input is evaluated against an immutable snapshot, but its result
// belongs to the selected reader. Do not turn an unused failure into Plan error.
pub(super) fn connection_value(context: &Context, key: &str) -> Result<Term, Error> {
    context.validate()?;
    let raw = context
        .operator_environment()
        .and_then(|env| env.get("aecore", key))
        .ok_or(Error::Lookup)?;
    State::new(context)?.expand("aecore", raw, &[], 0)
}

pub(super) fn sync_listener_key(app: &str, key: &str) -> bool {
    app == "aecore"
        && matches!(
            key,
            "sync_port"
                | "ext_sync_port"
                | "sync_listen_address"
                | "sync_acceptors"
                | "sync_max_inbound_hard"
        )
}
pub(super) fn metrics_key(app: &str, key: &str) -> bool {
    app == "aecore"
        && matches!(
            key,
            "metrics_host" | "metrics_port" | "metrics_reconnect_interval"
        )
}
pub(super) fn pool_policy_key(app: &str, key: &str) -> bool {
    app == "aecore"
        && matches!(
            key,
            "mempool_tx_ttl"
                | "mempool_invalid_tx_ttl"
                | "mempool_future_nonce_tx_ttl"
                | "mempool_nonce_baseline"
                | "mempool_nonce_offset"
                | "mempool_allow_reentry"
                | "mining_min_miner_gas_price"
                | "mining_max_auth_fun_gas"
        )
}
pub(super) fn pool_policy(context: &Context, app: &str, key: &str) -> Result<Option<Value>, Error> {
    context.validate()?;
    let Some(raw) = context
        .operator_environment()
        .and_then(|env| env.get(app, key))
    else {
        return Ok(None);
    };
    // setup:get_env expands the complete top-level value before the pool
    // consumer selects its strict integer or true/false domain.
    let term = State::new(context)?.expand(app, raw, &[], 0)?;
    let value = if key == "mempool_allow_reentry" {
        match term.atom() {
            Some("true") => Value::Bool(true),
            Some("false") => Value::Bool(false),
            _ => return Err(Error::Setup("pool reentry getter requires true or false")),
        }
    } else {
        match &term {
            Term::Integer(_) => value::getter(&term)?,
            _ => return Err(Error::Setup("pool policy getter requires an integer")),
        }
    };
    Ok(Some(value))
}
pub(super) fn http_path(app: &str, path: &[&str]) -> bool {
    app == "aehttp"
        && matches!(
            path,
            [
                "external" | "internal" | "rosetta" | "rosetta_offline",
                "port" | "acceptors"
            ] | ["http", "websocket", "listen_address"]
                | [
                    "channel",
                    "websocket",
                    "port" | "handlers" | "listen_address"
                ]
                | ["protocol_options", "max_skip_body_length"]
        )
}
pub(super) fn http_scalar_path(app: &str, path: &[&str]) -> bool {
    app == "aehttp"
        && matches!(
            path,
            ["internal", "debug_endpoints"]
                | ["external", "gas_limit"]
                | [
                    "gas_price",
                    "min_relay_gas_price" | "reporting_utilization_override"
                ]
                | [
                    "dry_run",
                    "timeout_ms"
                        | "replay_timeout_ms"
                        | "max_heap_words"
                        | "store_read_gas_metering"
                ]
                | [
                    "cache",
                    "enabled" | "aged_blocks_time" | "aged_blocks_cache_time"
                ]
        )
}
// Same whole-top setup expansion and ordered lookup as the listener path,
// retaining the leaf's native type for ordinary HTTP consumers.
pub(super) fn application_term(
    context: &Context,
    app: &str,
    path: &[&str],
) -> Result<Option<Term>, Error> {
    context.validate()?;
    if path.len() > MAX_DEPTH {
        return Err(Error::Limit);
    }
    let (key, rest) = path.split_first().ok_or(Error::Lookup)?;
    let Some(raw) = context
        .operator_environment()
        .and_then(|env| env.get(app, key))
    else {
        return Ok(None);
    };
    let value = State::new(context)?.expand(app, raw, &[], 0)?;
    Ok(lookup(&value, rest)?.cloned())
}
// Reuse setup's typed directory lookup for variables in user configuration.
// The caller visits only referenced settings, so unused terms stay unexpanded.
pub(super) fn captured_directory(
    context: &Context,
    key: &str,
    fallback: &str,
) -> Result<String, Error> {
    if context
        .operator_environment()
        .and_then(|env| env.get("setup", key))
        .is_none()
    {
        return Ok(fallback.to_owned());
    }
    let mut state = State::new(context)?;
    let dir = state.directory(key, fallback, &[], 0)?;
    if !matches!(dir, Term::List(_)) {
        return Err(Error::Directory);
    }
    let raw = value::stringify(&dir, &mut state.work)?;
    String::from_utf8(raw).map_err(|_| Error::Encoding)
}

// aec_keys:check_env defaults to an empty binary. Keep the expanded
// operator value as iodata, including non-UTF-8 binaries and nested lists.
pub(super) fn peer_password(context: &Context) -> Result<Vec<u8>, Error> {
    let Some(term) = application_term(context, "aecore", &["peer_password"])? else {
        return Ok(Vec::new());
    };
    let mut bytes = Vec::new();
    if !value::iolist(&term, &mut bytes, &mut value::Work::default(), 0)? {
        return Err(Error::Encoding);
    }
    Ok(bytes)
}

pub(super) fn key_directory(context: &Context) -> Result<Option<PathBuf>, Error> {
    // OTP filename:join accepts a raw binary or a deep character list with
    // atoms. Character-list integers denote Unicode code points, not bytes.
    fn append(
        term: &Term,
        out: &mut Vec<u8>,
        work: &mut value::Work,
        depth: usize,
    ) -> Result<(), Error> {
        work.visit(depth)?;
        match term {
            Term::Atom(name) => work.append(out, name.as_bytes()),
            Term::List(items) => {
                for item in items {
                    append(item, out, work, depth + 1)?;
                }
                Ok(())
            }
            Term::Integer(code) if depth > 0 => {
                let ch = code
                    .to_u32()
                    .and_then(char::from_u32)
                    .ok_or(Error::Directory)?;
                work.append(out, ch.encode_utf8(&mut [0; 4]).as_bytes())
            }
            _ => Err(Error::Directory),
        }
    }
    let Some(term) = application_term(context, "aecore", &["keys_dir"])? else {
        return Ok(None);
    };
    let mut bytes = Vec::new();
    if let Term::Bits { bytes: raw, length } = term {
        if !length.is_multiple_of(8) {
            return Err(Error::Directory);
        }
        bytes = raw;
    } else {
        append(&term, &mut bytes, &mut value::Work::default(), 0)?;
    }
    path_bytes(bytes).map(Some)
}

pub(super) fn auction_timeout(context: &Context) -> Result<Option<Value>, Error> {
    let Some(value) = application_term(context, "aecore", &["name_claim_bid_timeout"])? else {
        return Ok(None);
    };
    // Governance selects the protocol table for undefined. Zero instead
    // bypasses auctions. The execution reader validates the numeric domain.
    if value.atom() == Some("undefined") {
        return Ok(None);
    }
    value::getter(&value).map(Some)
}
pub(super) fn application_path(
    context: &Context,
    app: &str,
    path: &[&str],
) -> Result<Option<Value>, Error> {
    context.validate()?;
    let (key, rest) = path.split_first().ok_or(Error::Lookup)?;
    let Some(raw) = context
        .operator_environment()
        .and_then(|env| env.get(app, key))
    else {
        return Ok(None);
    };
    let mut state = State::new(context)?;
    // Do not select a leaf before this step: setup expands every sibling.
    let value = state.expand(app, raw, &[], 0)?;
    lookup(&value, rest)?.map(value::getter).transpose()
}
fn lookup<'t>(value: &'t Term, path: &[&str]) -> Result<Option<&'t Term>, Error> {
    let mut current = value;
    for key in path {
        let (rows, improper) = match current {
            Term::List(rows) => (rows, false),
            Term::Improper(rows, _) => (rows, true),
            _ => return Ok(None),
        };
        let Some(row) = rows
            .iter()
            .filter_map(Term::tuple)
            .find(|row| row.first().and_then(Term::atom) == Some(*key))
        else {
            return if improper {
                Err(Error::Lookup)
            } else {
                Ok(None)
            };
        };
        if row.len() != 2 {
            return Err(Error::Lookup);
        }
        current = &row[1];
    }
    Ok(Some(current))
}

#[derive(Clone, PartialEq, Eq)]
enum Visit {
    Setting(String),
}
#[derive(Clone, Copy)]
enum Builtin {
    Home,
    Data,
    Log,
    App,
    Library,
    Private,
}
enum Entry<'a> {
    Builtin(&'static str, Builtin, &'a str),
    Json(&'a Definition, &'a str),
    Raw(&'a Term, &'a Term, &'a str),
}
struct Link<'a> {
    entry: Entry<'a>,
    next: Scope<'a>,
}
type Scope<'a> = Option<Rc<Link<'a>>>;
struct State<'a> {
    context: &'a Context,
    work: value::Work,
    atoms: BTreeSet<&'a str>,
}

// aeu_env reads user values under aeutils. The historical block file
// getter then expands its selected path under aecore. Each pass gets its
// own setup scope and shares a work budget across the JSON traversal.
pub(super) struct UserExpansion<'a> {
    app: &'a str,
    state: State<'a>,
    scope: Scope<'a>,
}
impl<'a> UserExpansion<'a> {
    pub(super) fn capture(context: &'a Context, app: &'a str) -> Result<Option<Self>, Error> {
        let Some(env) = context.operator_environment() else {
            return Ok(None);
        };
        let globals = !context.global_explicit && env.get("setup", "vars").is_some();
        // Names are VM-wide atoms even when the setting is only defined
        // for the other application. An unset but known $env(name) must
        // survive the first pass so that the getter can resolve it.
        let local = ["aeutils", "aecore"].into_iter().any(|owner| {
            env.applications().get(owner).is_some_and(|values| {
                values
                    .keys()
                    .any(|name| name != "$setup_vars" || !context.private.contains_key(owner))
            })
        });
        if !globals && !local {
            return Ok(None);
        }
        let mut state = State::new(context)?;
        let scope = state.scope(app)?;
        Ok(Some(Self { app, state, scope }))
    }
    pub(super) fn string(&mut self, text: &[u8], depth: usize) -> Result<Vec<u8>, Error> {
        self.state.string(self.app, text, &self.scope, &[], depth)
    }
}
impl<'a> State<'a> {
    fn new(context: &'a Context) -> Result<Self, Error> {
        let mut work = value::Work::default();
        let mut atoms = context
            .known_names
            .iter()
            .map(String::as_str)
            .collect::<BTreeSet<_>>();
        if let Some(env) = context.operator_environment() {
            for (app, values) in env.applications() {
                atoms.insert(app);
                for (key, term) in values {
                    atoms.insert(key);
                    value::atoms(term, &mut atoms, &mut work, 0)?;
                }
            }
        }
        // These atoms are already in the original setup/aehttp/aec_metrics/aec_tx_pool/aec_peers modules.
        atoms.extend([
            "aemon",
            "active",
            "publisher_pubkey",
            "publisher_privkey",
            "publisher_autostart",
            "publisher_spend_amount",
            "publisher_fee",
            "publisher_spend_ttl",
            "publisher_interval",
            "aehttp",
            "setup",
            "$value",
            "$string",
            "$binary",
            "value",
            "expand",
            "apply",
            "vars",
            "$setup_vars",
            "external",
            "internal",
            "rosetta",
            "rosetta_offline",
            "http",
            "websocket",
            "channel",
            "port",
            "acceptors",
            "handlers",
            "listen_address",
            "protocol_options",
            "max_skip_body_length",
            "metrics_host",
            "metrics_port",
            "metrics_reconnect_interval",
            "mempool_tx_ttl",
            "mempool_invalid_tx_ttl",
            "mempool_future_nonce_tx_ttl",
            "mempool_nonce_baseline",
            "mempool_nonce_offset",
            "mempool_allow_reentry",
            "mining_min_miner_gas_price",
            "mining_max_auth_fun_gas",
            "ping_interval",
            "sync_max_inbound",
            "sync_max_outbound",
            "sync_max_tcp_probes",
            "sync_single_outbound_per_group",
            "sync_resolver_max_retries",
            "sync_resolver_backoff_times",
            "peer_unblock_interval",
            "sync_connect_timeout",
            "sync_noise_hs_timeout",
            "sync_first_ping_timeout",
            "sync_close_timeout",
            "gossiped_peers_count",
            "sync_ping_connected_peer_percentage",
            "log_peer_connection_count_interval",
            "true",
            "false",
        ]);
        work.charge(atoms.len(), 0)?;
        Ok(Self {
            context,
            work,
            atoms,
        })
    }
    fn raw(&self, app: &str, key: &str) -> Option<&'a Term> {
        self.context.operator_environment()?.get(app, key)
    }
    fn json(&self, app: &str, key: &str) -> Option<&'a Value> {
        self.context.applications.get(app)?.get(key)
    }
    fn variables(
        &mut self,
        app: &'a str,
        key: &str,
        mut scope: Scope<'a>,
    ) -> Result<Scope<'a>, Error> {
        let Some(raw) = self.raw(app, key) else {
            return Ok(scope);
        };
        let Some(rows) = raw.list() else {
            return Err(Error::Setup("variable definitions are not a list"));
        };
        for row in rows {
            self.work.charge(1, 0)?;
            let Some([name, definition]) = row.tuple() else {
                continue;
            };
            // Native list comprehension skips non-list keys and malformed rows.
            if name.list().is_none() {
                continue;
            }
            self.work.charge(1, 0)?;
            scope = Some(Rc::new(Link {
                entry: Entry::Raw(name, definition, app),
                next: scope,
            }));
        }
        Ok(scope)
    }
    fn scope(&mut self, app: &'a str) -> Result<Scope<'a>, Error> {
        let mut scope = None;
        for (name, kind) in [
            ("HOME", Builtin::Home),
            ("LOG_DIR", Builtin::Log),
            ("DATA_DIR", Builtin::Data),
        ] {
            scope = Some(Rc::new(Link {
                entry: Entry::Builtin(name, kind, "setup"),
                next: scope,
            }));
        }
        if self.context.global_explicit {
            for definition in &self.context.global {
                scope = Some(Rc::new(Link {
                    entry: Entry::Json(definition, "setup"),
                    next: scope,
                }));
            }
        } else {
            scope = self.variables("setup", "vars", scope)?;
        }
        for (name, kind) in [
            ("LIB_DIR", Builtin::Library),
            ("PRIV_DIR", Builtin::Private),
            ("APP", Builtin::App),
        ] {
            scope = Some(Rc::new(Link {
                entry: Entry::Builtin(name, kind, app),
                next: scope,
            }));
        }
        if let Some(defs) = self.context.private.get(app) {
            for definition in defs {
                scope = Some(Rc::new(Link {
                    entry: Entry::Json(definition, app),
                    next: scope,
                }));
            }
        } else {
            scope = self.variables(app, "$setup_vars", scope)?;
        }
        self.work.charge(
            6 + self.context.global.len() + self.context.private.get(app).map_or(0, Vec::len),
            0,
        )?;
        Ok(scope)
    }
    fn expand(
        &mut self,
        app: &'a str,
        term: &Term,
        visited: &[Visit],
        depth: usize,
    ) -> Result<Term, Error> {
        let scope = self.scope(app)?;
        self.walk(app, term, &scope, visited, depth)
    }
    fn reference(
        &mut self,
        app: &'a str,
        key: &str,
        visited: &[Visit],
        depth: usize,
    ) -> Result<Option<Term>, Error> {
        let mark = Visit::Setting(key.into());
        if visited.contains(&mark) {
            return Err(Error::SetupCycle(key.into()));
        }
        let mut next = visited.to_vec();
        self.work.charge(next.len() + 1, key.len())?;
        next.push(mark);
        if let Some(json) = self.json(app, key) {
            let term = value::from_json(json, &mut self.work, depth)?;
            self.expand(app, &term, &next, depth + 1).map(Some)
        } else if let Some(raw) = self.raw(app, key) {
            self.expand(app, raw, &next, depth + 1).map(Some)
        } else {
            Ok(None)
        }
    }
    fn conversion(&mut self, kind: &str, value: Option<Term>) -> Result<Term, Error> {
        if kind == "$value" {
            return Ok(value.unwrap_or_else(|| Term::Atom("undefined".into())));
        }
        let bytes = match value {
            Some(value) => value::stringify(&value, &mut self.work)?,
            None => Vec::new(),
        };
        if kind == "$string" {
            self.work.charge(bytes.len(), bytes.len())?;
            Ok(value::charlist(&bytes))
        } else {
            Ok(value::binary(bytes))
        }
    }
    fn special(
        &mut self,
        app: &'a str,
        kind: &str,
        expression: &Term,
        scope: &Scope<'a>,
        visited: &[Visit],
        depth: usize,
    ) -> Result<Term, Error> {
        let (rows, tail) = match expression {
            Term::List(rows) => (rows.as_slice(), None),
            Term::Improper(rows, tail) => (rows.as_slice(), Some(tail.as_ref())),
            _ => return Err(Error::Setup("typed expression list")),
        };
        if env_prefix(expression) {
            let rest = &rows[5..];
            let Some(end) = rest
                .iter()
                .position(|v| v.integer().and_then(ToPrimitive::to_u8) == Some(b')'))
            else {
                if tail.is_some() {
                    return Err(Error::Setup("typed environment tail"));
                }
                return self.conversion(kind, None);
            };
            let key: Option<String> = rest[..end]
                .iter()
                .map(|v| {
                    v.integer()
                        .and_then(ToPrimitive::to_u32)
                        .and_then(char::from_u32)
                })
                .collect();
            let Some(key) = key.filter(|key| self.atoms.contains(key.as_str())) else {
                return self.conversion(kind, None);
            };
            if end + 1 != rest.len() || tail.is_some() {
                return Err(Error::Setup("typed environment suffix"));
            }
            let value = self.reference(app, &key, visited, depth + 1)?;
            return self.conversion(kind, value);
        }
        let rest = rows[1..]
            .iter()
            .map(|v| self.work.copy(v, depth + 1))
            .collect::<Result<Vec<_>, _>>()?;
        let key = match tail {
            None => Term::List(rest),
            Some(tail) => Term::Improper(rest, Box::new(self.work.copy(tail, depth + 1)?)),
        };
        let mut cursor = scope.clone();
        while let Some(link) = cursor {
            self.work.charge(1, 0)?;
            let matches = match &link.entry {
                Entry::Builtin(name, _, _) => {
                    self.work
                        .equal(&key, &value::charlist(name.as_bytes()), depth + 1)?
                }
                Entry::Json(definition, _) => self.work.equal(
                    &key,
                    &value::charlist(definition.name.as_bytes()),
                    depth + 1,
                )?,
                Entry::Raw(name, _, _) => self.work.equal(&key, name, depth + 1)?,
            };
            if matches {
                let value = self.entry(&link, visited, depth + 1)?;
                return self.conversion(kind, Some(value));
            }
            cursor = link.next.clone();
        }
        self.conversion(kind, None)
    }
    fn walk(
        &mut self,
        app: &'a str,
        term: &Term,
        scope: &Scope<'a>,
        visited: &[Visit],
        depth: usize,
    ) -> Result<Term, Error> {
        self.work.visit(depth)?;
        if let Term::Tuple(rows) = term
            && let [tag, text] = rows.as_slice()
            && let Some(kind @ ("$value" | "$string" | "$binary")) = tag.atom()
            && dollar_prefix(text)
        {
            let result = self.special(app, kind, text, scope, visited, depth + 1);
            return match result {
                // Only this original clause catches error exceptions. Resource
                // refusals, unsupported extensions, and thrown loops propagate.
                Err(Error::Setup(_) | Error::VariablePattern | Error::Directory)
                    if env_prefix(text) =>
                {
                    self.work.copy(term, depth)
                }
                result => result,
            };
        }
        match term {
            Term::Tuple(rows) => rows
                .iter()
                .map(|v| self.walk(app, v, scope, visited, depth + 1))
                .collect::<Result<_, _>>()
                .map(Term::Tuple),
            Term::List(rows) if value::byte_string(rows) => {
                let bytes = rows
                    .iter()
                    .map(|v| {
                        v.integer()
                            .and_then(ToPrimitive::to_u8)
                            .ok_or(Error::Setup("non-integer iolist byte"))
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                let bytes = self.string(app, &bytes, scope, visited, depth + 1)?;
                self.work.charge(bytes.len(), bytes.len())?;
                Ok(value::charlist(&bytes))
            }
            Term::List(rows) => rows
                .iter()
                .map(|v| self.walk(app, v, scope, visited, depth + 1))
                .collect::<Result<_, _>>()
                .map(Term::List),
            // Native is_list/1 excludes improper lists: expand_env's final
            // identity clause applies to the complete improper term.
            Term::Improper(_, _) => self.work.copy(term, depth),
            Term::Map(_) if value::inert(term) => self.work.copy(term, depth),
            Term::Map(rows) => {
                let order =
                    value::map_order(rows, ae_vm_fate::maps::Traversal::ToList, &mut self.work)?;
                let mut result: Vec<(Term, Term)> = Vec::with_capacity(rows.len());
                for index in order {
                    let (key, value) = &rows[index];
                    let key = self.walk(app, key, scope, visited, depth + 1)?;
                    let value = self.walk(app, value, scope, visited, depth + 1)?;
                    let mut replace = None;
                    for (index, (previous, _)) in result.iter().enumerate() {
                        if self.work.equal(previous, &key, depth + 1)? {
                            replace = Some(index);
                            break;
                        }
                    }
                    if let Some(index) = replace {
                        result[index] = (key, value)
                    } else {
                        result.push((key, value))
                    }
                }
                Ok(Term::Map(result))
            }
            Term::Bits { bytes, length } if length.is_multiple_of(8) => self
                .string(app, bytes, scope, visited, depth + 1)
                .map(value::binary),
            _ => self.work.copy(term, depth),
        }
    }
    fn entry(&mut self, link: &Link<'a>, visited: &[Visit], depth: usize) -> Result<Term, Error> {
        self.work.visit(depth)?;
        match &link.entry {
            Entry::Builtin(_, kind, owner) => self.builtin(*kind, owner, visited, depth + 1),
            Entry::Json(definition, owner) => {
                let (json, expand) = match &definition.value {
                    Variable::Literal(v) => (v, false),
                    Variable::Expand(v) => (v, true),
                };
                let term = value::from_json(json, &mut self.work, depth + 1)?;
                if !expand {
                    return Ok(term);
                }
                self.walk(owner, &term, &link.next, visited, depth + 1)
            }
            Entry::Raw(_, definition, owner) => {
                match definition.tuple() {
                    Some([tag, value]) if tag.atom() == Some("value") => {
                        self.work.copy(value, depth + 1)
                    }
                    Some([tag, value]) if tag.atom() == Some("expand") => {
                        // Native records the variable's list key in Vis. Only
                        // atom setting keys are checked for loops, so it cannot
                        // match any Setting marker in this typed representation.
                        self.walk(owner, value, &link.next, visited, depth + 1)
                    }
                    Some([tag, _, _, _]) if tag.atom() == Some("apply") => Err(
                        Error::UnsupportedExpansion("dynamic Erlang setup apply callback"),
                    ),
                    _ => Err(Error::Setup("custom variable definition")),
                }
            }
        }
    }
    fn string(
        &mut self,
        app: &'a str,
        text: &[u8],
        scope: &Scope<'a>,
        visited: &[Visit],
        depth: usize,
    ) -> Result<Vec<u8>, Error> {
        self.work.visit(depth)?;
        self.work.charge(0, text.len())?;
        let mut result = Vec::new();
        let mut rest = text;
        while let Some(pos) = rest.iter().position(|b| *b == b'$') {
            self.work.append(&mut result, &rest[..pos])?;
            rest = &rest[pos + 1..];
            if let Some(tail) = rest.strip_prefix(b"env(") {
                let parsed = tail.iter().position(|b| *b == b')').and_then(|end| {
                    let name: String = tail[..end].iter().copied().map(char::from).collect();
                    self.atoms
                        .contains(name.as_str())
                        .then_some((name, end + 1))
                });
                if let Some((name, consumed)) = parsed {
                    if let Some(value) = self.reference(app, &name, visited, depth + 1)? {
                        let value = self.walk(app, &value, scope, visited, depth + 1)?;
                        let bytes = value::stringify(&value, &mut self.work)?;
                        self.work.append(&mut result, &bytes)?;
                        rest = &tail[consumed..];
                        continue;
                    }
                    self.work.append(&mut result, b"$env(")?;
                }
                rest = tail;
                continue;
            }
            let mut cursor = scope.clone();
            let mut matched = false;
            while let Some(link) = cursor {
                self.work.charge(1, 0)?;
                let consumed = match &link.entry {
                    Entry::Builtin(name, _, _) => {
                        rest.starts_with(name.as_bytes()).then_some(name.len())
                    }
                    Entry::Json(definition, _) => self.regex(&definition.pattern, rest)?,
                    Entry::Raw(name, _, _) => {
                        // Like native re:split, compile only when this variable
                        // is actually considered by string expansion.
                        let rows = name.list().ok_or(Error::Setup("variable pattern list"))?;
                        if rows.len() > 1024 {
                            return Err(Error::Limit);
                        }
                        let bytes = rows
                            .iter()
                            .map(|v| {
                                v.integer()
                                    .and_then(ToPrimitive::to_u8)
                                    .ok_or(Error::Setup("variable pattern byte"))
                            })
                            .collect::<Result<Vec<_>, _>>()?;
                        if bytes.len() > 1024 {
                            return Err(Error::Limit);
                        }
                        self.work.charge(0, bytes.len())?;
                        let source = pattern::adapt_bytes(&bytes);
                        let pattern = fancy_regex::RegexBuilder::new(&format!("^{source}"))
                            .backtrack_limit(10_000)
                            .delegate_size_limit(1 << 16)
                            .delegate_dfa_size_limit(1 << 16)
                            .build()
                            .map_err(|_| Error::VariablePattern)?;
                        self.regex(&pattern, rest)?
                    }
                };
                if let Some(consumed) = consumed {
                    let value = self.entry(&link, visited, depth + 1)?;
                    let bytes = value::stringify(&value, &mut self.work)?;
                    self.work.append(&mut result, &bytes)?;
                    rest = &rest[consumed..];
                    matched = true;
                    break;
                }
                cursor = link.next.clone();
            }
            if !matched {
                self.work.append(&mut result, b"$")?
            }
        }
        self.work.append(&mut result, rest)?;
        Ok(result)
    }
    fn regex(&mut self, pattern: &Regex, bytes: &[u8]) -> Result<Option<usize>, Error> {
        let latin1: String = bytes.iter().copied().map(char::from).collect();
        self.work.charge(0, latin1.len())?;
        let mut matches = pattern.captures_iter(&latin1).filter(|c| {
            !c.as_ref()
                .is_ok_and(|c| c.get(0).is_some_and(|m| m.start() == 0 && m.end() == 0))
        });
        match matches
            .next()
            .transpose()
            .map_err(|_| Error::VariablePattern)?
        {
            None => Ok(None),
            Some(captures) => {
                let found = captures.get(0).ok_or(Error::VariablePattern)?;
                if found.start() != 0 || captures.len() != 1 || matches.next().is_some() {
                    return Err(Error::VariablePattern);
                }
                Ok(Some(latin1[..found.end()].chars().count()))
            }
        }
    }
    fn builtin(
        &mut self,
        kind: Builtin,
        app: &'a str,
        visited: &[Visit],
        depth: usize,
    ) -> Result<Term, Error> {
        let (key, fallback) = match kind {
            Builtin::Home => ("home", &self.context.directories.home),
            Builtin::Data => ("data_dir", &self.context.directories.data),
            Builtin::Log => ("log_dir", &self.context.directories.log),
            Builtin::App => return Ok(Term::Atom(app.into())),
            Builtin::Library | Builtin::Private => {
                let (library, private) = self.context.libraries.get(app).ok_or(Error::Directory)?;
                let bytes = if matches!(kind, Builtin::Library) {
                    library.as_bytes()
                } else {
                    private.as_bytes()
                };
                self.work.charge(bytes.len(), bytes.len())?;
                return Ok(value::charlist(bytes));
            }
        };
        self.directory(key, fallback, visited, depth)
    }
    fn directory(
        &mut self,
        key: &str,
        fallback: &str,
        visited: &[Visit],
        depth: usize,
    ) -> Result<Term, Error> {
        match self.reference("setup", key, visited, depth + 1) {
            Ok(Some(Term::Bits { bytes, length })) if length.is_multiple_of(8) => {
                self.work.charge(bytes.len(), bytes.len())?;
                Ok(value::charlist(&bytes))
            }
            Ok(Some(value @ Term::List(_))) => Ok(value),
            Ok(Some(value)) => Ok(Term::Tuple(vec![
                Term::Atom("error".into()),
                Term::Tuple(vec![Term::Atom("ok".into()), value]),
            ])),
            Ok(None) => {
                self.work.charge(fallback.len(), fallback.len())?;
                Ok(value::charlist(fallback.as_bytes()))
            }
            // setup's directory helpers use get_env_v, which converts this
            // throw to an error value. Ordinary references preserve the throw.
            Err(Error::SetupCycle(key)) => Ok(Term::Tuple(vec![
                Term::Atom("error".into()),
                Term::Tuple(vec![Term::Atom("loop_detected".into()), Term::Atom(key)]),
            ])),
            Err(error) => Err(error),
        }
    }
}

fn prefix(term: &Term, prefix: &[u8]) -> bool {
    let rows = match term {
        Term::List(rows) | Term::Improper(rows, _) => rows,
        _ => return false,
    };
    rows.len() >= prefix.len()
        && rows
            .iter()
            .zip(prefix)
            .all(|(v, byte)| v.integer().and_then(ToPrimitive::to_u8) == Some(*byte))
}
fn dollar_prefix(term: &Term) -> bool {
    prefix(term, b"$")
}
fn env_prefix(term: &Term) -> bool {
    prefix(term, b"$env(")
}
