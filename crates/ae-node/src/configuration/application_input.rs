//! Bounded static Erlang application input. Reading a term does not apply an
//! arbitrary application's settings; only the explicit projection below does.
use super::resolution::Context;
use num_traits::ToPrimitive;
use std::{
    collections::BTreeMap,
    ffi::OsString,
    fmt,
    path::{Path, PathBuf},
    sync::Arc,
};

mod cpu;
mod files;
mod parse;
mod term;
pub use term::Term;

pub(crate) const MAX_CONFIG_FILES: usize = files::MAX_FILES;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Error {
    Io(std::io::ErrorKind),
    Encoding,
    Syntax { offset: usize },
    Shape,
    DuplicateApplication,
    DuplicateParameter,
    Limit,
    Unsupported(&'static str),
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "operator application input: {self:?}")
    }
}
impl std::error::Error for Error {}
impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e.kind())
    }
}

/// An immutable typed store, including settings not consumed by this release.
/// Callers can inspect retained values without atom/binary or integer coercion.
#[derive(Clone, Default)]
pub struct Environment {
    applications: BTreeMap<String, BTreeMap<String, Term>>,
    ordered: BTreeMap<String, Vec<(String, Term)>>,
    source_bytes: usize,
    budget: parse::Budget,
}
impl fmt::Debug for Environment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ApplicationEnvironment { .. }")
    }
}
impl Environment {
    pub fn applications(&self) -> &BTreeMap<String, BTreeMap<String, Term>> {
        &self.applications
    }
    pub fn get(&self, app: &str, key: &str) -> Option<&Term> {
        self.applications.get(app)?.get(key)
    }
    /// Apply all argument groups together in their original command-line order.
    /// Repeated keys depend on both the group boundaries and the file order.
    pub fn with_arguments(&self, application: &str, groups: &[Vec<String>]) -> Result<Self, Error> {
        files::overlay(self, application, groups)
    }
}

/// Preserve the single-application API for callers that supply -aecore groups.
pub type AecoreArguments = ApplicationArguments;

/// Keep group order within each application. Bound copies across all flags before the parser
/// applies its shared file and argument budgets.
#[derive(Clone, Default)]
pub struct ApplicationArguments {
    groups: BTreeMap<&'static str, Vec<Vec<String>>>,
    words: usize,
    bytes: usize,
}
impl fmt::Debug for ApplicationArguments {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ApplicationArguments")
            .field("groups", &self.group_count())
            .field("words", &self.words)
            .finish()
    }
}
impl ApplicationArguments {
    pub fn push(&mut self, group: &[OsString]) -> Result<(), Error> {
        self.push_for("aecore", group)
    }

    fn group_count(&self) -> usize {
        self.groups.values().map(Vec::len).sum()
    }
    pub(crate) fn push_for(
        &mut self,
        application: &'static str,
        group: &[OsString],
    ) -> Result<(), Error> {
        if self.group_count() >= files::MAX_FILES {
            return Err(Error::Limit);
        }
        let words = self
            .words
            .checked_add(group.len())
            .filter(|n| *n <= super::MAX_NODES)
            .ok_or(Error::Limit)?;
        let bytes = group.iter().try_fold(self.bytes, |sum, word| {
            sum.checked_add(word.len())
                .and_then(|n| n.checked_add(1))
                .filter(|n| *n <= super::MAX_BYTES)
                .ok_or(Error::Limit)
        })?;
        // OTP application_controller:conv/1 only scans complete pairs.
        // An unmatched word must never consume the next flag or its key.
        let paired = &group[..group.len() - group.len() % 2];
        let values = paired
            .iter()
            .map(|word| word.to_str().map(str::to_owned).ok_or(Error::Encoding))
            .collect::<Result<Vec<_>, _>>()?;
        self.groups.entry(application).or_default().push(values);
        self.words = words;
        self.bytes = bytes;
        Ok(())
    }
}

#[derive(Clone, Default)]
pub struct Snapshot {
    environment: Option<Arc<Environment>>,
    projection: Projection,
}
#[derive(Clone, Default)]
struct Projection {
    timing: Vec<(&'static str, u64)>,
    sampling: Option<ae_sync::tx_pool_feedback::Sampling>,
    cpu_levels: Option<Vec<(ae_sync::jobs::sampler::cpu::Number, num_bigint::BigInt)>>,
    user_file: Option<PathBuf>,
}
impl fmt::Debug for Snapshot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("OperatorSnapshot { .. }")
    }
}
impl Snapshot {
    /// Capture once per root generation. Explicit ordered `-config` inputs
    /// take precedence over RELX_CONFIG_PATH and a supplied release sys.config.
    /// Release .src/.orig preprocessing is deliberately a separate interface.
    pub fn capture(
        explicit: &[PathBuf],
        cwd: &Path,
        release: &Path,
        env: &BTreeMap<OsString, OsString>,
    ) -> Result<Self, Error> {
        Self::capture_with_aecore(explicit, cwd, release, env, &AecoreArguments::default())
    }
    /// Fold after selecting and merging files, before projecting settings such
    /// as aecore.config. The resulting snapshot can be reused on JSON reload.
    pub fn capture_with_aecore(
        explicit: &[PathBuf],
        cwd: &Path,
        release: &Path,
        env: &BTreeMap<OsString, OsString>,
        arguments: &AecoreArguments,
    ) -> Result<Self, Error> {
        let release = cwd.join(release);
        let paths = files::select(explicit, cwd, &release, env)?;
        let has_pairs = arguments
            .groups
            .values()
            .flatten()
            .any(|group| !group.is_empty());
        if paths.is_empty() && !has_pairs {
            return Ok(Self::default());
        }
        // scripts/aeternity_bin changes directory before passing the selected
        // sys.config to the VM. Includes try siblings first, then that directory.
        // Explicit VM inputs bypass the launcher's release selection.
        let vm_cwd = if explicit.is_empty() {
            release.as_path()
        } else {
            cwd
        };
        let mut environment = files::load(&paths, vm_cwd)?;
        for (&app, groups) in &arguments.groups {
            if groups.iter().any(|group| !group.is_empty()) {
                environment = environment.with_arguments(app, groups)?;
            }
        }
        let mut projection = Projection::from_environment(&environment)?;
        // Missing jobs.samplers in a loaded operator file selects Disabled.
        // With arguments alone only an explicit jobs.samplers changes the selection.
        if paths.is_empty() && environment.get("jobs", "samplers").is_none() {
            projection.sampling = None;
        }
        Ok(Self {
            environment: Some(Arc::new(environment)),
            projection,
        })
    }
    pub fn environment(&self) -> Option<&Environment> {
        self.environment.as_deref()
    }
    /// Unexpanded text when the raw setting is a representable filename.
    /// A setup expression may provide a path even when this returns None.
    pub fn application_config(&self) -> Option<&Path> {
        self.projection.user_file.as_deref()
    }
    /// Apply the captured, bounded projection to an embedding context without
    /// rereading files, expanding values, or acquiring a CPU provider. The
    /// provider remains an explicit application::Options choice.
    pub fn apply(&self, context: &mut Context) -> Result<(), Error> {
        if let Some(environment) = &self.environment {
            context.set_operator_environment(environment.clone());
        }
        if let Some(sampling) = self.projection.sampling {
            context.set_jobs_sampler_selection(sampling);
        }
        if let Some(levels) = &self.projection.cpu_levels {
            context.set_jobs_cpu_levels(levels.clone());
        }
        for (key, value) in &self.projection.timing {
            context
                .set("jobs".into(), (*key).into(), (*value).into())
                .map_err(|_| Error::Limit)?;
        }
        Ok(())
    }
    /// Retained-only top-level keys exclude settings with a consumed projection.
    /// Listener property trees may also contain unconsumed sibling properties;
    /// the complete typed snapshot remains available for inspection.
    pub fn retained_only(&self) -> Vec<(&str, &str)> {
        self.environment()
            .into_iter()
            .flat_map(|e| e.applications.iter())
            .flat_map(|(app, values)| values.keys().map(move |key| (app.as_str(), key.as_str())))
            .filter(|(app, key)| {
                !matches!(
                    (*app, *key),
                    (
                        "aemon",
                        "active"
                            | "publisher_pubkey"
                            | "publisher_privkey"
                            | "publisher_autostart"
                            | "publisher_spend_amount"
                            | "publisher_fee"
                            | "publisher_spend_ttl"
                            | "publisher_interval"
                    ) | (
                        "jobs",
                        "samplers" | "sample_interval" | "sample_update_delay"
                    ) | (
                        "aecore",
                        "config"
                            | "$setup_vars"
                            | "network_id"
                            | "block_gas_limit"
                            | "keys_dir"
                            | "peer_password"
                            | "persist"
                            | "sync_port"
                            | "ext_sync_port"
                            | "sync_listen_address"
                            | "sync_acceptors"
                            | "sync_max_inbound_hard"
                            | "metrics_host"
                            | "metrics_port"
                            | "metrics_reconnect_interval"
                            | "metrics_probes"
                            | "rust_process_metrics"
                            | "mempool_tx_ttl"
                            | "mempool_invalid_tx_ttl"
                            | "mempool_future_nonce_tx_ttl"
                            | "mempool_nonce_baseline"
                            | "mempool_nonce_offset"
                            | "mempool_allow_reentry"
                            | "autostart"
                            | "beneficiary"
                            | "mining_attempt_timeout"
                            | "aec_mining"
                            | "mining_min_miner_gas_price"
                            | "mining_max_auth_fun_gas"
                            | "ping_interval"
                            | "sync_max_inbound"
                            | "sync_max_outbound"
                            | "sync_max_tcp_probes"
                            | "sync_single_outbound_per_group"
                            | "sync_resolver_max_retries"
                            | "sync_resolver_backoff_times"
                            | "peer_unblock_interval"
                            | "peer_pool"
                            | "cache_size"
                            | "sync_max_gossip"
                            | "gossip_allowed_height_from_top"
                            | "mempool_sync_interval"
                            | "micro_block_cycle"
                            | "micro_block_candidate_timeout"
                            | "strictly_follow_top"
                            | "beneficiary_reward_delay"
                            | "expected_mine_rate"
                            | "name_claim_bid_timeout"
                            | "blocked_peers"
                            | "mainnet_peers"
                            | "testnet_peers"
                            | "peers"
                            | "sync_connect_timeout"
                            | "sync_noise_hs_timeout"
                            | "sync_first_ping_timeout"
                            | "sync_close_timeout"
                            | "gossiped_peers_count"
                            | "sync_ping_connected_peer_percentage"
                            | "log_peer_connection_count_interval"
                    ) | (
                        "aehttp",
                        "external"
                            | "internal"
                            | "rosetta"
                            | "rosetta_offline"
                            | "http"
                            | "channel"
                            | "protocol_options"
                            | "gas_price"
                            | "dry_run"
                            | "cache"
                            | "$setup_vars"
                    ) | ("aeutils", "$setup_vars")
                        | ("setup", "vars" | "home" | "data_dir" | "log_dir")
                )
            })
            .collect()
    }
}
impl Projection {
    fn from_environment(env: &Environment) -> Result<Self, Error> {
        let (sampling, cpu_levels) = cpu::selection(env.get("jobs", "samplers"))?;
        let mut result = Self {
            sampling: Some(sampling),
            cpu_levels,
            ..Self::default()
        };
        for key in ["sample_interval", "sample_update_delay"] {
            if let Some(term) = env.get("jobs", key) {
                let value = term
                    .integer()
                    .and_then(ToPrimitive::to_u64)
                    .ok_or(Error::Unsupported("jobs timing value"))?;
                if key == "sample_interval" && value == 0 {
                    return Err(Error::Unsupported("zero sample interval"));
                }
                result.timing.push((key, value));
            }
        }
        // aeu_env:default_config_file/0 consults setup:get_env only if neither
        // --config nor AETERNITY_CONFIG selected the file. Keep the raw hint
        // for embedders. Context::operator_path validates the selected value
        // after typed setup expansion, including {'$value', "$env(file)"}.
        result.user_file = env.get("aecore", "config").and_then(|term| {
            term.text()
                .or_else(|| {
                    term.binary()
                        .and_then(|b| std::str::from_utf8(b).ok())
                        .map(str::to_owned)
                })
                .filter(|path| !path.contains('\0'))
                .map(PathBuf::from)
        });
        Ok(result)
    }
}

/// One dotted static term, with no expression evaluation and no trailing term.
pub fn parse_term(text: &str) -> Result<Term, Error> {
    if text.len() > super::MAX_BYTES {
        return Err(Error::Limit);
    }
    parse::parse(text, &mut parse::Budget::default())
}

#[cfg(test)]
mod tests;
