use super::*;
use configuration::{Discovery, resolution::Directories};
use std::{collections::BTreeMap, ffi::OsString, path::Path};

pub mod rollback;

pub const USAGE: &str = "Usage: ae-node --execution-profile PROFILE.json [--config FILE] [-config APPLICATION.config ...] [-aecore KEY VALUE ...] [-aeutils KEY VALUE ...] [-aehttp KEY VALUE ...] [-jobs KEY VALUE ...] [-setup KEY VALUE ...] [-aemon KEY VALUE ...] [--database DIR] [--resource-dir DIR] [--release-home DIR] [--network-id ID] [--dry-run-worker FILE] [--stratum-contract ADDRESS] [--admin-socket PATH] [--control-socket PATH]\n       ae-node import --archive DIR --execution-profile PROFILE.json [--config FILE] [-config APPLICATION.config ...] [-aecore KEY VALUE ...] [-aeutils KEY VALUE ...] [-aehttp KEY VALUE ...] [-jobs KEY VALUE ...] [-setup KEY VALUE ...] [-aemon KEY VALUE ...] [--database DIR] [--resource-dir DIR] [--release-home DIR] [--network-id ID]\n       ae-node repair-state --block-hash kh_HASH|mh_HASH --execution-profile PROFILE.json [--database DIR] [--config FILE] [-config APPLICATION.config ...] [-aecore KEY VALUE ...] [-aeutils KEY VALUE ...] [-aehttp KEY VALUE ...] [-jobs KEY VALUE ...] [-setup KEY VALUE ...] [-aemon KEY VALUE ...] [--resource-dir DIR] [--release-home DIR] [--network-id ID] [--parent-facts FILE]\n       ae-node foreground [-noinput] <runtime options above>\n       ae-node console -noinput <runtime options above>\n       ae-node check_config FILE.json|FILE.yaml [SCHEMA.json]\n       ae-node version\n       ae-node messages_hash [ignored arguments]\n       ae-node keys_gen PASSWORD\nRun the Rust node in the foreground, or replay a verified archive into a separate persistent database without starting network services. Repeating import resumes durable progress. SIGINT or SIGTERM requests joined shutdown or interrupts import between committed blocks.\nrepair-state requires an exclusively available persistent database after joined node shutdown. It executes the stored canonical non-genesis block, verifies all eight tree roots, and never starts services, retries a commit, or restarts the node. HC requires bounded local parent facts: JSON array [1,child_identity_hex,typed_block_hash,[chain,network_hex,start,epoch_length,finality,cache_size,retry_ms],entropy_rows,pin_rows]. Integers are canonical decimal strings; binary fields are hex. Entropy rows are [height,null|[hash,height,previous_hash_or_null,time]]; pin rows are [transaction_hash,null|[epoch,child_height,child_hash,parent_height]]. Missing rows are errors; null is an explicitly supplied negative lookup, not an unavailable source. Inputs are operator-supplied historical facts, not independently verified parent history. Failures identify preflight, uncertain commit, or post-commit verification; never automatically retry an uncertain outcome.\n--stratum-contract selects an already-deployed ABI-1 payout contract when Stratum is enabled; reward and confirmation delays remain 180 key blocks. Otherwise the network's default payout contract is used.\nForeground startup also accepts -network_id ID. Like OTP, only a single group with exactly one word overrides configuration. Each character must fit in a byte. Do not combine this flag with --network-id.\nEach -config accepts one or more Erlang application files. Groups can repeat. Files load in command-line order, up to 64 in total, with later settings overriding earlier ones. The -aecore, -aeutils, -aehttp, -jobs, -setup and -aemon options accept repeated groups of Erlang keys and values. Each application applies its groups after file merging. A dash-prefixed argument starts the next option. Empty groups and unmatched trailing words are ignored. --config remains JSON/YAML and takes precedence for explicit user values. Without -config, selection uses RELX_CONFIG_PATH, then release-home/sys.config, then release-home/releases/VERSION/sys.config when that directory is installed. VERSION is the output of ae-node version. Unix .src/.orig preprocessing uses the release root for ROOTDIR, aeternity for REL_NAME and RELEASE_NAME, and VERSION for RELEASE_VSN. It supports bounded substitutions, dotted defaults and output-directory/multinode names. As in the Unix launcher, a dot in a default can match another character in a later placeholder for the same variable on that line. Relative RELX_CONFIG_PATH and RELX_OUT_FILE_PATH are processed in the caller directory. The VM reads a relative result from release-home and looks for sys.config includes beside the selected file, then in release-home. Use absolute paths to share the same location across both steps. With --release-home and no -config, relative JSON/YAML names (including --config and AETERNITY_CONFIG) start in release-home. Direct -config invocations use the caller directory. The execution profile, resource arguments, --database and the default database path use the caller directory. Relative chain.db_path follows the same directory rule as --config. General awk templates are unsupported. Jobs sampler selection/timing, aecore.config and aehttp listener settings are applied from the typed startup snapshot. Listener settings preserve typed setup expansion and JSON/embedding precedence; dynamic Erlang setup callbacks and large non-binary map ordering require an explicit runtime extension. Other application settings remain available in the snapshot.\nThe execution profile and release resources are explicit inputs; mainnet compatibility validation remains incomplete.";

// Parsing is pure; --help and invalid arguments cannot open a database.
#[derive(Debug)]
pub enum Command {
    Help,
    Version,
    MessagesHash,
    KeysGen(crate::release::keys_gen::Arguments),
    CheckConfig(configuration::checker::Arguments),
    Control(crate::release::control::Arguments),
    Daemon(Box<crate::release::daemon::Arguments>),
    DaemonChild(crate::release::daemon::ChildArguments),
    #[cfg(unix)]
    Supervise(Box<crate::release::supervision::Arguments>),
    #[cfg(unix)]
    SupervisedChild(crate::release::daemon::ChildArguments),
    #[cfg(unix)]
    SupervisorDaemon(Box<crate::release::supervision::Arguments>, PathBuf),
    Cli(crate::cli::session::Arguments),
    Admin(Box<crate::admin::Arguments>),
    CreateWhitelist(std::io::Result<Box<crate::admin::whitelist::Export>>),
    Run(Box<Arguments>),
    Import(Box<ImportArguments>),
    Repair(Box<RepairArguments>),
}
#[derive(Debug, Clone)]
pub struct Arguments {
    pub profile: PathBuf,
    pub config: Option<PathBuf>,
    pub application_configs: Vec<PathBuf>,
    /// Application groups supplied at startup. The field retains its original public name.
    pub aecore_arguments: configuration::application_input::ApplicationArguments,
    pub database: Option<PathBuf>,
    pub resources: Option<PathBuf>,
    pub release_home: Option<PathBuf>,
    pub network: Option<Vec<u8>>,
    pub worker: Option<PathBuf>,
    pub stratum_contract: Option<ae_types::ContractPublicKey>,
    pub admin_socket: Option<PathBuf>,
    pub control_socket: Option<PathBuf>,
}
#[derive(Debug)]
pub struct ImportArguments {
    pub archive: PathBuf,
    pub arguments: Arguments,
}
#[derive(Debug)]
pub struct RepairArguments {
    pub target: super::repair::Target,
    pub parent_facts: Option<PathBuf>,
    pub arguments: Arguments,
}
struct Loaded {
    configuration: Configuration,
    context: Arc<Context>,
    specification: Specification,
    options: Options,
}
fn application_flag(key: &std::ffi::OsStr) -> Option<&'static str> {
    match key.to_str()? {
        "-aecore" => Some("aecore"),
        "-aeutils" => Some("aeutils"),
        "-aehttp" => Some("aehttp"),
        "-jobs" => Some("jobs"),
        "-setup" => Some("setup"),
        "-aemon" => Some("aemon"),
        _ => None,
    }
}

// Release wrappers must preserve the same boundaries as foreground parsing.
// OTP init:get_args/2 ends a group at the next dash-prefixed argument.
pub(crate) fn otp_group(key: &std::ffi::OsStr) -> bool {
    application_flag(key).is_some() || key == "-network_id" || key == "-config"
}
pub(crate) fn runtime_options(mut args: &[OsString]) -> impl Iterator<Item = &[OsString]> {
    std::iter::from_fn(move || {
        let key = args.first()?;
        let grouped = otp_group(key);
        let count = if grouped {
            1 + args[1..]
                .iter()
                .take_while(|word| !word.as_encoded_bytes().starts_with(b"-"))
                .count()
        } else {
            args.len().min(2)
        };
        let (group, rest) = args.split_at(count);
        args = rest;
        // OTP init:get_args/2 consumes a bare separator at the end of
        // a group. A fixed option can still take "--" as its own value.
        if grouped {
            while args.first().is_some_and(|word| word == "--") {
                args = &args[1..];
            }
        }
        Some(group)
    })
}
impl Command {
    pub fn parse(args: impl IntoIterator<Item = OsString>) -> Result<Self, Error> {
        let mut args = args.into_iter();
        let first = args.next();
        // Original messages_hash main(_) ignores every trailing argument.
        // Recognize it before runtime-option parsing or copying unused args.
        if first.as_deref() == Some(std::ffi::OsStr::new("messages_hash")) {
            return Ok(Self::MessagesHash);
        }
        if first.as_deref() == Some(std::ffi::OsStr::new("keys_gen")) {
            return Ok(Self::KeysGen(crate::release::keys_gen::Arguments::parse(
                args,
            )));
        }
        let mut args: Vec<_> = first.into_iter().chain(args).collect();
        if args.first().is_some_and(|s| s == "create_whitelist") {
            if args.len() == 2 && matches!(args[1].to_str(), Some("--help" | "-h")) {
                return Ok(Self::Help);
            }
            // This release command has its own usage and error exit status.
            return Ok(Self::CreateWhitelist(
                crate::admin::whitelist::Export::parse(args.into_iter().skip(1)).map(Box::new),
            ));
        }
        #[cfg(unix)]
        if args.first().is_some_and(|s| s == "supervise") {
            if args.len() == 2 && matches!(args[1].to_str(), Some("--help" | "-h")) {
                return Ok(Self::Help);
            }
            return crate::release::supervision::Arguments::parse(args.into_iter().skip(1))
                .map(|a| Self::Supervise(Box::new(a)))
                .map_err(|e| Error::at("supervision arguments", e));
        }
        #[cfg(unix)]
        if args.first().is_some_and(|s| s == "__supervised-child") {
            return crate::release::daemon::ChildArguments::parse(args.into_iter().skip(1))
                .map(Self::SupervisedChild)
                .map_err(|e| Error::at("supervised child arguments", e));
        }
        #[cfg(unix)]
        if args.first().is_some_and(|s| s == "__supervisor-daemon") {
            if args.get(1).is_none_or(|s| s != "--notify")
                || args.get(2).is_none_or(|s| s.is_empty())
            {
                return Err(Error::at(
                    "supervisor daemon arguments",
                    "missing notification",
                ));
            }
            let notification = PathBuf::from(&args[2]);
            return crate::release::supervision::Arguments::parse(args.into_iter().skip(3))
                .map(|a| Self::SupervisorDaemon(Box::new(a), notification))
                .map_err(|e| Error::at("supervisor daemon arguments", e));
        }
        if args.first().is_some_and(|s| s == "start" || s == "daemon") {
            if args.len() == 2 && matches!(args[1].to_str(), Some("-h" | "--help")) {
                return Ok(Self::Help);
            }
            return crate::release::daemon::Arguments::parse(args.into_iter().skip(1))
                .map(|a| Self::Daemon(Box::new(a)))
                .map_err(|e| Error::at("daemon arguments", e));
        }
        if args.first().is_some_and(|s| s == "__daemon-child") {
            return crate::release::daemon::ChildArguments::parse(args.into_iter().skip(1))
                .map(Self::DaemonChild)
                .map_err(|e| Error::at("daemon child arguments", e));
        }
        if args
            .first()
            .and_then(|s| s.to_str())
            .and_then(crate::release::control::Action::parse)
            .is_some()
        {
            if args.len() == 2 && matches!(args[1].to_str(), Some("--help" | "-h")) {
                return Ok(Self::Help);
            }
            return crate::release::control::Arguments::parse(args)
                .map(Self::Control)
                .map_err(|e| Error::at("release control arguments", e));
        }
        if args.first().is_some_and(|s| s == "check_config") {
            return Ok(Self::CheckConfig(configuration::checker::Arguments::parse(
                args.into_iter().skip(1),
            )));
        }
        if args.len() == 1 && matches!(args[0].to_str(), Some("version" | "--version" | "-V")) {
            return Ok(Self::Version);
        }
        if args.first().is_some_and(|s| s == "cli") {
            args.remove(0);
            if args.len() == 1 && matches!(args[0].to_str(), Some("--help" | "-h")) {
                return Ok(Self::Help);
            }
            return crate::cli::session::Arguments::parse(args)
                .map(Self::Cli)
                .map_err(|e| Error::at("cli arguments", e));
        }
        if let [help, topic] = args.as_slice()
            && help == "help"
            && let Some(topic) = topic.to_str()
            && (matches!(
                topic,
                "db_rollback"
                    | "db_migrate"
                    | "status"
                    | "offline"
                    | "maintenance"
                    | "console"
                    | "foreground"
                    | "start"
                    | "daemon"
                    | "supervise"
            ) || crate::release::control::Action::parse(topic).is_some())
        {
            return Ok(Self::Help);
        }
        if args.first().is_some_and(|s| {
            matches!(
                s.to_str(),
                Some(
                    "admin"
                        | "db_safe_access_scan"
                        | "db_migrate"
                        | "db_rollback"
                        | "status"
                        | "offline"
                        | "maintenance"
                )
            )
        }) {
            let command = args.remove(0);
            if args.len() == 1
                && (args[0] == "--help" || (args[0] == "-h" && command != "db_rollback"))
            {
                return Ok(Self::Help);
            }
            if command != "admin" && args.len() >= 2 {
                args.insert(2, command);
            }
            return crate::admin::Arguments::parse(args)
                .map(|a| Self::Admin(Box::new(a)))
                .map_err(|e| Error::at("admin arguments", e));
        }
        // Accept the original image's noninteractive console command.
        // An interactive Erlang shell is unavailable in the Rust executable.
        let no_input = args.get(1).is_some_and(|s| s == "-noinput");
        let foreground = match args.first().and_then(|s| s.to_str()) {
            Some("foreground") => true,
            Some("console")
                if args.len() == 2 && matches!(args[1].to_str(), Some("-h" | "--help")) =>
            {
                return Ok(Self::Help);
            }
            Some("console") => no_input,
            _ => false,
        };
        if foreground {
            args.drain(..if no_input { 2 } else { 1 });
        }
        let import = !foreground && args.first().is_some_and(|s| s == "import");
        let repair = !foreground && args.first().is_some_and(|s| s == "repair-state");
        if import || repair {
            args.remove(0);
        }
        if args.len() == 1 && matches!(args[0].to_str(), Some("--help" | "-h")) {
            return Ok(Self::Help);
        }
        let mut values = BTreeMap::new();
        let mut application_configs = Vec::new();
        let mut aecore_arguments =
            configuration::application_input::ApplicationArguments::default();
        let mut legacy_network = None;
        let mut repeated_network = false;
        for group in runtime_options(&args) {
            if !import && !repair && group[0] == "-network_id" {
                repeated_network |= legacy_network.replace(&group[1..]).is_some();
                continue;
            }
            if group[0] == "-config" {
                // OTP application_controller:check_conf/0 flattens all file
                // groups in argument order before merging their settings.
                let files = &group[1..];
                if files.is_empty() || files.iter().any(|file| file.is_empty()) {
                    return Err(Error::at("arguments", "missing option value"));
                }
                if application_configs.len().saturating_add(files.len())
                    > configuration::application_input::MAX_CONFIG_FILES
                {
                    return Err(Error::at(
                        "arguments",
                        "too many application configuration files",
                    ));
                }
                application_configs.extend(files.iter().map(PathBuf::from));
                continue;
            }
            if let Some(app) = application_flag(&group[0]) {
                aecore_arguments
                    .push_for(app, &group[1..])
                    .map_err(|e| Error::at("operator application input", e))?;
                continue;
            }
            let key = group[0]
                .to_str()
                .filter(|k| {
                    (import && *k == "--archive")
                        || (repair && matches!(*k, "--block-hash" | "--parent-facts"))
                        || (!repair && *k == "--dry-run-worker")
                        || (!import
                            && !repair
                            && matches!(
                                *k,
                                "--stratum-contract" | "--admin-socket" | "--control-socket"
                            ))
                        || matches!(
                            *k,
                            "--execution-profile"
                                | "--config"
                                | "--database"
                                | "--resource-dir"
                                | "--release-home"
                                | "--network-id"
                        )
                })
                .ok_or_else(|| Error::at("arguments", "unknown option"))?
                .to_owned();
            let value = group
                .get(1)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| Error::at("arguments", "missing option value"))?
                .clone();
            if values.insert(key, value).is_some() {
                return Err(Error::at("arguments", "duplicate option"));
            }
        }
        let profile = values
            .remove("--execution-profile")
            .ok_or_else(|| Error::at("arguments", "execution profile required"))?
            .into();
        let network = match (values.remove("--network-id"), legacy_network) {
            (Some(_), Some(_)) => return Err(Error::at("arguments", "mixed network selectors")),
            (Some(id), None) => Some(
                id.into_string()
                    .map_err(|_| Error::at("network id", "UTF-8 required"))?
                    .into_bytes(),
            ),
            // aec_governance:resolve_network_id/0 matches {ok, [[Id]]}.
            // list_to_binary/1 takes one byte per character, even on UTF-8 hosts.
            (None, Some([id])) if !repeated_network => Some(
                id.to_str()
                    .ok_or_else(|| Error::at("network id", "UTF-8 required"))?
                    .chars()
                    .map(|ch| {
                        u8::try_from(ch).map_err(|_| Error::at("network id", "non-byte character"))
                    })
                    .collect::<Result<Vec<_>, _>>()?,
            ),
            _ => None,
        };
        let arguments = Arguments {
            profile,
            application_configs,
            aecore_arguments,
            network,
            config: values.remove("--config").map(Into::into),
            database: values.remove("--database").map(Into::into),
            resources: values.remove("--resource-dir").map(Into::into),
            release_home: values.remove("--release-home").map(Into::into),
            worker: values.remove("--dry-run-worker").map(Into::into),
            admin_socket: values.remove("--admin-socket").map(Into::into),
            control_socket: values.remove("--control-socket").map(Into::into),
            stratum_contract: values
                .remove("--stratum-contract")
                .map(|v| -> Result<_, Error> {
                    let text = v
                        .into_string()
                        .map_err(|_| Error::at("Stratum contract", "UTF-8 required"))?;
                    let bytes =
                        ae_codec::api::decode_as(ae_codec::api::ApiType::ContractPubkey, &text)
                            .map_err(|e| Error::at("Stratum contract", e))?;
                    Ok(ae_types::ContractPublicKey(bytes.try_into().map_err(
                        |_| Error::at("Stratum contract", "invalid public key"),
                    )?))
                })
                .transpose()?,
        };
        if repair {
            let value = values
                .remove("--block-hash")
                .ok_or_else(|| Error::at("arguments", "repair block hash required"))?;
            let value = value
                .into_string()
                .map_err(|_| Error::at("arguments", "block hash UTF-8 required"))?;
            let target =
                super::repair::Target::parse(&value).map_err(|e| Error::at("repair target", e))?;
            Ok(Self::Repair(Box::new(RepairArguments {
                target,
                parent_facts: values.remove("--parent-facts").map(Into::into),
                arguments,
            })))
        } else if import {
            let archive = values
                .remove("--archive")
                .ok_or_else(|| Error::at("arguments", "import archive required"))?
                .into();
            Ok(Self::Import(Box::new(ImportArguments {
                archive,
                arguments,
            })))
        } else {
            Ok(Self::Run(Box::new(arguments)))
        }
    }
}

// aecore_env:check_open_files_limit/1 uses signed decimal environment
// values. Keep the difference exact until the RocksDB option boundary.
fn database_open_files(
    environment: &BTreeMap<OsString, OsString>,
    packaged: bool,
) -> Option<std::num::NonZeroU32> {
    use num_bigint::BigInt;
    use std::ffi::OsStr;
    fn integer(value: &OsStr) -> Option<BigInt> {
        let value = value.to_str()?;
        let digits = value.strip_prefix(['+', '-']).unwrap_or(value);
        if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        value.parse().ok()
    }
    let limit = environment
        .get(OsStr::new("AE_OPEN_FILES_LIMIT"))
        .map(OsString::as_os_str);
    let reserve = environment
        .get(OsStr::new("AE_OPEN_FILES_RESERVE"))
        .map(OsString::as_os_str);
    let limit = match limit.filter(|s| !s.is_empty()) {
        Some(raw) => integer(raw)?,
        // hooks/pre_start.sh uses the soft limit for both unset and
        // empty values. A direct VM invocation bypasses that hook.
        #[cfg(unix)]
        None if packaged => {
            use rustix::process::{Resource, getrlimit};
            BigInt::from(getrlimit(Resource::Nofile).current?)
        }
        _ => return None,
    };
    let reserve = reserve
        .and_then(integer)
        .unwrap_or_else(|| BigInt::from(512));
    let available = limit - reserve;
    std::num::NonZeroU32::new(available.min(BigInt::from(i32::MAX)).try_into().ok()?)
}

// aecore_env reads the setup-expanded aeutils user map. Expand only
// the selected field here. The Rust command-line path is always literal.
fn database_path(
    cwd: &Path,
    vm_cwd: &Path,
    explicit: Option<&Path>,
    configuration: &Configuration,
    context: &Context,
) -> Result<PathBuf, Error> {
    if let Some(path) = explicit {
        return Ok(cwd.join(path));
    }
    let Some(value) = configuration.get(&["chain", "db_path"]) else {
        return Ok(cwd.join("data/chain"));
    };
    let expanded = context
        .expand("aeutils", value)
        .map_err(|e| Error::at("database path", e))?;
    let path = expanded
        .as_str()
        .ok_or_else(|| Error::at("database path", "expected string"))?;
    // The launcher enters the release directory before aecore_env applies
    // chain.db_path. Explicit --database and our default stay caller-relative.
    let root = vm_cwd.join(path);
    if cwd != vm_cwd && Path::new(path).is_relative() {
        // Older Rust releases used the caller's directory for relative user
        // paths. Avoid silently creating an empty chain on the first restart.
        let initialized = |dir: &Path| {
            dir.join("CURRENT")
                .try_exists()
                .map_err(|e| Error::at("database path", e))
        };
        if !initialized(&root)? && initialized(&cwd.join(path))? {
            let resolved = configuration
                .resolve(context)
                .map_err(|e| Error::at("configuration capture", e))?;
            if bootstrap::configured::persistence(&resolved)
                .map_err(|e| Error::at("storage configuration", e))?
                == bootstrap::Persistence::Disk
            {
                let mut error = Error::at("database path", "previous caller-relative database");
                error.hint = Some(
                    "Relative chain.db_path now starts in --release-home. A database exists relative to the caller. Use --database with an explicit path to select the intended database.",
                );
                return Err(error);
            }
        }
    }
    Ok(root)
}

#[cfg(test)]
mod database_tests;

impl Arguments {
    pub fn capture_operator(
        &self,
        cwd: &Path,
        environment: &BTreeMap<OsString, OsString>,
        executable: &Path,
    ) -> Result<configuration::application_input::Snapshot, Error> {
        let release = self.release_home.as_ref().map_or_else(
            || executable.parent().unwrap_or(cwd).to_path_buf(),
            |p| cwd.join(p),
        );
        configuration::application_input::Snapshot::capture_with_aecore(
            &self.application_configs,
            cwd,
            &release,
            environment,
            &self.aecore_arguments,
        )
        .map_err(|e| Error::at("operator application input", e))
    }
    pub fn stage(
        self,
        cwd: &Path,
        environment: &BTreeMap<OsString, OsString>,
        executable: &Path,
    ) -> Result<super::Plan, Error> {
        let operator = self.capture_operator(cwd, environment, executable)?;
        self.stage_with_operator(cwd, environment, executable, &operator)
    }
    /// Reuse the generation's immutable application environment on JSON reload.
    pub fn stage_with_operator(
        self,
        cwd: &Path,
        environment: &BTreeMap<OsString, OsString>,
        executable: &Path,
        operator: &configuration::application_input::Snapshot,
    ) -> Result<super::Plan, Error> {
        let loaded = self.load_with_operator(cwd, environment, executable, operator)?;
        super::Plan::load(
            &loaded.configuration,
            loaded.context,
            &loaded.specification,
            loaded.options,
        )
    }
    pub fn prepare(
        self,
        cwd: &Path,
        environment: &BTreeMap<OsString, OsString>,
        executable: &Path,
    ) -> Result<Prepared, Error> {
        self.stage(cwd, environment, executable)?.open()
    }
    fn load(
        self,
        cwd: &Path,
        environment: &BTreeMap<OsString, OsString>,
        executable: &Path,
    ) -> Result<Loaded, Error> {
        let operator = self.capture_operator(cwd, environment, executable)?;
        self.load_with_operator(cwd, environment, executable, &operator)
    }
    fn load_with_operator(
        self,
        cwd: &Path,
        environment: &BTreeMap<OsString, OsString>,
        executable: &Path,
        operator: &configuration::application_input::Snapshot,
    ) -> Result<Loaded, Error> {
        let home = environment
            .get(&OsString::from("HOME"))
            .map(PathBuf::from)
            .ok_or_else(|| Error::at("home directory", "HOME missing"))?;
        let direct_vm = !self.application_configs.is_empty();
        let packaged = self.release_home.is_some() && !direct_vm;
        let release = self.release_home.map_or_else(
            || executable.parent().unwrap_or(cwd).to_path_buf(),
            |p| cwd.join(p),
        );
        let resources = self
            .resources
            .map_or_else(|| release.join("data"), |p| cwd.join(p));
        // The packaged VM starts after cd "$ROOTDIR". A direct -config
        // bypasses the launcher. Keep standalone CLI paths caller-relative.
        let vm_cwd = if packaged { release.as_path() } else { cwd };
        let setup_home = if direct_vm { cwd } else { release.as_path() };
        let directory = |p: &Path| {
            p.to_str()
                .map(str::to_owned)
                .ok_or_else(|| Error::at("resource directories", "UTF-8 required"))
        };
        let mut context = Context::new(Directories {
            home: directory(setup_home)?,
            data: directory(&resources)?,
            log: directory(&release.join("log"))?,
        })
        .map_err(|e| Error::at("release directories", e))?;
        context.database_open_files = database_open_files(environment, packaged);
        operator
            .apply(&mut context)
            .map_err(|e| Error::at("operator application input", e))?;
        let mut discovery = Discovery {
            command_line: self.config,
            application_config: None,
            home: vm_cwd.join(home),
            release_home: setup_home.to_owned(),
        };
        // aeu_env:default_config_file/0 calls setup:get_env only once
        // higher priority inputs are absent. Unused values may be cyclic.
        if discovery.command_line.is_none()
            && !environment.contains_key(std::ffi::OsStr::new("AETERNITY_CONFIG"))
        {
            discovery.application_config = context
                .operator_path("aecore", "config")
                .map_err(|e| Error::at("operator application input", e))?;
            if discovery.application_config.is_none()
                && let Some(path) = context
                    .operator_path("setup", "home")
                    .map_err(|e| Error::at("operator application input", e))?
            {
                discovery.release_home = vm_cwd.join(path);
            }
        }
        let (configuration, _) = discovery
            .load_in(environment, vm_cwd)
            .map_err(|e| Error::at("configuration file", e))?;
        let profile = configuration::presets::Source::File {
            path: cwd.join(self.profile),
            custom_prefunded: false,
        }
        .read(1 << 20)
        .map_err(|e| Error::at("execution profile file", e))?;
        let profile =
            serde_json::from_slice(&profile).map_err(|e| Error::at("execution profile JSON", e))?;
        let specification =
            Specification::from_value(&profile).map_err(|e| Error::at("execution profile", e))?;
        // Filename selection above is an early setup read. The original logging
        // hook fixes the root before plugins and aecore read the user map.
        let context = configuration::logging::after_setup(Arc::new(context), vm_cwd)
            .map_err(|e| Error::at("logging configuration", e))?;
        let database = database_path(
            cwd,
            vm_cwd,
            self.database.as_deref(),
            &configuration,
            &context,
        )?;
        let worker = self.worker.map_or_else(
            || {
                executable.with_file_name(if cfg!(windows) {
                    "ae-dry-run-worker.exe"
                } else {
                    "ae-dry-run-worker"
                })
            },
            |p| cwd.join(p),
        );
        let mut options = Options::new(
            cwd.into(),
            database,
            http::DryRunConfig::new(worker, std::env::temp_dir()),
        );
        options.plugin_environment = environment
            .iter()
            .filter_map(|(key, value)| Some((key.to_str()?.to_owned(), value.to_str()?.to_owned())))
            .collect();
        options.network = self.network;
        options.stratum_rewards =
            self.stratum_contract
                .map(|contract| configuration::stratum::Rewards {
                    contract,
                    reward_delay: configuration::stratum::REWARD_DELAY,
                    confirmation_delay: configuration::stratum::CONFIRMATION_DELAY,
                });
        options.miner_directories = ae_sync::chain::pow::configuration::Directories {
            cuckoo: Some(release.join("lib/aecuckoo/bin")),
            prebuilt: Some(release.join("lib/aecuckooprebuilt/bin")),
        };
        Ok(Loaded {
            configuration,
            context,
            specification,
            options,
        })
    }
}
impl ImportArguments {
    pub fn prepare(
        self,
        cwd: &Path,
        environment: &BTreeMap<OsString, OsString>,
        executable: &Path,
        limits: super::import::Limits,
    ) -> Result<super::import::Prepared, Error> {
        let loaded = self.arguments.load(cwd, environment, executable)?;
        super::import::Prepared::load(
            &loaded.configuration,
            loaded.context,
            &loaded.specification,
            loaded.options,
            self.archive,
            limits,
        )
    }
}

impl RepairArguments {
    pub fn prepare(
        self,
        cwd: &Path,
        environment: &BTreeMap<OsString, OsString>,
        executable: &Path,
        limits: super::repair::Limits,
    ) -> Result<super::repair::Prepared, super::repair::Failure> {
        let loaded = self
            .arguments
            .load(cwd, environment, executable)
            .map_err(super::repair::preflight)?;
        super::repair::Prepared::load(
            &loaded.configuration,
            loaded.context,
            &loaded.specification,
            loaded.options,
            self.target,
            self.parent_facts,
            limits,
        )
    }
}
