// Operator commands corresponding to apps/aeutils/priv/admin, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
#[cfg(unix)]
use ae_storage::pool::{Failure, worker};
#[cfg(unix)]
mod admission;
mod configuration;
mod forks;
mod interactive;
mod logging;
mod migrate;
mod peers;
mod plugins;
mod recording;
mod rollback;
mod scan;
mod split_check;
mod status;
pub mod whitelist;
use crate::application::command::rollback::Arguments as RollbackArguments;
use ae_types::{Hash256, Unsigned};
use std::{ffi::OsString, io, path::PathBuf, time::Duration};

#[cfg(unix)]
mod unix;
#[cfg(unix)]
pub use unix::{
    Listener, MigrationRequest, ModeChange, RollbackRequest, Server, TransitionRequest, execute,
    execute_with_progress,
};
#[cfg(not(unix))]
mod unsupported;
#[cfg(not(unix))]
pub use unsupported::{
    Listener, MigrationRequest, ModeChange, RollbackRequest, Server, TransitionRequest, execute,
};

pub const USAGE: &str = concat!(
    "ae-node db_migrate --socket PATH [-s|--silent]\n       ae-node admin --socket PATH db_migrate [-s|--silent]\nEnter maintenance and check the running Rust RocksDB layout for pending table migration. Restore the prior mode on success. This does not import an Erlang database. A failed database check leaves maintenance enabled.\n       ",
    "ae-node db_rollback --socket PATH [-h|--height HEIGHT] [-b|--blockhash kh_...|mh_...] [-w|--whitelist [true|false]]\n       ae-node admin --socket PATH db_rollback OPTIONS\nRoll back the chain under exclusive maintenance. Specify a height, a block hash or the loaded whitelist. Whitelist takes precedence. Height with a matching hash selects the key at that height. A lost response can follow a completed change. Check the chain before issuing another command. The wait limit is one hour. Encoded options are limited to 64 KiB.\n       ",
    "ae-node db_safe_access_scan --socket PATH [-t|--tree all|accounts|calls|contracts|oracles|channels|ns]\n       ae-node admin --socket PATH db_safe_access_scan [--tree TREE]\nCheck the selected key's stored tree nodes with garbage collection off. Defaults to all six trees. The scan has a one-hour deadline.\n       ",
    "ae-node offline|maintenance --socket PATH on|off|status [-t MILLISECONDS]\n       ae-node admin --socket PATH offline on|off|status [-t MILLISECONDS]\n       ae-node admin --socket PATH maintenance on|off|status [-t MILLISECONDS]\nOn selects the requested mode. Off selects normal. Status prints on or off. Changes restart services over retained storage and keep live settings. The timeout defaults to 10000 ms and applies only to waiting for changes. You can repeat -t before or after the action. The last value applies. A change can finish after timeout.\n       ",
    "ae-node admin --socket PATH split-check rewards|balance-mainnet|balance-testnet|run-mainnet|run-testnet HEIGHT [-t MILLISECONDS]\n       ae-node admin --socket PATH split-check balance HEIGHT IDENTIFIER [-t MILLISECONDS]\nHistorical reward diagnostic: uses one selected snapshot, recorded fees and the fixed 109/1000 split, not the current developer reward policy. Named operations choose an account, not another network. The range is Fortuna+1 through HEIGHT-reward_delay; every current/previous fraud flag must be false. Limits: 2,000,000 rows, 20,000,000 point reads, 64 GiB cumulative input, 1 MiB per node/record and 4096-byte integers. Unavailable/pruned state, reported fraud, exhausted budgets or cancellation fail without a partial sum. Default timeout 10000 ms, maximum 60000 ms; no chain mutation.\n       ",
    "ae-node admin --socket PATH channels trace start [--records N] [--bytes N] [--event-bytes N] [-t MILLISECONDS]\n       ae-node admin --socket PATH channels trace status | stop | clear [-t MILLISECONDS]\n       ae-node admin --socket PATH channels trace marker TEXT | save PATH [-t MILLISECONDS]\nRecord peer events on existing and new channel connections. Defaults: 4096 records, 8 MiB logical retained bytes, 256 KiB per event. Limits stop capture while retaining its prefix. Stop before saving, and clear before starting another capture. Save creates a new file on the node host, never overwrites, and retains the recording on success or failure. Versioned NDJSON preserves logical fields, decimal integers, hexadecimal binaries, connection identities and monotonic elapsed time; a final complete record marks the full export. Export is limited to 64 MiB. A failed export may leave a partial new file. Node shutdown stops capture; cold restart does not retain it. A lost command response does not authorize automatic retries.\n       ",
    "ae-node admin --socket PATH logging console SELECTOR [-t MILLISECONDS]\nSet the running node's General and Sync console filters and print the previous lowest enabled level. SELECTOR accepts a level, =LEVEL, <LEVEL, >LEVEL, <=LEVEL, >=LEVEL (also =< and =>), and leading ! complements. Quote shell operators. The selector is limited to 8192 UTF-8 bytes. File and Database output policies are unchanged. A committed configuration reload resets this temporary override. The timeout defaults to 10000 ms and is limited to 60000 ms. A lost response may follow a completed change; do not retry automatically.\n       ",
    "ae-node admin --socket PATH plugins list | status NAME | call NAME METHOD JSON [-t MILLISECONDS]\nCalls retain their accepted identity through caller timeout; do not automatically repeat a lost response.\n       ",
    "ae-node admin --socket PATH config status [-t MILLISECONDS]\n       ae-node admin --socket PATH config update JSON [--notify true|false] [--revision UINT64] [-t MILLISECONDS]\nConfiguration patches are limited to 1 MiB and stored in the application-lifetime cache. The default is to publish the patch notification. Live consumers include resilience depth notifications and transaction-pool TTL, nonce, reentry, miner gas-price and authentication-gas policy reads. Other cached settings may require service reload. Status reports cache/source revisions and effective resilience state without exposing configuration secrets. --revision rejects a stale cache revision. Reload replaces service inputs after readiness, applying changed file-policy fields while preserving overrides for unchanged fields; a cold restart rereads files. Lost responses never authorize automatic retries.\n       ",
    "ae-node admin --socket PATH cli LINE [-t MILLISECONDS]\nExecute one interactive command line. The timeout defaults to 10000 ms and is limited to 60000 ms. Input is limited to 8192 UTF-8 bytes and 128 tokens. Peer blocking by public key requires a known or already blocked peer; trusted peers remain protected.\n       ",
    "ae-node admin --socket PATH forks [--top UINT32] [--depth UINT32] [-t MILLISECONDS]\nFork analysis defaults to the current height and depth 100, excluding the lower boundary. It reports complete branches, including ancestors below that boundary, from one database snapshot. Limits: 4096 indexed heights, 16384 headers plus index rows, 131072 work steps, 1024 forks and 2 MiB response. Exceeding a limit fails the whole request.\n       ",
    "ae-node status --socket PATH [-t MILLISECONDS]\n       ae-node admin --socket PATH status [-t MILLISECONDS]\nStatus uses a 5000 ms default, a 60000 ms maximum and a 16 KiB response limit. Chain fields share one selected snapshot; other services are sampled independently. A changed owner makes the request unavailable.\n       ",
    "ae-node admin --socket PATH tx_pool size [--show all|visited|not_visited] [-t MILLISECONDS]\n       ae-node admin --socket PATH tx_pool inspect HASH [-t MILLISECONDS]\n       ae-node admin --socket PATH tx_pool miner_gas_price get [-t MILLISECONDS]\n       ae-node admin --socket PATH tx_pool miner_gas_price set NUMBER [-t MILLISECONDS]\n       ae-node admin --socket PATH tx_pool push TRANSACTION [-f|--force] [-t MILLISECONDS]\n       ae-node admin --socket PATH tx_pool delete HASH [-t MILLISECONDS]\nEnable the local Unix socket with --admin-socket PATH in an existing private directory (mode 0700). The timeout defaults to 10000 ms and is limited to 60000 ms. --force bypasses normal pool admission checks, including signature and fee checks, and permits deleted transactions to reenter. Block validation still applies. Gas-price updates require at least 1000000, accept up to 1024 binary bytes, survive worker replacement and reset when the database is closed. They do not rewrite pending transactions. A lost response or a timeout after submission does not cancel the command; do not automatically repeat it.",
    "\n       ae-node admin --socket PATH peers list connected [--show all|inbound|outbound] [-c|--count] [-t MILLISECONDS]\n       ae-node admin --socket PATH peers list verified|unverified|blocked [-c|--count] [-t MILLISECONDS]\n       ae-node admin --socket PATH peers add ADDRESS [-c|--trusted] [-t MILLISECONDS]\n       ae-node admin --socket PATH peers remove PEER_ID | block ADDRESS | unblock PEER_ID [-t MILLISECONDS]\nPeer lists are complete or return an explicit limit error (1024 entries, 1 MiB retained addresses, 2 MiB response). Peer commands require active networking. Add accepts IPv4-compatible hosts and ports 1..65535. Block preserves raw address ports. Boolean flags accept explicit true/false. Unverified list output preserves native concatenation. Lost responses never authorize automatic retries."
);
const FRAME_BYTES: usize = 16 << 20;
#[cfg(unix)]
const RESPONSE_BYTES: usize = 2 << 20;
#[cfg(unix)]
const IO_TIMEOUT: Duration = Duration::from_secs(10);
#[cfg(unix)]
const CLIENTS: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Selection {
    All,
    Visited,
    NotVisited,
}
#[derive(Debug, Clone, PartialEq, Eq)]
enum Operation {
    Recording(recording::Operation),
    Console(crate::operational_log::ConsoleFilter),
    Configuration(configuration::Operation),
    Interactive(crate::cli::Plan),
    ModeStatus(crate::configuration::resolution::ApplicationMode),
    Switch(crate::configuration::resolution::ApplicationMode),
    Rollback(RollbackArguments),
    Migrate { silent: bool },
    Status,
    Forks(ae_chain::repository::forks::Request),
    Whitelist(ae_sync::chain::query::whitelist::Request),
    SplitCheck(ae_chain::split_check::Request),
    Scan(Option<ae_chain::repository::retention::Tree>),
    Peer(peers::Operation),
    Plugin(plugins::Operation),
    Size(Selection),
    Inspect(Hash256),
    MinerGasPrice,
    SetMinerGasPrice(Unsigned),
    Delete(Hash256),
    Push { encoded: String, force: bool },
}
impl Operation {
    #[cfg(unix)]
    fn mutates(&self) -> bool {
        matches!(
            self,
            Self::Switch(_)
                | Self::Rollback(_)
                | Self::Migrate { .. }
                | Self::Console(_)
                | Self::Delete(_)
                | Self::Push { .. }
                | Self::SetMinerGasPrice(_)
        ) || matches!(self, Self::Peer(operation) if operation.mutates())
            || matches!(self, Self::Recording(operation) if operation.mutates())
            || matches!(self, Self::Interactive(plan) if plan.mutates())
            || matches!(self, Self::Configuration(operation) if operation.mutates())
            || matches!(self, Self::Plugin(operation) if operation.mutates())
    }
    #[cfg(unix)]
    fn outcome(&self) -> &'static str {
        if matches!(self, Self::Switch(_)) {
            "mode change"
        } else if matches!(self, Self::Migrate { .. }) {
            "database migration"
        } else if matches!(self, Self::Rollback(_)) {
            "rollback"
        } else if matches!(self, Self::Recording(_)) {
            "channel trace command"
        } else if matches!(self, Self::Console(_)) {
            "console filter change"
        } else if matches!(self, Self::Plugin(_)) {
            "plugin call"
        } else if matches!(self, Self::Configuration(_)) {
            "configuration update"
        } else if matches!(self, Self::Peer(_))
            || matches!(self, Self::Interactive(p) if interactive::is_peer(p))
        {
            "peer command"
        } else {
            "transaction"
        }
    }
}
#[derive(Debug)]
pub struct Arguments {
    pub socket: PathBuf,
    #[cfg_attr(not(unix), allow(dead_code))]
    request: Request,
}
#[cfg_attr(not(unix), allow(dead_code))]
struct Request {
    operation: Operation,
    timeout: Duration,
    arguments: Vec<String>,
}
impl std::fmt::Debug for Request {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AdminRequest")
            .field("operation", &self.operation)
            .field("timeout", &self.timeout)
            .finish_non_exhaustive()
    }
}
#[derive(Debug, PartialEq, Eq)]
pub struct Response {
    pub success: bool,
    pub text: String,
}
fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}
impl Arguments {
    pub fn is_status(&self) -> bool {
        matches!(self.request.operation, Operation::Status)
    }
    pub fn parse(args: impl IntoIterator<Item = OsString>) -> io::Result<Self> {
        let mut args = args.into_iter();
        if args.next().as_deref() != Some(std::ffi::OsStr::new("--socket")) {
            return Err(invalid("admin requires --socket PATH"));
        }
        let socket = args
            .next()
            .filter(|p| !p.is_empty())
            .ok_or_else(|| invalid("admin requires a socket path"))?
            .into();
        let arguments = args
            .map(|s| {
                s.into_string()
                    .map_err(|_| invalid("admin arguments require UTF-8"))
            })
            .collect::<io::Result<Vec<_>>>()?;
        Ok(Self {
            socket,
            request: Request::parse(arguments)?,
        })
    }
}
impl Request {
    fn parse(arguments: Vec<String>) -> io::Result<Self> {
        use crate::configuration::resolution::ApplicationMode;
        match arguments.first().map(String::as_str) {
            Some("db_migrate") => return migrate::parse(arguments),
            Some("db_rollback") => return rollback::parse(arguments),
            Some("offline") => return status::mode(arguments, ApplicationMode::Offline),
            Some("maintenance") => return status::mode(arguments, ApplicationMode::Maintenance),
            _ => {}
        }
        if arguments.first().map(String::as_str) == Some("create_whitelist") {
            if arguments.len() == 1 {
                return Err(invalid("supply at least one create_whitelist option"));
            }
            return whitelist::request(arguments);
        }
        if arguments.first().map(String::as_str) == Some("channels") {
            return recording::parse(arguments);
        }
        if arguments.first().map(String::as_str) == Some("logging") {
            return logging::parse(arguments);
        }
        if arguments.first().map(String::as_str) == Some("plugins") {
            return plugins::parse(arguments);
        }
        if arguments.first().map(String::as_str) == Some("config") {
            return configuration::parse(arguments);
        }
        if arguments.first().map(String::as_str) == Some("cli") {
            return interactive::parse(arguments);
        }
        if arguments.first().map(String::as_str) == Some("db_safe_access_scan") {
            return scan::parse(arguments);
        }
        if arguments.first().map(String::as_str) == Some("split-check") {
            return split_check::parse(arguments);
        }
        if arguments.first().map(String::as_str) == Some("forks") {
            return forks::parse(arguments);
        }
        if arguments.first().map(String::as_str) == Some("status") {
            return status::parse(arguments);
        }
        if arguments.first().map(String::as_str) == Some("peers") {
            return peers::parse(arguments);
        }
        if arguments.len() > 8
            || serde_json::to_vec(&arguments)?.len() > FRAME_BYTES
            || arguments.first().map(String::as_str) != Some("tx_pool")
        {
            return Err(invalid("invalid admin command"));
        }
        let mut positional = Vec::new();
        let mut show = None;
        let mut timeout = None;
        let mut force = None;
        let mut args = arguments[1..].iter().peekable();
        while let Some(arg) = args.next() {
            match arg.as_str() {
                "-f" | "--force" => {
                    let value = match args.peek().map(|s| s.as_str()) {
                        Some("true" | "false") => args.next().is_some_and(|s| s == "true"),
                        _ => true,
                    };
                    if force.replace(value).is_some() {
                        return Err(invalid("duplicate --force"));
                    }
                }
                value if value.starts_with("--force=") => {
                    let value = match &value[8..] {
                        "true" => true,
                        "false" => false,
                        _ => return Err(invalid("invalid --force value")),
                    };
                    if force.replace(value).is_some() {
                        return Err(invalid("duplicate --force"));
                    }
                }
                value if value.starts_with("--show=") => {
                    if show.replace(&value[7..]).is_some() {
                        return Err(invalid("duplicate --show"));
                    }
                }
                "--show" => {
                    let value = args.next().ok_or_else(|| invalid("missing --show value"))?;
                    if show.replace(value.as_str()).is_some() {
                        return Err(invalid("duplicate --show"));
                    }
                }
                "-t" => {
                    let value = args.next().ok_or_else(|| invalid("missing timeout"))?;
                    if value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit()) {
                        return Err(invalid("invalid timeout"));
                    }
                    let value: u64 = value.parse().map_err(|_| invalid("invalid timeout"))?;
                    if value > 60_000 || timeout.replace(value).is_some() {
                        return Err(invalid("invalid or duplicate timeout"));
                    }
                }
                value => positional.push(value),
            }
        }
        let operation = match positional.as_slice() {
            ["size"] if force.is_none() => Operation::Size(match show.unwrap_or("all") {
                "all" => Selection::All,
                "visited" => Selection::Visited,
                "not_visited" => Selection::NotVisited,
                _ => return Err(invalid("unsupported pool selection")),
            }),
            [command @ ("inspect" | "delete"), hash] if show.is_none() && force.is_none() => {
                if hash.len() > 64 {
                    return Err(invalid("Decode error, the tx_hash is invalid"));
                }
                let bytes = ae_codec::api::decode_as(ae_codec::api::ApiType::TxHash, hash)
                    .map_err(|_| invalid("Decode error, the tx_hash is invalid"))?;
                let hash = Hash256(
                    bytes
                        .try_into()
                        .map_err(|_| invalid("Decode error, the tx_hash is invalid"))?,
                );
                if *command == "delete" {
                    Operation::Delete(hash)
                } else {
                    Operation::Inspect(hash)
                }
            }
            ["miner_gas_price", "get"] if show.is_none() && force.is_none() => {
                Operation::MinerGasPrice
            }
            ["miner_gas_price", "set", value] if show.is_none() && force.is_none() => {
                let digits = value.strip_prefix('+').unwrap_or(value);
                if digits.is_empty()
                    || digits.len() > 2467
                    || !digits.bytes().all(|b| b.is_ascii_digit())
                {
                    return Err(invalid("invalid miner gas price"));
                }
                let number = num_bigint::BigUint::parse_bytes(digits.as_bytes(), 10).unwrap();
                if number < num_bigint::BigUint::from(1_000_000u64)
                    || number.to_bytes_be().len() > ae_storage::pool::MAX_MINER_GAS_PRICE_BYTES
                {
                    return Err(invalid(
                        "miner gas price must be at least 1000000 and at most 1024 bytes",
                    ));
                }
                Operation::SetMinerGasPrice(
                    Unsigned::from_field_bytes(&number.to_bytes_be()).unwrap(),
                )
            }
            ["push", encoded] if show.is_none() => Operation::Push {
                encoded: (*encoded).to_owned(),
                force: force.unwrap_or(false),
            },
            _ => return Err(invalid("unsupported admin command or option")),
        };
        Ok(Self {
            operation,
            timeout: Duration::from_millis(timeout.unwrap_or(10_000)),
            arguments,
        })
    }
}
#[cfg(unix)]
impl Response {
    fn ok(text: String) -> Self {
        Self {
            success: true,
            text,
        }
    }
    fn error(text: &str) -> Self {
        Self {
            success: false,
            text: format!("{text}\n"),
        }
    }
    fn failure(error: worker::Error) -> Self {
        use ae_mempool::pool::Error;
        Self::error(match error {
            worker::Error::Service(Failure::Policy(Error::NotFound)) => {
                "Transaction not present in the tx-pool"
            }
            worker::Error::Service(Failure::Policy(Error::AlreadyAccepted)) => {
                "Transaction already accepted"
            }
            worker::Error::Saturated | worker::Error::RequestTooLarge => {
                "Transaction pool request limit reached"
            }
            _ => "Transaction pool unavailable",
        })
    }
    fn size(active: usize, visited: usize, show: Selection) -> Self {
        Self::ok(
            match show {
                Selection::All => active + visited,
                Selection::Visited => visited,
                Selection::NotVisited => active,
            }
            .to_string(),
        )
    }
    fn inspection(info: ae_mempool::pool::Inspection) -> Self {
        Self::ok(format!(
            "Failures: {}\nVisited : {}\nTTL     : {}\n",
            info.failures, info.visited, info.expires
        ))
    }
    fn gas(price: &ae_types::Unsigned) -> Self {
        Self::ok(num_bigint::BigUint::from_bytes_be(price.as_bytes()).to_str_radix(10))
    }
    fn updated_gas(price: &Unsigned) -> Self {
        Self::ok(format!("Updated to {}\n", Self::gas(price).text))
    }
}
#[cfg(unix)]
enum DatabaseCommand {
    Rollback(RollbackArguments),
    Migrate { silent: bool },
}
#[cfg(unix)]
impl DatabaseCommand {
    fn unavailable(&self) -> Response {
        Response::error(match self {
            Self::Rollback(_) => "Rollback owner unavailable",
            Self::Migrate { .. } => "Migration owner unavailable",
        })
    }
}

#[cfg(unix)]
enum Pending {
    Switch(crate::configuration::resolution::ApplicationMode),
    Database(DatabaseCommand),
    Reply(Response),
    Interactive(interactive::Pending),
    Status(Box<status::Pending>),
    Forks(Box<forks::Pending>),
    Whitelist(Box<whitelist::Pending>),
    SplitCheck(Box<split_check::Pending>),
    Scan(Option<ae_chain::repository::retention::Tree>),
    Peer(peers::Pending),
    Plugin(crate::plugins::Ticket),
    Size(worker::Ticket<ae_storage::pool::Inspection>, Selection),
    Inspect(worker::Ticket<worker::accounts::Retained<ae_mempool::pool::Inspection>>),
    Gas(worker::Ticket<worker::accounts::Retained<Unsigned>>),
    SetGas(worker::Ticket<u64>, Unsigned),
    Push(worker::Ticket<ae_storage::pool::Submission>),
    Delete(worker::Ticket<()>),
}
#[cfg(unix)]
impl Pending {
    // Capture and submit exactly once before installing the response timer.
    // Settling a timed-out future must never start previously unpolled work.
    fn submit(pool: &worker::Client, operation: admission::Decoded) -> Result<Self, Response> {
        use admission::Decoded;
        Ok(match operation {
            Decoded::Size(show) => Self::Size(pool.inspection().map_err(Response::failure)?, show),
            Decoded::Inspect(hash) => Self::Inspect(pool.inspect(hash).map_err(Response::failure)?),
            Decoded::MinerGasPrice => Self::Gas(
                pool.bounded_miner_gas_price(ae_storage::pool::MAX_MINER_GAS_PRICE_BYTES)
                    .map_err(Response::failure)?,
            ),
            Decoded::SetMinerGasPrice(price) => Self::SetGas(
                pool.set_minimum_miner_gas_price(price.clone())
                    .map_err(Response::failure)?,
                price,
            ),
            Decoded::Delete(hash) => Self::Delete(pool.delete(hash).map_err(Response::failure)?),
            Decoded::Push { transaction, force } => Self::Push(
                if force {
                    pool.force_push(transaction)
                } else {
                    pool.push(transaction, ae_mempool::pool::Event::Created, false)
                }
                .map_err(admission::push_failure)?,
            ),
        })
    }
    async fn finish(self, cpu: &ae_sync::blocking::Pool) -> Completed {
        let result = match self {
            Self::Switch(_) | Self::Database(_) => {
                unreachable!("transitions belong to the release owner")
            }
            Self::Reply(response) => return response.into(),
            Self::Plugin(ticket) => return plugins::finish(ticket).await,
            Self::Interactive(pending) => return pending.finish(cpu).await,
            Self::Status(pending) => return pending.finish(cpu).await,
            Self::Forks(pending) => return pending.finish().await,
            Self::Whitelist(pending) => return pending.finish().await,
            Self::SplitCheck(pending) => return pending.finish().await,
            Self::Scan(_) => unreachable!("scan progress uses the streaming response path"),
            Self::Peer(pending) => return pending.finish(cpu).await,
            Self::Size(ticket, show) => ticket
                .await
                .map(|info| Response::size(info.active, info.visited, show)),
            Self::Inspect(ticket) => {
                return match ticket.await {
                    Ok(info) => Completed {
                        response: Response::inspection(info.value),
                        _plugin: None,
                        _pool: Some(info.credits),
                        _chain: None,
                        _peers: None,
                    },
                    Err(error) => Response::failure(error).into(),
                };
            }
            Self::Gas(ticket) => {
                // Bound conversion; keep reply credit until materialization.
                ticket.await.map(|price| Response::gas(&price.value))
            }
            Self::SetGas(ticket, price) => {
                return match ticket.await {
                    Ok(_) => Response::updated_gas(&price),
                    Err(error) => admission::mutation_failure(error, false),
                }
                .into();
            }
            Self::Push(ticket) => {
                return match ticket.await {
                    Ok(_) => admission::pushed(),
                    Err(error) => admission::mutation_failure(error, true),
                }
                .into();
            }
            Self::Delete(ticket) => {
                return match ticket.await {
                    Ok(()) => admission::deleted(),
                    Err(error) => admission::mutation_failure(error, false),
                }
                .into();
            }
        };
        result.unwrap_or_else(Response::failure).into()
    }
}

#[cfg(unix)]
struct Completed {
    response: Response,
    // Keep both registry and network credits through delivery, including a
    // slow client or the timeout path that settles accepted work.
    _peers: Option<ae_sync::network::admin::Retained>,
    _chain: Option<ae_sync::chain::query::ReadCredits>,
    _pool: Option<worker::accounts::Credits>,
    _plugin: Option<crate::plugins::Reply>,
}
#[cfg(unix)]
impl From<Response> for Completed {
    fn from(response: Response) -> Self {
        Self {
            response,
            _peers: None,
            _chain: None,
            _pool: None,
            _plugin: None,
        }
    }
}

#[cfg(all(test, unix))]
mod tests;
