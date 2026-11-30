// Operator commands corresponding to apps/aeutils/priv/admin, aeternity fa2a6d7.
// Copyright (c) Aeternity developers. ISC: repository LICENSE.
#[cfg(unix)]
use ae_storage::pool::{Failure, worker};
use ae_types::Hash256;
use std::{ffi::OsString, io, path::PathBuf, time::Duration};

#[cfg(unix)]
mod unix;
#[cfg(unix)]
pub use unix::{Listener, Server, execute};
#[cfg(not(unix))]
mod unsupported;
#[cfg(not(unix))]
pub use unsupported::{Listener, Server, execute};

pub const USAGE: &str = "ae-node admin --socket PATH tx_pool size [--show all|visited|not_visited] [-t MILLISECONDS]\n       ae-node admin --socket PATH tx_pool inspect HASH [-t MILLISECONDS]\n       ae-node admin --socket PATH tx_pool miner_gas_price get [-t MILLISECONDS]\nEnable the local Unix socket with --admin-socket PATH in an existing private directory (mode 0700). The timeout defaults to 10000 ms and is limited to 60000 ms. These commands read the live transaction pool.";
const FRAME_BYTES: usize = 4096;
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
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Operation {
    Size(Selection),
    Inspect(Hash256),
    MinerGasPrice,
}
#[derive(Debug)]
pub struct Arguments {
    pub socket: PathBuf,
    #[cfg_attr(not(unix), allow(dead_code))]
    request: Request,
}
#[derive(Debug)]
#[cfg_attr(not(unix), allow(dead_code))]
struct Request {
    operation: Operation,
    timeout: Duration,
    arguments: Vec<String>,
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
        if arguments.len() > 8
            || serde_json::to_vec(&arguments)?.len() > FRAME_BYTES
            || arguments.first().map(String::as_str) != Some("tx_pool")
        {
            return Err(invalid("invalid admin command"));
        }
        let mut positional = Vec::new();
        let mut show = None;
        let mut timeout = None;
        let mut args = arguments[1..].iter();
        while let Some(arg) = args.next() {
            match arg.as_str() {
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
            ["size"] => Operation::Size(match show.unwrap_or("all") {
                "all" => Selection::All,
                "visited" => Selection::Visited,
                "not_visited" => Selection::NotVisited,
                _ => return Err(invalid("unsupported pool selection")),
            }),
            ["inspect", hash] if show.is_none() => {
                let bytes = ae_codec::api::decode_as(ae_codec::api::ApiType::TxHash, hash)
                    .map_err(|_| invalid("Decode error, the tx_hash is invalid"))?;
                Operation::Inspect(Hash256(
                    bytes
                        .try_into()
                        .map_err(|_| invalid("Decode error, the tx_hash is invalid"))?,
                ))
            }
            ["miner_gas_price", "get"] if show.is_none() => Operation::MinerGasPrice,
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
}
#[cfg(unix)]
enum Pending {
    Size(worker::Ticket<ae_storage::pool::Inspection>, Selection),
    Inspect(worker::Ticket<ae_mempool::pool::Inspection>),
    Gas(worker::Ticket<worker::accounts::Retained<ae_storage::pool::PolicySettings>>),
}
#[cfg(unix)]
impl Pending {
    // Capture and submit exactly once before installing the response timer.
    // Settling a timed-out future must never start a previously unpolled read.
    fn submit(pool: &worker::Client, operation: Operation) -> Result<Self, worker::Error> {
        Ok(match operation {
            Operation::Size(show) => Self::Size(pool.inspection()?, show),
            Operation::Inspect(hash) => Self::Inspect(pool.inspect(hash)?),
            Operation::MinerGasPrice => Self::Gas(pool.policy_settings(1024)?),
        })
    }
    async fn finish(self) -> Result<Response, worker::Error> {
        Ok(match self {
            Self::Size(ticket, show) => {
                let info = ticket.await?;
                Response::size(info.active, info.visited, show)
            }
            Self::Inspect(ticket) => Response::inspection(ticket.await?),
            Self::Gas(ticket) => {
                // Bound conversion; keep reply credit until materialization.
                let policy = ticket.await?;
                Response::gas(&policy.value.minimum_miner_gas_price)
            }
        })
    }
}

#[cfg(all(test, unix))]
mod tests;
