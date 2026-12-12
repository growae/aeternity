use super::*;
use ae_chain::split_check::{self as diagnostic, Operation as Query};
#[cfg(unix)]
use diagnostic::{Error, Reply};
#[cfg(unix)]
mod pending;
#[cfg(unix)]
pub(super) use pending::Pending;
#[cfg(all(test, unix))]
mod tests;

#[cfg(unix)]
const QUERY_RESPONSE_BYTES: usize = 16 << 10;
pub(super) fn parse(arguments: Vec<String>) -> io::Result<Request> {
    if arguments.len() > 6 || arguments.iter().any(|s| s.len() > 1024) {
        return Err(invalid("invalid split-check command"));
    }
    let mut positional: Vec<&str> = Vec::new();
    let mut timeout = None;
    let mut args = arguments.iter().skip(1);
    while let Some(arg) = args.next() {
        if arg == "-t" {
            let value = args
                .next()
                .ok_or_else(|| invalid("missing split-check timeout"))?;
            if value.is_empty() || value.len() > 5 || !value.bytes().all(|b| b.is_ascii_digit()) {
                return Err(invalid("invalid split-check timeout"));
            }
            let value: u64 = value
                .parse()
                .map_err(|_| invalid("invalid split-check timeout"))?;
            if value > 60_000 || timeout.replace(value).is_some() {
                return Err(invalid("invalid split-check timeout"));
            }
        } else {
            positional.push(arg);
        }
    }
    let (command, height, account) = match positional.as_slice() {
        [command, height] => (*command, *height, None),
        ["balance", height, account] => ("balance", *height, Some(*account)),
        _ => return Err(invalid("invalid split-check arguments")),
    };
    let digits = height.strip_prefix('-').unwrap_or(height);
    if digits.is_empty() || height.len() > 40 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(invalid("invalid split-check height"));
    }
    let height: i128 = height
        .parse()
        .map_err(|_| invalid("invalid split-check height"))?;
    let operation = match (command, account) {
        ("run-mainnet", None) => Query::RunMainnet,
        ("run-testnet", None) => Query::RunTestnet,
        ("balance-mainnet", None) => Query::BalanceMainnet,
        ("balance-testnet", None) => Query::BalanceTestnet,
        ("rewards", None) => Query::Rewards,
        ("balance", Some(account)) => Query::Balance(account.to_owned()),
        _ => return Err(invalid("unknown split-check command")),
    };
    Ok(Request {
        operation: Operation::SplitCheck(diagnostic::Request { height, operation }),
        timeout: Duration::from_millis(timeout.unwrap_or(10_000)),
        arguments,
    })
}
#[cfg(unix)]
fn unavailable() -> Response {
    Response::error("Split check unavailable")
}
#[cfg(unix)]
fn limited() -> Response {
    Response::error("Split check limit reached")
}
#[cfg(unix)]
fn render(result: Result<Reply, Error>) -> Response {
    match result {
        Ok(Reply::Amount(value)) => {
            if value.as_bytes().len() > diagnostic::Limits::default().integer_bytes {
                return limited();
            }
            let text = num_bigint::BigUint::from_bytes_be(value.as_bytes()).to_str_radix(10);
            if text.len() > QUERY_RESPONSE_BYTES {
                limited()
            } else {
                Response::ok(text)
            }
        }
        Ok(Reply::Matches(value)) => Response::ok(value.to_string()),
        Err(Error::MissingFortuna) => Response::error("Split check requires a Fortuna activation"),
        Err(Error::InvalidRange) => Response::error("Split check reward range is invalid"),
        Err(Error::InvalidHeight) => {
            Response::error("Split check height is outside the stored height domain")
        }
        Err(Error::MissingSelected(height)) => Response::error(&format!(
            "Split check requires a selected key block at height {height}"
        )),
        Err(Error::MissingState(_)) => Response::error("Split check state is unavailable"),
        Err(Error::InvalidIdentifier) => Response::error("Split check identifier is invalid"),
        Err(Error::AccountNotFound) => Response::error("Split check account is absent"),
        Err(Error::MissingFees(_)) => Response::error("Split check recorded fees are unavailable"),
        Err(Error::Fraud {
            value: Some(true), ..
        }) => Response::error("Split check requires an unreported-fraud key"),
        Err(Error::Fraud { .. }) => Response::error("Split check fraud status is unavailable"),
        Err(Error::MissingHeader(_)) => {
            Response::error("Split check previous-key header is unavailable")
        }
        Err(Error::ResourceLimit) => limited(),
        Err(Error::Interrupted | Error::Backend(_)) => unavailable(),
    }
}
