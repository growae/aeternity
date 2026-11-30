use super::*;
use crate::cli::{self, Plan};
#[cfg(unix)]
mod pending;
#[cfg(unix)]
pub(super) use pending::{Pending, submit};

pub(super) fn parse(arguments: Vec<String>) -> io::Result<Request> {
    let (line, timeout) = match &arguments[1..] {
        [line] => (line, "10000"),
        [line, flag, value] if flag == "-t" => (line, value.as_str()),
        _ => {
            return Err(invalid(
                "cli requires one command line and optional -t MILLISECONDS",
            ));
        }
    };
    if timeout.is_empty() || timeout.len() > 5 || !timeout.bytes().all(|b| b.is_ascii_digit()) {
        return Err(invalid("invalid cli timeout"));
    }
    let timeout: u64 = timeout
        .parse()
        .map_err(|_| invalid("invalid cli timeout"))?;
    if timeout > 60000 {
        return Err(invalid("invalid cli timeout"));
    }
    let plan = match cli::plan(line) {
        Ok(plan) => plan,
        // A native parser exception must not kill the Rust command session.
        Err(cli::Error::UnsupportedSyntax) => Plan::Reply("Error executing command"),
        Err(_) => return Err(invalid("CLI command limit reached")),
    };
    Ok(Request {
        operation: Operation::Interactive(plan),
        timeout: Duration::from_millis(timeout),
        arguments,
    })
}
#[cfg(unix)]
pub(super) fn is_peer(plan: &Plan) -> bool {
    matches!(
        plan,
        Plan::Peers(_)
            | Plan::PeerAdd { .. }
            | Plan::PeerRemove(_)
            | Plan::PeerBlock(_)
            | Plan::PeerUnblock(_)
    )
}
#[cfg(unix)]
pub(super) fn rendered(result: Result<String, cli::Error>) -> Response {
    match result {
        Ok(text) => Response::ok(text),
        Err(cli::Error::Limit) => Response::error("CLI response limit reached"),
        Err(_) => Response::error("CLI response has unsupported output"),
    }
}
#[cfg(all(test, unix))]
mod tests;
