use super::*;
use ae_p2p::{
    discovery::Target,
    registry::{Direction, admin::Selection},
};

#[cfg(unix)]
mod pending;
#[cfg(all(test, unix))]
pub(super) use pending::{Decoded, format};
#[cfg(unix)]
pub(super) use pending::{Pending, decode};

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Operation {
    List { selection: Selection, count: bool },
    Add { address: String, trusted: bool },
    Remove(String),
    Block(String),
    Unblock(String),
}
impl Operation {
    #[cfg(unix)]
    pub(super) fn mutates(&self) -> bool {
        !matches!(self, Self::List { .. })
    }
}
pub(super) fn parse(arguments: Vec<String>) -> io::Result<Request> {
    use options::Syntax;
    if serde_json::to_vec(&arguments)?.len() > 32768 {
        return Err(invalid("peer admin request limit reached"));
    }
    let Some((command, tail)) = arguments[1..].split_first() else {
        return Err(invalid("missing peer command"));
    };
    let (operation, timeout) = match command.as_str() {
        "list" => {
            let Some((kind, words)) = tail.split_first() else {
                return Err(invalid("missing peer selection"));
            };
            let syntax = if kind == "connected" {
                Syntax::Connected
            } else {
                Syntax::Count
            };
            let opts = syntax.parse(words)?;
            if opts.value.is_some() {
                return Err(invalid("unexpected peer list argument"));
            }
            let selection = match kind.as_str() {
                "connected" => Selection::Connected(match opts.show.unwrap_or("all") {
                    "all" => None,
                    "inbound" => Some(Direction::Inbound),
                    "outbound" => Some(Direction::Outbound),
                    _ => {
                        return Err(invalid(
                            "Not supported option for argument 'show': {all|inbound|outbound}",
                        ));
                    }
                }),
                "verified" => Selection::Available(Target::Verified),
                "unverified" => Selection::Available(Target::Unverified),
                "blocked" => Selection::Blocked,
                _ => return Err(invalid("unsupported peer selection or option")),
            };
            (
                Operation::List {
                    selection,
                    count: opts.flag,
                },
                opts.timeout,
            )
        }
        "add" => {
            let opts = Syntax::Add.parse(tail)?;
            let address = opts.value.ok_or_else(|| invalid("missing peer address"))?;
            (
                Operation::Add {
                    address: address.into(),
                    trusted: opts.flag,
                },
                opts.timeout,
            )
        }
        cmd @ ("remove" | "block" | "unblock") => {
            let opts = Syntax::Plain.parse(tail)?;
            let value = opts.value.ok_or_else(|| invalid("missing peer argument"))?;
            let operation = match cmd {
                "remove" => Operation::Remove(value.into()),
                "block" => Operation::Block(value.into()),
                _ => Operation::Unblock(value.into()),
            };
            (operation, opts.timeout)
        }
        _ => return Err(invalid("unsupported peer command")),
    };
    Ok(Request {
        operation: super::Operation::Peer(operation),
        timeout,
        arguments,
    })
}
