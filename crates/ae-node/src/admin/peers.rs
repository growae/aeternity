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
    if arguments.len() > 12 || serde_json::to_vec(&arguments)?.len() > 32768 {
        return Err(invalid("peer admin request limit reached"));
    }
    let mut positional = Vec::new();
    let mut count = None;
    let mut trusted = None;
    let mut show = None;
    let mut timeout = None;
    let mut args = arguments[1..].iter().peekable();
    let add = arguments.get(1).is_some_and(|s| s == "add");
    while let Some(arg) = args.next() {
        let (name, inline) = arg
            .split_once('=')
            .map_or((arg.as_str(), None), |(k, v)| (k, Some(v)));
        match name {
            "-c" | "--count" | "--trusted" => {
                let explicit = if inline.is_some() {
                    inline
                } else if args
                    .peek()
                    .is_some_and(|s| matches!(s.as_str(), "true" | "false"))
                {
                    args.next().map(String::as_str)
                } else {
                    None
                };
                let value = match explicit {
                    None | Some("true") => true,
                    Some("false") => false,
                    _ => return Err(invalid("invalid peer boolean option")),
                };
                let target = if name == "--trusted" || (name == "-c" && add) {
                    &mut trusted
                } else {
                    &mut count
                };
                if target.replace(value).is_some() {
                    return Err(invalid("duplicate peer boolean option"));
                }
            }
            "--show" => {
                let value = inline
                    .or_else(|| args.next().map(String::as_str))
                    .ok_or_else(|| invalid("missing --show value"))?;
                if show.replace(value).is_some() {
                    return Err(invalid("duplicate --show"));
                }
            }
            s if s == "-t" || (s.starts_with("-t") && s.len() > 2) => {
                if inline.is_some() {
                    return Err(invalid("invalid timeout"));
                }
                let value = if s == "-t" {
                    args.next()
                        .map(String::as_str)
                        .ok_or_else(|| invalid("missing timeout"))?
                } else {
                    &s[2..]
                };
                let value = value.strip_prefix('+').unwrap_or(value);
                if value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit()) {
                    return Err(invalid("invalid timeout"));
                }
                let value: u64 = value.parse().map_err(|_| invalid("invalid timeout"))?;
                if value > 60000 || timeout.replace(value).is_some() {
                    return Err(invalid("invalid or duplicate timeout"));
                }
            }
            _ => positional.push(arg.as_str()),
        }
    }
    let operation = match positional.as_slice() {
        ["list", kind] if trusted.is_none() => {
            let selection = match *kind {
                "connected" => Selection::Connected(match show.unwrap_or("all") {
                    "all" => None,
                    "inbound" => Some(Direction::Inbound),
                    "outbound" => Some(Direction::Outbound),
                    _ => {
                        return Err(invalid(
                            "Not supported option for argument 'show': {all|inbound|outbound}",
                        ));
                    }
                }),
                "verified" if show.is_none() => Selection::Available(Target::Verified),
                "unverified" if show.is_none() => Selection::Available(Target::Unverified),
                "blocked" if show.is_none() => Selection::Blocked,
                _ => return Err(invalid("unsupported peer selection or option")),
            };
            Operation::List {
                selection,
                count: count.unwrap_or(false),
            }
        }
        ["add", address] if show.is_none() && count.is_none() => Operation::Add {
            address: (*address).into(),
            trusted: trusted.unwrap_or(false),
        },
        [command, value] if show.is_none() && count.is_none() && trusted.is_none() => {
            match *command {
                "remove" => Operation::Remove((*value).into()),
                "block" => Operation::Block((*value).into()),
                "unblock" => Operation::Unblock((*value).into()),
                _ => return Err(invalid("unsupported peer command")),
            }
        }
        _ => return Err(invalid("unsupported peer command or option")),
    };
    Ok(Request {
        operation: super::Operation::Peer(operation),
        timeout: Duration::from_millis(timeout.unwrap_or(10000)),
        arguments,
    })
}
