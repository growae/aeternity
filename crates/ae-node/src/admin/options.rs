//! Leaf options from the release admin command tree.
use super::{Duration, invalid, io};

#[derive(Clone, Copy)]
pub(super) enum Syntax {
    Plain,
    Size,
    Push,
    Connected,
    Count,
    Add,
}

pub(super) struct Options<'a> {
    pub value: Option<&'a str>,
    pub show: Option<&'a str>,
    pub flag: bool,
    pub timeout: Duration,
}

fn timeout_digits(raw: &str) -> io::Result<&str> {
    let digits = raw.strip_prefix(['+', '-']).unwrap_or(raw);
    if digits.is_empty()
        || !digits.bytes().all(|b| b.is_ascii_digit())
        || (raw.starts_with('-') && !digits.bytes().all(|b| b == b'0'))
    {
        return Err(invalid("invalid timeout"));
    }
    Ok(digits)
}

// A negative number is a value in arg_parse, even in an option position.
fn negative_number(word: &str) -> bool {
    word.strip_prefix('-').is_some_and(|s| {
        !s.is_empty()
            && (s.bytes().all(|c| c.is_ascii_digit())
                || (s.as_bytes()[0].is_ascii_digit()
                    && s.contains('.')
                    && s.parse::<f64>().is_ok()))
    })
}

impl Syntax {
    pub(super) fn parse(self, words: &[String]) -> io::Result<Options<'_>> {
        // arg_parse installs options only after entering their subcommand.
        let boolean = match self {
            Self::Connected | Self::Count => Some(('c', "--count")),
            Self::Add => Some(('c', "--trusted")),
            Self::Push => Some(('f', "--force")),
            Self::Plain | Self::Size => None,
        };
        let mut args = words.iter().map(String::as_str).peekable();
        let mut pending = None;
        let mut value = None;
        let mut show = None;
        let mut flag = false;
        let mut millis = "10000";
        while let Some(word) = pending.take().or_else(|| args.next()) {
            if !word.starts_with('-') || negative_number(word) {
                if value.replace(word).is_some() {
                    return Err(invalid("unexpected extra admin argument"));
                }
                continue;
            }
            if let Some(tail) = word.strip_prefix("-t") {
                let raw = if tail.is_empty() {
                    args.next().ok_or_else(|| invalid("missing timeout"))?
                } else {
                    tail
                };
                millis = timeout_digits(raw)?;
                continue;
            }
            let (key, inline) = if word.starts_with("--") {
                word.split_once('=')
                    .map_or((word, None), |(k, v)| (k, Some(v)))
            } else {
                (word, None)
            };
            if key == "--show" && matches!(self, Self::Connected | Self::Size) {
                let selection = inline
                    .or_else(|| args.next())
                    .ok_or_else(|| invalid("missing --show value"))?;
                if selection.starts_with('-') && !negative_number(selection) {
                    return Err(invalid("missing --show value"));
                }
                show = Some(selection);
                continue;
            }
            let Some((short, long)) = boolean else {
                return Err(invalid("unsupported admin option"));
            };
            let attached = if key == long {
                inline
            } else if let Some(rest) = word[1..].strip_prefix(short) {
                // A short group expands only when every letter is a known
                // option and only the last option can require a value.
                match rest.trim_start_matches(short) {
                    "" => None,
                    "t" => {
                        flag = true;
                        pending = Some("-t");
                        continue;
                    }
                    _ => Some(rest),
                }
            } else {
                return Err(invalid("unsupported admin option"));
            };
            // A boolean only consumes true/false. A different attached
            // value goes back on the input as a positional word or flag.
            let raw = attached.or_else(|| args.next_if(|s| matches!(*s, "true" | "false")));
            flag = match raw {
                None | Some("true") => true,
                Some("false") => false,
                Some(next) => {
                    pending = Some(next);
                    true
                }
            };
        }
        // Every occurrence is parsed. Only the final value reaches rpc:call,
        // whose finite timeout is an unsigned 32-bit count of milliseconds.
        let millis: u32 = millis
            .parse()
            .map_err(|_| invalid("timeout exceeds RPC limit"))?;
        Ok(Options {
            value,
            show,
            flag,
            timeout: Duration::from_millis(millis.into()),
        })
    }
}
