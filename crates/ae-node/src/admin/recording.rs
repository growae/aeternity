use super::*;
use ae_channels::diagnostics::recording::Limits;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Operation {
    Start(Limits),
    Status,
    Marker(String),
    Stop,
    Save(PathBuf),
    Clear,
}
impl Operation {
    #[cfg(unix)]
    pub fn mutates(&self) -> bool {
        !matches!(self, Self::Status)
    }
}
fn number(text: &str) -> io::Result<usize> {
    if text.is_empty() || text.len() > 10 || !text.bytes().all(|b| b.is_ascii_digit()) {
        return Err(invalid("invalid channel trace limit"));
    }
    text.parse()
        .map_err(|_| invalid("invalid channel trace limit"))
}
pub(super) fn parse(arguments: Vec<String>) -> io::Result<Request> {
    if arguments.len() > 11 || arguments.iter().any(|s| s.len() > 8192) {
        return Err(invalid("channel trace command limit"));
    }
    let mut args = arguments.iter().map(String::as_str).collect::<Vec<_>>();
    let timeout = if args.len() >= 4 && args[args.len() - 2] == "-t" {
        let n = number(args.pop().unwrap())?;
        args.pop();
        if n > 60_000 {
            return Err(invalid("invalid channel trace timeout"));
        }
        n as u64
    } else {
        10_000
    };
    let operation = match args.as_slice() {
        ["channels", "trace", "status"] => Operation::Status,
        ["channels", "trace", "stop"] => Operation::Stop,
        ["channels", "trace", "clear"] => Operation::Clear,
        ["channels", "trace", "marker", text] => Operation::Marker((*text).into()),
        ["channels", "trace", "save", path] if !path.is_empty() && path.len() <= 4096 => {
            Operation::Save((*path).into())
        }
        ["channels", "trace", "start", options @ ..] => {
            let mut limits = Limits::default();
            let mut seen = [false; 3];
            let mut pairs = options.chunks_exact(2);
            for pair in &mut pairs {
                let index = match pair[0] {
                    "--records" => 0,
                    "--bytes" => 1,
                    "--event-bytes" => 2,
                    _ => return Err(invalid("unknown channel trace limit")),
                };
                if std::mem::replace(&mut seen[index], true) {
                    return Err(invalid("duplicate channel trace limit"));
                }
                let n = number(pair[1])?;
                match index {
                    0 => limits.records = n,
                    1 => limits.retained_bytes = n,
                    _ => limits.event_bytes = n,
                }
            }
            if !pairs.remainder().is_empty() {
                return Err(invalid("missing channel trace limit"));
            }
            Operation::Start(limits)
        }
        _ => return Err(invalid("invalid channel trace command")),
    };
    Ok(Request {
        operation: super::Operation::Recording(operation),
        timeout: Duration::from_millis(timeout),
        arguments,
    })
}
#[cfg(unix)]
pub(super) fn submit(
    parent: &crate::runtime::Handle,
    operation: Operation,
) -> Result<Pending, Response> {
    let control = parent.information.channel_services.recording();
    let result = match operation {
        Operation::Start(limits) => control.start(limits),
        Operation::Status => Ok(control.status()),
        Operation::Marker(text) => control.marker(&text),
        Operation::Stop => control.stop(),
        Operation::Clear => control.clear(),
        Operation::Save(path) => control.save(&path),
    };
    result
        .map(|value| Pending::Reply(Response::ok(format!("{value}\n"))))
        .map_err(|e| Response::error(&format!("Channel trace command failed: {e:?}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn channel_trace_commands_preserve_limits_paths_markers_and_zero_timeout() {
        for (args, expected) in [
            (vec!["start"], Operation::Start(Limits::default())),
            (
                vec![
                    "start",
                    "--bytes",
                    "8192",
                    "--records",
                    "2",
                    "--event-bytes",
                    "256",
                ],
                Operation::Start(Limits {
                    records: 2,
                    retained_bytes: 8192,
                    event_bytes: 256,
                }),
            ),
            (vec!["status"], Operation::Status),
            (vec!["stop"], Operation::Stop),
            (vec!["clear"], Operation::Clear),
            (
                vec!["marker", "one two\nthree"],
                Operation::Marker("one two\nthree".into()),
            ),
            (
                vec!["save", "a path/trace.ndjson"],
                Operation::Save("a path/trace.ndjson".into()),
            ),
        ] {
            let args = [vec!["channels", "trace"], args, vec!["-t", "0"]].concat();
            let request = Request::parse(args.into_iter().map(str::to_owned).collect()).unwrap();
            assert_eq!(
                request.operation,
                super::super::Operation::Recording(expected)
            );
            assert!(request.timeout.is_zero());
        }
        for args in [
            vec!["start", "--records", "2", "--records", "3"],
            vec!["start", "--records"],
            vec!["save", ""],
            vec!["status", "-t", "60001"],
            vec!["marker"],
        ] {
            let args = [vec!["channels", "trace"], args].concat();
            assert!(Request::parse(args.into_iter().map(str::to_owned).collect()).is_err());
        }
    }
}
