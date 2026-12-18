use super::*;
#[cfg(unix)]
mod pending;
#[cfg(unix)]
pub(super) use pending::Pending;
#[cfg(unix)]
mod format;

// The offline and maintenance scripts accept -t for mode switches. Their
// status branches only query the active mode, even with a zero switch timeout.
pub(super) fn mode(
    arguments: Vec<String>,
    expected: crate::configuration::resolution::ApplicationMode,
) -> io::Result<Request> {
    if arguments.len() > 4 || arguments.iter().map(String::len).sum::<usize>() > 64 {
        return Err(invalid("invalid mode status command"));
    }
    let options = match &arguments[1..] {
        [cmd, options @ ..] if cmd == "status" => options,
        [options @ .., cmd] if cmd == "status" => options,
        _ => return Err(invalid("expected mode status")),
    };
    timeout_argument(options, "10000")?;
    Ok(Request {
        operation: Operation::ModeStatus(expected),
        timeout: Duration::from_secs(10),
        arguments,
    })
}

fn timeout_argument<'a>(options: &'a [String], default: &'a str) -> io::Result<&'a str> {
    let value = match options {
        [] => default,
        [flag, value] if flag == "-t" => value.as_str(),
        [flag] if flag.starts_with("-t") => &flag[2..],
        _ => return Err(invalid("unsupported status option")),
    };
    let value = value.strip_prefix('+').unwrap_or(value);
    if value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit()) {
        return Err(invalid("invalid status timeout"));
    }
    Ok(value)
}

pub(super) fn parse(arguments: Vec<String>) -> io::Result<Request> {
    if arguments.len() > 3 || arguments.iter().map(String::len).sum::<usize>() > 64 {
        return Err(invalid("invalid status command"));
    }
    let timeout: u64 = timeout_argument(&arguments[1..], "5000")?
        .parse()
        .map_err(|_| invalid("invalid status timeout"))?;
    if timeout > 60_000 {
        return Err(invalid("invalid status timeout"));
    }
    Ok(Request {
        operation: Operation::Status,
        timeout: Duration::from_millis(timeout),
        arguments,
    })
}
#[cfg(unix)]
fn unavailable() -> Response {
    Response::error("Status not available {error,unavailable}")
}
#[cfg(unix)]
fn limited() -> Response {
    Response::error("Status not available {error,limit}")
}
