use super::*;
#[cfg(unix)]
mod pending;
#[cfg(unix)]
pub(super) use pending::Pending;
#[cfg(unix)]
mod format;

pub(super) fn parse(arguments: Vec<String>) -> io::Result<Request> {
    if arguments.len() > 3 || arguments.iter().map(String::len).sum::<usize>() > 64 {
        return Err(invalid("invalid status command"));
    }
    let value = match &arguments[1..] {
        [] => "5000",
        [flag, value] if flag == "-t" => value.as_str(),
        [flag] if flag.starts_with("-t") => &flag[2..],
        _ => return Err(invalid("unsupported status option")),
    };
    let value = value.strip_prefix('+').unwrap_or(value);
    if value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit()) {
        return Err(invalid("invalid status timeout"));
    }
    let timeout: u64 = value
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
