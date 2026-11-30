use super::*;
use ae_chain::repository::forks;
#[cfg(unix)]
mod pending;
#[cfg(unix)]
pub(super) use pending::Pending;

pub(super) fn parse(arguments: Vec<String>) -> io::Result<Request> {
    if arguments.len() > 7 || arguments.iter().map(String::len).sum::<usize>() > 128 {
        return Err(invalid("invalid forks command"));
    }
    let mut top = None;
    let mut depth = None;
    let mut timeout = None;
    let mut args = arguments[1..].iter();
    while let Some(flag) = args.next() {
        let slot = match flag.as_str() {
            "--top" => &mut top,
            "--depth" => &mut depth,
            "-t" => &mut timeout,
            _ => return Err(invalid("unsupported forks option")),
        };
        let value = args
            .next()
            .ok_or_else(|| invalid("missing forks option value"))?;
        if value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit()) {
            return Err(invalid("invalid forks option value"));
        }
        let value: u32 = value
            .parse()
            .map_err(|_| invalid("invalid forks option value"))?;
        if slot.replace(value).is_some() {
            return Err(invalid("duplicate forks option"));
        }
    }
    let timeout = timeout.unwrap_or(10_000);
    if timeout > 60_000 {
        return Err(invalid("invalid forks timeout"));
    }
    Ok(Request {
        operation: Operation::Forks(forks::Request {
            top,
            depth: depth.unwrap_or(100),
        }),
        timeout: Duration::from_millis(u64::from(timeout)),
        arguments,
    })
}

#[cfg(unix)]
fn unavailable() -> Response {
    Response::error("Fork analysis unavailable")
}
#[cfg(unix)]
fn limited() -> Response {
    Response::error("Fork analysis limit reached")
}
#[cfg(unix)]
fn render(report: forks::Report) -> Response {
    render_report(report, true)
}
#[cfg(unix)]
fn render_report(report: forks::Report, diagnostic: bool) -> Response {
    use ae_codec::api::{self, ApiType};
    use std::fmt::Write;
    // Fixed-size hashes and bounded integers fit in 512 bytes per fork. Include
    // native diagnostic stdout before the returned report, without ecli UI.
    let Some(bytes) = report
        .forks
        .len()
        .checked_mul(512)
        .and_then(|n| n.checked_add(128))
    else {
        return limited();
    };
    if bytes > RESPONSE_BYTES {
        return limited();
    }
    let mut text = String::with_capacity(bytes);
    if diagnostic {
        writeln!(text, "fork_check({}, {})", report.top, report.depth).unwrap();
    }
    if report.forks.is_empty() {
        text.push_str("No forks found\r\n");
    } else {
        write!(text, "{} fork(s) found: \r\n", report.forks.len()).unwrap();
        for fork in report.forks {
            write!(text, "  Found fork with {} key-blocks and {} micro-blocks ending at: {}\r\n  Last  key-block in fork: {}\r\n  First key-block in fork: {}\r\n", fork.keys, fork.micros, fork.height,
                api::encode(ApiType::KeyBlockHash, fork.last.as_ref()), api::encode(ApiType::KeyBlockHash, fork.first.as_ref())).unwrap();
        }
    }
    Response::ok(text)
}

#[cfg(all(test, unix))]
mod tests;
