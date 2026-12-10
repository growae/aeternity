use super::*;
use crate::operational_log::ConsoleFilter;

pub(super) fn parse(arguments: Vec<String>) -> io::Result<Request> {
    let (selector, options) = match arguments.as_slice() {
        [_, command, selector, options @ ..] if command == "console" && selector.len() <= 8192 => {
            (selector, options)
        }
        _ => return Err(invalid("logging requires console SELECTOR")),
    };
    let filter =
        ConsoleFilter::parse(selector).ok_or_else(|| invalid("invalid console selector"))?;
    let timeout = match options {
        [] => 10_000,
        [flag, value]
            if flag == "-t"
                && !value.is_empty()
                && value.len() <= 5
                && value.bytes().all(|b| b.is_ascii_digit()) =>
        {
            value
                .parse::<u64>()
                .ok()
                .filter(|value| *value <= 60_000)
                .ok_or_else(|| invalid("logging timeout out of range"))?
        }
        _ => return Err(invalid("invalid logging command option")),
    };
    Ok(Request {
        operation: Operation::Console(filter),
        timeout: Duration::from_millis(timeout),
        arguments,
    })
}

#[cfg(unix)]
pub(super) fn submit(
    logging: Option<&crate::operational_log::Handle>,
    filter: ConsoleFilter,
) -> Result<Pending, Response> {
    let previous = logging
        .ok_or_else(|| Response::error("Console logging unavailable"))?
        .set_console_log_filter(filter)
        .map_err(|_| Response::error("Console logging unavailable"))?;
    Ok(Pending::Reply(Response::ok(format!(
        "{}\n",
        previous.name()
    ))))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn console_command_dispatch_preserves_selectors_and_timeout() {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/erlang_console_filter.json"
        ))
        .unwrap();
        for case in fixture["cases"].as_array().unwrap() {
            let selector = case["selector"].as_str().unwrap();
            for timeout in [None, Some("0"), Some("60000")] {
                let mut args = [
                    "admin",
                    "--socket",
                    "unused.sock",
                    "logging",
                    "console",
                    selector,
                ]
                .map(OsString::from)
                .to_vec();
                if let Some(value) = timeout {
                    args.extend(["-t", value].map(OsString::from));
                }
                let crate::application::command::Command::Admin(arguments) =
                    crate::application::command::Command::parse(args).unwrap()
                else {
                    panic!("admin command");
                };
                assert_eq!(
                    arguments.request.operation,
                    Operation::Console(ConsoleFilter::parse(selector).unwrap())
                );
                assert_eq!(
                    arguments.request.timeout,
                    Duration::from_millis(timeout.unwrap_or("10000").parse().unwrap())
                );
                #[cfg(unix)]
                assert!(arguments.request.operation.mutates());
            }
        }
        for args in [
            vec!["logging"],
            vec!["logging", "console"],
            vec!["logging", "file", "info"],
            vec!["logging", "console", "warning "],
            vec!["logging", "console", "=unknown"],
            vec!["logging", "console", "info", "-t"],
            vec!["logging", "console", "info", "-t", "60001"],
            vec!["logging", "console", "info", "-t", "-1"],
            vec!["logging", "console", "info", "-t", "1", "-t", "2"],
        ] {
            assert!(Request::parse(args.into_iter().map(String::from).collect()).is_err());
        }
    }
}
