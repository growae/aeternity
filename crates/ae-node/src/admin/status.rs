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
    if arguments.len() > 64 || arguments.iter().map(String::len).sum::<usize>() > 64 {
        return Err(invalid("invalid mode command"));
    }
    // Both scripts define -t on the parent command. arg_parse validates
    // each occurrence before or after the action, and the last one wins.
    let mut args = arguments[1..].iter().map(String::as_str);
    let mut command = None;
    let mut millis = None;
    while let Some(arg) = args.next() {
        if let Some(attached) = arg.strip_prefix("-t") {
            let raw = if attached.is_empty() {
                args.next().ok_or_else(|| invalid("missing mode timeout"))?
            } else {
                attached
            };
            let digits = raw.strip_prefix(['+', '-']).unwrap_or(raw);
            if digits.is_empty()
                || !digits.bytes().all(|b| b.is_ascii_digit())
                || (raw.starts_with('-') && !digits.bytes().all(|b| b == b'0'))
            {
                return Err(invalid("invalid mode timeout"));
            }
            millis = Some(digits);
        } else if matches!(arg, "on" | "off" | "status") && command.is_none() {
            command = Some(arg);
        } else {
            return Err(invalid("expected mode on, off or status"));
        }
    }
    let cmd = command.ok_or_else(|| invalid("expected mode on, off or status"))?;
    // Send at most one timeout so older listeners see the same request.
    let mut wire = vec![arguments[0].clone(), cmd.to_owned()];
    if let Some(value) = millis {
        wire.push(format!("-t{value}"));
    }
    let millis = millis.unwrap_or("10000");
    let (operation, timeout) = if cmd == "status" {
        (Operation::ModeStatus(expected), Duration::from_secs(10))
    } else {
        let target = match cmd {
            "on" => expected,
            "off" => crate::configuration::resolution::ApplicationMode::Normal,
            _ => return Err(invalid("expected mode on, off or status")),
        };
        let timeout = Duration::from_millis(
            millis
                .parse()
                .map_err(|_| invalid("invalid mode timeout"))?,
        );
        if std::time::Instant::now()
            .checked_add(timeout + Duration::from_secs(10))
            .is_none()
        {
            return Err(invalid("invalid mode timeout"));
        }
        (Operation::Switch(target), timeout)
    };
    Ok(Request {
        operation,
        timeout,
        arguments: wire,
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::application::command::Command;
    use crate::configuration::resolution::ApplicationMode;

    fn parse(args: &[&str]) -> Request {
        let Command::Admin(admin) = Command::parse(args.iter().map(OsString::from)).unwrap() else {
            panic!("release action did not select admin");
        };
        assert_eq!(admin.socket, std::path::Path::new("local.sock"));
        admin.request
    }

    #[test]
    fn release_status_and_modes_use_the_admin_request_path() {
        let status = parse(&["status", "--socket", "local.sock"]);
        assert!(matches!(status.operation, Operation::Status));
        assert_eq!(status.arguments, ["status"]);
        for (cmd, mode) in [
            ("offline", ApplicationMode::Offline),
            ("maintenance", ApplicationMode::Maintenance),
        ] {
            let query = parse(&[cmd, "--socket", "local.sock", "status", "-t-0"]);
            assert!(matches!(query.operation,Operation::ModeStatus(selected) if selected==mode));
            assert_eq!(query.timeout, Duration::from_secs(10));
            assert_eq!(query.arguments, [cmd, "status", "-t0"]);
            let change = parse(&[cmd, "--socket", "local.sock", "-t", "9", "on", "-t+27"]);
            assert!(matches!(change.operation,Operation::Switch(selected) if selected==mode));
            assert_eq!(change.timeout, Duration::from_millis(27));
            assert_eq!(change.arguments, [cmd, "on", "-t27"]);
            let off = parse(&[
                "admin",
                "--socket",
                "local.sock",
                cmd,
                "-t0",
                "off",
                "-t",
                "-0",
            ]);
            assert!(matches!(
                off.operation,
                Operation::Switch(ApplicationMode::Normal)
            ));
            assert_eq!(off.timeout, Duration::ZERO);
            assert_eq!(off.arguments, [cmd, "off", "-t0"]);
        }
    }

    #[test]
    fn release_modes_validate_each_timeout_and_require_one_action() {
        for args in [
            vec!["offline", "--socket", "local.sock", "-t-1", "on", "-t3"],
            vec![
                "maintenance",
                "--socket",
                "local.sock",
                "status",
                "-t0",
                "-tbad",
            ],
            vec!["offline", "--socket", "local.sock", "-t0"],
            vec!["offline", "--socket", "local.sock", "-t", "on"],
            vec!["maintenance", "--socket", "local.sock", "off", "on"],
            vec!["status", "--socket", "local.sock", "on"],
            vec!["offline", "on"],
        ] {
            assert!(
                Command::parse(args.iter().map(OsString::from)).is_err(),
                "{args:?}"
            );
        }
        for which in ["status", "offline", "maintenance"] {
            assert!(matches!(
                Command::parse(["help", which].map(OsString::from)),
                Ok(Command::Help)
            ));
        }
    }
}
