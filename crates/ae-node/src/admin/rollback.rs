use super::*;

// Keep the signed integer parser bounded independently of transaction payloads.
const MAX_OPTIONS: usize = 64 << 10;

pub(super) fn parse(arguments: Vec<String>) -> io::Result<Request> {
    let options = &arguments[1..];
    if serde_json::to_vec(options)?.len() > MAX_OPTIONS {
        return Err(invalid("db_rollback options exceed 64 KiB"));
    }
    let parsed = RollbackArguments::parse(options)?;
    if !parsed.whitelist && parsed.height.is_none() && parsed.hash.is_none() {
        return Err(invalid("Missing rollback target"));
    }
    Ok(Request {
        operation: Operation::Rollback(parsed),
        timeout: Duration::from_secs(3600),
        arguments,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::application::command::Command;

    #[test]
    fn standalone_and_admin_keep_the_same_options_for_the_owner() {
        for prefix in [
            &["db_rollback", "--socket", "test.sock"][..],
            &["admin", "--socket", "test.sock", "db_rollback"],
        ] {
            for tail in [
                &["-h", "0"][..],
                &["-h-5", "--height=18446744073709551616", "-bmh_A"],
                &["-b", "invalid", "--height", "4", "-w"],
                &["-wfalse", "--blockhash="],
                &["-wh", "4"],
            ] {
                let Command::Admin(a) =
                    Command::parse(prefix.iter().chain(tail).map(OsString::from)).unwrap()
                else {
                    panic!("missing admin dispatch")
                };
                assert_eq!(a.socket, PathBuf::from("test.sock"));
                let request = a.request;
                assert_eq!(request.arguments[0], "db_rollback");
                assert_eq!(&request.arguments[1..], tail);
                assert_eq!(
                    request.operation,
                    Operation::Rollback(RollbackArguments::parse(tail).unwrap())
                );
                assert_eq!(
                    Request::parse(request.arguments).unwrap().operation,
                    request.operation
                );
                assert_eq!(request.timeout, Duration::from_secs(3600));
                #[cfg(unix)]
                {
                    assert!(request.operation.mutates());
                    assert_eq!(request.operation.outcome(), "rollback");
                }
            }
        }
    }

    #[test]
    fn a_missing_target_or_malformed_height_never_reaches_the_owner() {
        let parse = |args: &[&str]| Command::parse(args.iter().map(OsString::from));
        for args in [
            &["db_rollback", "-h"][..],
            &["db_rollback", "--socket", "test.sock"],
            &["db_rollback", "--socket", "test.sock", "-h"],
            &["db_rollback", "--socket", "test.sock", "-w", "false"],
            &["db_rollback", "--socket", "test.sock", "-w", "-h", "bad"],
            &["admin", "--socket", "test.sock", "db_rollback", "-n", "x"],
        ] {
            assert!(parse(args).is_err(), "{args:?}");
        }
        for args in [["help", "db_rollback"], ["db_rollback", "--help"]] {
            assert!(matches!(parse(&args), Ok(Command::Help)));
        }
        assert!(
            Request::parse(vec![
                "db_rollback".into(),
                "-h".into(),
                "7".repeat(MAX_OPTIONS)
            ])
            .is_err()
        );
    }
}
