use super::*;

// aeu_ext_scripts delegates db_migrate's boolean argument to arg_parse.
pub(super) fn parse(arguments: Vec<String>) -> io::Result<Request> {
    if serde_json::to_vec(&arguments)?.len() > 64 << 10 {
        return Err(invalid("db_migrate options exceed 64 KiB"));
    }
    let mut args = arguments.iter().skip(1).map(String::as_str).peekable();
    let mut silent = false;
    // A boolean consumes only true/false. arg_parse puts any other attached
    // value back on its input, where it may itself be an option.
    let mut pending = None;
    while let Some(word) = pending.take().or_else(|| args.next()) {
        let suffix = if word == "--silent" {
            None
        } else if let Some(value) = word.strip_prefix("--silent=") {
            Some(value)
        } else if let Some(rest) = word.strip_prefix("-s") {
            // Expand -ss... only if every character is a short flag.
            (!rest.bytes().all(|b| b == b's')).then_some(rest)
        } else {
            return Err(invalid("unrecognised db_migrate argument"));
        };
        let value = suffix.or_else(|| args.next_if(|s| matches!(*s, "true" | "false")));
        silent = match value {
            None | Some("true") => true,
            Some("false") => false,
            Some(next) => {
                pending = Some(next);
                true
            }
        };
    }
    Ok(Request {
        operation: Operation::Migrate { silent },
        timeout: Duration::from_secs(3600),
        arguments,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn migration_options_match_the_release_boolean_parser() {
        let cases: &[(&[&str], Option<bool>)] = &[
            (&[], Some(false)),
            (&["-s"], Some(true)),
            (&["--silent"], Some(true)),
            (&["-ss"], Some(true)),
            (&["-sfalse"], Some(false)),
            (&["-strue"], Some(true)),
            (&["-s", "false"], Some(false)),
            (&["-s", "true"], Some(true)),
            (&["--silent=false"], Some(false)),
            (&["--silent=true"], Some(true)),
            (&["--silent", "false"], Some(false)),
            (&["--silent", "true"], Some(true)),
            (&["-s", "--silent=false"], Some(false)),
            (&["--silent=bad"], None),
            (&["-s", "junk"], None),
            (&["-s0"], None),
            (&["-s=1"], None),
            (&["--bad"], None),
            (&["--silent="], None),
            (&["-ssfalse"], None),
            (&["-s-foo"], None),
            (&["--silent=-s"], Some(true)),
            (&["--silent", "--silent"], Some(true)),
            (&["-s-s"], Some(true)),
            (&["-ss", "false"], Some(false)),
        ];
        for &(args, expected) in cases {
            let words = std::iter::once("db_migrate")
                .chain(args.iter().copied())
                .map(str::to_owned)
                .collect();
            let actual = Request::parse(words).ok().map(|request| {
                assert_eq!(request.timeout, Duration::from_secs(3600));
                let Operation::Migrate { silent } = request.operation else {
                    panic!("unexpected operation");
                };
                silent
            });
            assert_eq!(actual, expected, "{args:?}");
        }
    }
}
