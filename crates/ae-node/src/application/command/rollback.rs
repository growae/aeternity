// apps/aeutils/priv/db_rollback and the release's arg_parse option grammar.
use num_bigint::BigInt;
use std::io;

mod resolution;
pub use resolution::Resolved;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Arguments {
    pub height: Option<BigInt>,
    pub hash: Option<String>,
    pub whitelist: bool,
}

impl Arguments {
    /// Parse only the user options. Preserve the full map until target selection:
    /// whitelist overrides a raw hash, but cannot mask a malformed integer.
    pub fn parse(argv: &[impl AsRef<str>]) -> io::Result<Self> {
        let mut args = argv.iter().map(AsRef::as_ref);
        let mut next = args.next();
        let mut parsed = Self::default();
        while let Some(word) = next {
            let (flag, attached) = option(word)?;
            let value = attached.or_else(|| args.next());
            match flag {
                Flag::Whitelist => {
                    // A boolean consumes only "true" or "false". Otherwise its
                    // candidate value is the next token, including grouped flags.
                    parsed.whitelist = value != Some("false");
                    if !matches!(value, Some("true" | "false")) {
                        next = value;
                        continue;
                    }
                }
                Flag::Height => {
                    let text = required(value, "height")?;
                    let digits = text.strip_prefix(['+', '-']).unwrap_or(text);
                    let invalid = || invalid_input(format!("invalid argument {text} for: height"));
                    if !decimal(digits) {
                        return Err(invalid());
                    }
                    parsed.height = Some(text.parse().map_err(|_| invalid())?);
                }
                Flag::Hash => parsed.hash = Some(required(value, "hash")?.to_owned()),
            }
            next = args.next();
        }
        Ok(parsed)
    }
}

enum Flag {
    Height,
    Hash,
    Whitelist,
}

fn option(word: &str) -> io::Result<(Flag, Option<&str>)> {
    let unknown = || invalid_input(format!("unrecognised argument: {word}"));
    if let Some(long) = word.strip_prefix("--") {
        let (name, value) = long
            .split_once('=')
            .map_or((long, None), |(k, v)| (k, Some(v)));
        let flag = match name {
            "height" => Flag::Height,
            "blockhash" => Flag::Hash,
            "whitelist" => Flag::Whitelist,
            _ => return Err(unknown()),
        };
        return Ok((flag, value));
    }
    let Some(short) = word.strip_prefix('-') else {
        return Err(unknown());
    };
    let mut chars = short.chars();
    let flag = match chars.next() {
        Some('h') => Flag::Height,
        Some('b') => Flag::Hash,
        Some('w') => {
            // Only w can precede another flag in a short group. Earlier w's
            // store true, leaving the last flag to consume any following value.
            let rest = chars.as_str();
            let value = match rest.trim_start_matches('w') {
                "" => None,
                "h" => Some("-h"),
                "b" => Some("-b"),
                _ => Some(rest),
            };
            return Ok((Flag::Whitelist, value));
        }
        _ => return Err(unknown()),
    };
    let rest = chars.as_str();
    Ok((flag, (!rest.is_empty()).then_some(rest)))
}

fn decimal(text: &str) -> bool {
    !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit())
}

fn required<'a>(value: Option<&'a str>, field: &str) -> io::Result<&'a str> {
    // arg_parse treats dash-prefixed numbers as values before type conversion.
    let is_value = |word: &&str| match word.strip_prefix('-') {
        None => true,
        Some(number) => {
            decimal(number)
                || number.split_once('.').is_some_and(|(whole, fraction)| {
                    decimal(whole)
                        && fraction.as_bytes().first().is_some_and(u8::is_ascii_digit)
                        && number.parse::<f64>().is_ok_and(f64::is_finite)
                })
        }
    };
    value
        .filter(is_value)
        .ok_or_else(|| invalid_input(format!("required argument missing: {field}")))
}

fn invalid_input(message: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn original_option_maps() {
        // Preserve even the false-only map. A usable target is a separate check.
        type Case<'a> = (&'a [&'a str], Option<i128>, Option<&'a str>, bool);
        let cases: &[Case<'_>] = &[
            (&[], None, None, false),
            (&["-h", "0"], Some(0), None, false),
            (&["--height", "42"], Some(42), None, false),
            (&["--height=42"], Some(42), None, false),
            (&["-h42"], Some(42), None, false),
            (&["-h", "-1"], Some(-1), None, false),
            (&["-h", "+42"], Some(42), None, false),
            (&["-h", "0042"], Some(42), None, false),
            (
                &["-h", "18446744073709551616"],
                Some(18446744073709551616),
                None,
                false,
            ),
            (&["--height=-2"], Some(-2), None, false),
            (&["-h-2"], Some(-2), None, false),
            (&["-b", "kh_A"], None, Some("kh_A"), false),
            (&["--blockhash", "mh_B"], None, Some("mh_B"), false),
            (&["--blockhash=mh_B"], None, Some("mh_B"), false),
            (&["-bkh_A"], None, Some("kh_A"), false),
            (&["-b=kh_A"], None, Some("=kh_A"), false),
            (&["--blockhash="], None, Some(""), false),
            (&["-b", "-1"], None, Some("-1"), false),
            (&["-blockhash"], None, Some("lockhash"), false),
            (&["-w"], None, None, true),
            (&["--whitelist"], None, None, true),
            (&["-w", "true"], None, None, true),
            (&["--whitelist", "false"], None, None, false),
            (&["--whitelist=true"], None, None, true),
            (&["--whitelist=false"], None, None, false),
            (&["-wfalse"], None, None, false),
            (&["-wtrue"], None, None, true),
            (&["-h", "5", "--height=2"], Some(2), None, false),
            (&["--blockhash=kh_A", "-bmh_B"], None, Some("mh_B"), false),
            (&["-w", "--whitelist=false"], None, None, false),
            (&["--whitelist=false", "-w"], None, None, true),
            (&["-h2", "-bmh_B"], Some(2), Some("mh_B"), false),
            (
                &["-b", "kh_A", "--height", "2"],
                Some(2),
                Some("kh_A"),
                false,
            ),
            (
                &["-w", "-h", "2", "-b", "bogus"],
                Some(2),
                Some("bogus"),
                true,
            ),
            (
                &["--whitelist=false", "--height", "7", "-b", "kh_A"],
                Some(7),
                Some("kh_A"),
                false,
            ),
            (&["-w", "--blockhash="], None, Some(""), true),
            (&["-wh", "4"], Some(4), None, true),
            (&["-wb", "kh_A"], None, Some("kh_A"), true),
            (&["-ww"], None, None, true),
            (
                &["-w", "false", "-w", "false", "-h", "9"],
                Some(9),
                None,
                false,
            ),
            (&["--blockhash=abc=def"], None, Some("abc=def"), false),
            (&["--height", "-0"], Some(0), None, false),
        ];
        assert_eq!(cases.len(), 42);
        for &(argv, height, hash, whitelist) in cases {
            assert_eq!(
                Arguments::parse(argv).unwrap(),
                Arguments {
                    height: height.map(BigInt::from),
                    hash: hash.map(String::from),
                    whitelist
                },
                "{argv:?}"
            );
        }
    }

    #[test]
    fn original_argument_errors() {
        let cases: &[(&[&str], &str)] = &[
            (&["-h=42"], "invalid argument =42 for: height"),
            (&["-height", "42"], "invalid argument eight for: height"),
            (&["-h"], "required argument missing: height"),
            (&["--height"], "required argument missing: height"),
            (&["--height="], "invalid argument  for: height"),
            (&["-h", "--whitelist"], "required argument missing: height"),
            (&["-h", "abc"], "invalid argument abc for: height"),
            (&["-h", "1.0"], "invalid argument 1.0 for: height"),
            (&["-h", "16#ff"], "invalid argument 16#ff for: height"),
            (&["-h", "42x"], "invalid argument 42x for: height"),
            (&["-b"], "required argument missing: hash"),
            (&["--blockhash"], "required argument missing: hash"),
            (&["-b", "--height", "42"], "required argument missing: hash"),
            (&["-blockhash", "kh_A"], "unrecognised argument: kh_A"),
            (&["-n", "kh_A"], "unrecognised argument: -n"),
            (&["--hash", "kh_A"], "unrecognised argument: --hash"),
            (&["-w=false"], "unrecognised argument: =false"),
            (&["-w", "TRUE"], "unrecognised argument: TRUE"),
            (&["-w", "1"], "unrecognised argument: 1"),
            (&["-w", "yes"], "unrecognised argument: yes"),
            (&["--whitelist="], "unrecognised argument: "),
            (&["-whitelist"], "unrecognised argument: hitelist"),
            (&["-whitelist", "true"], "unrecognised argument: hitelist"),
            (&["-w", "-h", "bad"], "invalid argument bad for: height"),
            (&["-w", "-h"], "required argument missing: height"),
            (&["-wh4"], "unrecognised argument: h4"),
            (&["-hw", "4"], "invalid argument w for: height"),
            (&["help"], "unrecognised argument: help"),
            (&["--help"], "unrecognised argument: --help"),
            (&["--"], "unrecognised argument: --"),
            (&["42"], "unrecognised argument: 42"),
            (
                &["db_rollback", "-h", "4"],
                "unrecognised argument: db_rollback",
            ),
            (&["-t", "1000"], "unrecognised argument: -t"),
            (&["--height", "2", "--", "-w"], "unrecognised argument: --"),
            (&["-h", " 5"], "invalid argument  5 for: height"),
        ];
        assert_eq!(cases.len(), 35);
        for &(argv, expected) in cases {
            let error = Arguments::parse(argv).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput, "{argv:?}");
            assert_eq!(error.to_string(), expected, "{argv:?}");
        }
    }

    #[test]
    fn signed_heights_and_raw_hash_survive_until_selection() {
        let height = "-340282366920938463463374607431768211457";
        let argv = ["-b", "invalid", "--height", height, "-w"].map(String::from);
        let parsed = Arguments::parse(&argv).unwrap();
        assert_eq!(parsed.height.unwrap().to_string(), height);
        assert_eq!(parsed.hash.as_deref(), Some("invalid"));
        assert!(parsed.whitelist);
        assert!(Arguments::parse(&["--height=1_000", "-w"]).is_err());
    }
}
