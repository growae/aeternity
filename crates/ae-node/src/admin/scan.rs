use super::*;
use ae_chain::repository::retention::Tree;

pub(super) const TREES: [(&str, Tree); 6] = [
    ("accounts", Tree::Accounts),
    ("calls", Tree::Calls),
    ("contracts", Tree::Contracts),
    ("oracles", Tree::Oracles),
    ("channels", Tree::Channels),
    ("ns", Tree::Names),
];

pub(super) fn parse(arguments: Vec<String>) -> io::Result<Request> {
    let name = match &arguments[1..] {
        [] => "all",
        [flag, value] if flag == "-t" || flag == "--tree" => value.as_str(),
        [arg] if arg.starts_with("--tree=") => &arg["--tree=".len()..],
        _ => return Err(invalid("expected db_safe_access_scan [-t|--tree TREE]")),
    };
    let selection = match name {
        "all" => None,
        _ => Some(
            TREES
                .iter()
                .find(|(n, _)| *n == name)
                .ok_or_else(|| invalid("unknown scan tree"))?
                .1,
        ),
    };
    Ok(Request {
        operation: Operation::Scan(selection),
        timeout: Duration::from_secs(3600),
        arguments,
    })
}

#[test]
fn standalone_scan_and_admin_dispatch_the_same_request() {
    use crate::application::command::Command;
    let parse = |args: &[&str]| Command::parse(args.iter().map(OsString::from));
    for args in [
        [
            "db_safe_access_scan",
            "--socket",
            "scan.sock",
            "-t",
            "contracts",
        ]
        .as_slice(),
        &[
            "admin",
            "--socket",
            "scan.sock",
            "db_safe_access_scan",
            "-t",
            "contracts",
        ],
    ] {
        let Command::Admin(parsed) = parse(args).unwrap() else {
            panic!("expected admin command")
        };
        assert_eq!(parsed.socket, PathBuf::from("scan.sock"));
        assert_eq!(
            parsed.request.arguments,
            ["db_safe_access_scan", "-t", "contracts"]
        );
        assert_eq!(
            parsed.request.operation,
            Operation::Scan(Some(Tree::Contracts))
        );
    }
    assert!(matches!(
        parse(&["db_safe_access_scan", "--help"]),
        Ok(Command::Help)
    ));
    assert!(parse(&["db_safe_access_scan", "--socket"]).is_err());
    assert!(parse(&["db_safe_access_scan", "--socket", "scan.sock", "-t"]).is_err());
}

#[test]
fn accepts_only_one_native_tree_or_all() {
    let parse = |options: &str| {
        Request::parse(
            format!("db_safe_access_scan {options}")
                .split_whitespace()
                .map(String::from)
                .collect(),
        )
        .map(|r| r.operation)
    };
    for arg in ["", "-t all", "--tree all", "--tree=all"] {
        assert_eq!(parse(arg).unwrap(), Operation::Scan(None));
    }
    for (name, tree) in TREES {
        for prefix in ["-t ", "--tree ", "--tree="] {
            assert_eq!(
                parse(&format!("{prefix}{name}")).unwrap(),
                Operation::Scan(Some(tree))
            );
        }
    }
    for arg in [
        "-t",
        "--tree",
        "accounts",
        "-t 1000",
        "--tree=",
        "-t names",
        "-t ns -t ns",
        "-t oracle_cache",
    ] {
        assert!(parse(arg).is_err(), "{arg}");
    }
}
