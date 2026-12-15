use std::{
    fs,
    process::{Command, Output},
};
fn command(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_aefate"))
        .args(args)
        .output()
        .unwrap()
}
#[test]
fn standalone_arguments_distinguish_help_and_missing_input() {
    for flag in ["--help", "-h"] {
        let help = command(&[flag]);
        assert!(help.status.success());
        assert!(
            String::from_utf8(help.stdout)
                .unwrap()
                .contains("Usage: aefate")
        );
    }
    for (args, expected) in [
        (vec![], "no input source file"),
        (vec!["code"], "no call"),
        (vec!["code", "f()", "extra"], "too many arguments"),
        (vec!["--unknown"], "unknown option"),
        (
            vec!["--protocol", "4", "--vm", "8", "code", "f()"],
            "unsupported VM version",
        ),
        (
            vec!["--gas", "-1", "code", "f()"],
            "invalid or missing value",
        ),
    ] {
        let result = command(&args);
        assert_eq!(result.status.code(), Some(2));
        assert!(String::from_utf8(result.stderr).unwrap().contains(expected));
    }
}
#[test]
fn standalone_init_keeps_native_protocol_and_vm_gas() {
    // init_allowed from erlang_fate_invocation. The function returns 42.
    let dir = std::env::temp_dir().join(format!("aefate-{}", std::process::id()));
    fs::create_dir(&dir).unwrap();
    let obj = dir.join("init.fate");
    let filename = obj.to_str().unwrap();
    fs::write(
        &obj,
        hex::decode("8cfe44d6441f00370007010354822f00822f00").unwrap(),
    )
    .unwrap();
    let plain = command(&[filename, "init()"]);
    let cases = [
        ("4", "5"),
        ("5", "5"),
        ("5", "7"),
        ("6", "5"),
        ("6", "7"),
        ("6", "8"),
        ("7", "8"),
        ("8", "8"),
    ];
    let outcomes = cases.map(|(protocol, vm)| {
        command(&[
            "-v",
            "--protocol",
            protocol,
            "--vm",
            vm,
            "--gas",
            "10000",
            filename,
            "init()",
        ])
    });
    let invalid = command(&[filename, "init("]);
    fs::write(&obj, []).unwrap();
    let empty = command(&[filename, "init()"]);
    fs::remove_file(obj).unwrap();
    fs::remove_dir(dir).unwrap();
    assert!(plain.status.success(), "{plain:?}");
    assert_eq!(plain.stdout, b"42\n");
    for ((protocol, vm), result) in cases.into_iter().zip(outcomes) {
        assert!(result.status.success(), "{result:?}");
        let gas = if protocol == "4" { 9989 } else { 9986 };
        let text = String::from_utf8(result.stdout).unwrap();
        assert!(
            text.contains(&format!("protocol {protocol}, VM {vm},")),
            "{text}"
        );
        assert!(text.ends_with(&format!("gas left {gas}\n42\n")), "{text}");
    }
    for f in [invalid, empty] {
        assert_eq!(f.status.code(), Some(1));
        assert!(!f.stderr.is_empty());
    }
}
