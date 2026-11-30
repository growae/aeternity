use super::*;

#[test]
fn daemon_arguments_preserve_paths_and_reject_ambiguous_or_unbounded_options() {
    let base = [
        "--execution-profile",
        "profile.json",
        "--control-socket",
        "private/node.sock",
        "--daemon-log",
        "node.log",
    ];
    let arguments = Arguments::parse(base.map(Into::into)).unwrap();
    assert_eq!(arguments.timeout, Duration::from_secs(60));
    assert_eq!(
        arguments.raw,
        [
            "--execution-profile",
            "profile.json",
            "--control-socket",
            "private/node.sock"
        ]
        .map(OsString::from)
    );
    for value in ["0", "1", "60000"] {
        assert!(
            Arguments::parse(
                base.into_iter()
                    .chain(["--startup-timeout", value])
                    .map(Into::into)
            )
            .is_ok()
        );
    }
    for more in [
        vec!["--startup-timeout", "60001"],
        vec!["--startup-timeout", "-1"],
        vec!["--startup-timeout", "1.5"],
        vec!["--startup-timeout", ""],
        vec!["--startup-timeout", "1", "--startup-timeout", "2"],
        vec!["--daemon-log", "again"],
        vec!["--unknown", "x"],
    ] {
        assert!(Arguments::parse(base.into_iter().chain(more).map(Into::into)).is_err());
    }
    for missing in [
        vec!["--execution-profile", "p"],
        vec!["--execution-profile", "p", "--daemon-log", "l"],
        vec!["--execution-profile", "p", "--control-socket", "s"],
    ] {
        assert!(Arguments::parse(missing.into_iter().map(Into::into)).is_err());
    }
    let a = Arguments::parse(
        base.into_iter()
            .chain(["--config", "a ' quoted file.json"])
            .map(Into::into),
    )
    .unwrap();
    assert_eq!(
        a.runtime.config,
        Some(PathBuf::from("a ' quoted file.json"))
    );
    assert_eq!(a.raw.last().unwrap(), "a ' quoted file.json");
    assert!(ChildArguments::parse(["--execution-profile", "p"].map(Into::into)).is_err());
}
