use super::*;

#[test]
fn supervised_child_preserves_aecore_group_boundaries_and_runtime_values() {
    let args = Arguments::parse(
        [
            "-aecore",
            "name_claim_bid_timeout",
            "17",
            "--watchdog-timeout",
            "1000",
            "--execution-profile",
            "profile.json",
            "-aecore",
            "alias",
            "0",
            "ignored",
            "--control-socket",
            "parent/control",
            "-config",
            "release",
            "-aecore",
            "-aehttp",
            "port",
            "0",
            "unmatched",
            "-jobs",
            "-aemon",
            "active",
            "false",
            "-setup",
            "--",
            "--admin-socket",
            "parent/admin",
            "--config",
            "--control-socket",
            "-aecore",
            "second",
            "2",
        ]
        .map(OsString::from),
    )
    .unwrap();
    assert_eq!(args.policy.watchdog, Duration::from_secs(1));
    assert_eq!(
        args.child_args().cloned().collect::<Vec<_>>(),
        [
            "-aecore",
            "name_claim_bid_timeout",
            "17",
            "--execution-profile",
            "profile.json",
            "-aecore",
            "alias",
            "0",
            "ignored",
            "-config",
            "release",
            "-aecore",
            "-aehttp",
            "port",
            "0",
            "unmatched",
            "-jobs",
            "-aemon",
            "active",
            "false",
            "-setup",
            "--config",
            "--control-socket",
            "-aecore",
            "second",
            "2",
        ]
        .map(OsString::from)
    );
}

#[test]
fn supervision_options_are_bounded_and_runtime_arguments_remain_strict() {
    let base = [
        "--execution-profile",
        "profile.json",
        "--control-socket",
        "private/control",
    ];
    let parse = |extra: &[&str]| {
        Arguments::parse(
            base.into_iter()
                .chain(extra.iter().copied())
                .map(Into::into),
        )
    };
    let args = parse(&[]).unwrap();
    assert_eq!(args.policy.limit, 5);
    assert_eq!(args.policy.watchdog, Duration::from_secs(60));
    let args = parse(&[
        "--watchdog-timeout",
        "1000",
        "--restart-limit",
        "0",
        "--restart-backoff",
        "0",
        "--stop-timeout",
        "0",
        "--startup-timeout",
        "0",
    ])
    .unwrap();
    assert_eq!(args.policy.limit, 0);
    assert!(args.policy.startup.is_zero());
    for args in [
        vec!["--watchdog-timeout", "999"],
        vec!["--restart-limit", "101"],
        vec!["--restart-limit", "-1"],
        vec!["--restart-window", "0"],
        vec!["--stop-timeout", "60001"],
        vec!["--restart-backoff", "1.0"],
        vec!["--restart-limit", "1", "--restart-limit", "2"],
        vec!["--unknown", "value"],
        vec!["--control-socket", "other"],
        vec!["--watchdog-timeout"],
    ] {
        assert!(parse(&args).is_err(), "{args:?}");
    }
    assert!(Arguments::parse(["--execution-profile", "p"].map(Into::into)).is_err());
}
#[test]
fn recovery_budget_expires_at_window_boundary_and_zero_disables_recovery() {
    let policy = Policy {
        limit: 2,
        window: Duration::from_secs(10),
        ..Policy::default()
    };
    let mut budget = Budget::new(&policy);
    let now = Instant::now();
    assert!(budget.admit(now));
    assert!(budget.admit(now + Duration::from_secs(1)));
    assert!(!budget.admit(now + Duration::from_millis(9999)));
    assert!(budget.admit(now + Duration::from_secs(10)));
    assert!(!budget.admit(now + Duration::from_millis(10001)));
    assert!(budget.admit(now + Duration::from_secs(11)));
    assert!(!Budget::new(&Policy { limit: 0, ..policy }).admit(now));
}
