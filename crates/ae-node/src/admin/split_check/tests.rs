use super::*;
fn parse_args(args: &[&str]) -> Request {
    Request::parse(args.iter().map(|s| s.to_string()).collect()).unwrap()
}
#[test]
fn split_check_commands_cover_six_exports_without_eager_identifier_decoding() {
    for (command, operation) in [
        ("rewards", Query::Rewards),
        ("run-mainnet", Query::RunMainnet),
        ("run-testnet", Query::RunTestnet),
        ("balance-mainnet", Query::BalanceMainnet),
        ("balance-testnet", Query::BalanceTestnet),
    ] {
        let request = parse_args(&["split-check", command, "-1", "-t", "60000"]);
        assert_eq!(
            request.operation,
            Operation::SplitCheck(diagnostic::Request {
                height: -1,
                operation
            })
        );
        assert_eq!(request.timeout, Duration::from_secs(60));
        assert!(!request.operation.mutates());
    }
    let request = parse_args(&["split-check", "balance", "0", "not-an-id"]);
    assert_eq!(
        request.operation,
        Operation::SplitCheck(diagnostic::Request {
            height: 0,
            operation: Query::Balance("not-an-id".into())
        })
    );
    for args in [
        vec!["split-check", "balance", "0"],
        vec!["split-check", "rewards", "+1"],
        vec!["split-check", "rewards", "1", "-t", "60001"],
        vec!["split-check", "run-mainnet", "1", "extra"],
        vec!["split-check", "rewards", "1", "-t", "1", "-t", "2"],
    ] {
        assert!(Request::parse(args.into_iter().map(str::to_owned).collect()).is_err());
    }
}
#[test]
fn split_check_rendering_keeps_false_distinct_from_failed_queries() {
    assert_eq!(
        render(Ok(Reply::Matches(false))),
        Response::ok("false".into())
    );
    assert_eq!(
        render(Ok(Reply::Amount(109_000_000_000_000_002u64.into()))),
        Response::ok("109000000000000002".into())
    );
    assert_eq!(
        render(Err(Error::MissingSelected(9))),
        Response::error("Split check requires a selected key block at height 9")
    );
    assert!(
        !render(Err(Error::Fraud {
            key: Hash256::ZERO,
            value: Some(true)
        }))
        .success
    );
    assert_eq!(render(Err(Error::ResourceLimit)), limited());
}
