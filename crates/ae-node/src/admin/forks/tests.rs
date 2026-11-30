use super::*;

#[test]
fn fork_arguments_default_to_native_uint32_range_and_reject_ambiguous_flags() {
    let parse = |args: &[&str]| Request::parse(args.iter().map(|s| (*s).to_owned()).collect());
    let default = parse(&["forks"]).unwrap();
    assert_eq!(
        default.operation,
        Operation::Forks(forks::Request::default())
    );
    assert_eq!(default.timeout, Duration::from_secs(10));
    let all = parse(&[
        "forks",
        "--depth",
        "4294967295",
        "--top",
        "0",
        "-t",
        "60000",
    ])
    .unwrap();
    assert_eq!(
        all.operation,
        Operation::Forks(forks::Request {
            top: Some(0),
            depth: u32::MAX
        })
    );
    assert!(!all.operation.mutates());
    for args in [
        vec!["forks", "--top", "4294967296"],
        vec!["forks", "--depth", "-1"],
        vec!["forks", "--depth", "0", "--depth", "1"],
        vec!["forks", "--top"],
        vec!["forks", "-t", "60001"],
        vec!["forks", "--depth", "1.0"],
        vec!["forks", "--show", "all"],
    ] {
        assert!(parse(&args).is_err(), "{args:?}");
    }
}
#[test]
fn fork_reports_preserve_native_diagnostic_crlf_and_hash_format() {
    let data: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../ae-chain/tests/fixtures/erlang_admin_forks.json"
    ))
    .unwrap();
    let hash = |v: &serde_json::Value| {
        Hash256(
            hex::decode(v.as_str().unwrap())
                .unwrap()
                .try_into()
                .unwrap(),
        )
    };
    let mut count = 0;
    for row in data["rows"].as_array().unwrap() {
        let Some(expected) = row["result"]["ok"].as_str() else {
            continue;
        };
        let top = row["request"]["top"].as_u64().unwrap_or_else(|| {
            let entry = row["blocks"]
                .as_array()
                .unwrap()
                .iter()
                .find(|b| b["hash"] == row["top"])
                .unwrap();
            ae_chain::block::Block::decode(
                &hex::decode(entry["block"].as_str().unwrap()).unwrap(),
                Default::default(),
            )
            .unwrap()
            .header()
            .common()
            .height
        });
        let depth = row["request"]["depth"].as_u64().unwrap() as u32;
        let forks = row["result"]["forks"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| forks::Fork {
                height: f["height"].as_u64().unwrap(),
                keys: f["keys"].as_u64().unwrap() as usize,
                micros: f["micros"].as_u64().unwrap() as usize,
                first: hash(&f["first"]),
                last: hash(&f["last"]),
            })
            .collect();
        let report = forks::Report {
            revision: 1,
            top,
            depth,
            forks,
        };
        assert_eq!(
            render_report(report.clone(), false),
            Response::ok(expected.to_owned())
        );
        assert_eq!(
            render(report),
            Response::ok(format!("fork_check({top}, {depth})\n{expected}"))
        );
        count += 1;
    }
    assert_eq!(count, 34);
    let large = forks::Report {
        revision: 1,
        top: 3,
        depth: 100,
        forks: vec![
            forks::Fork {
                height: 3,
                keys: 1,
                micros: 0,
                first: Hash256::ZERO,
                last: Hash256::ZERO
            };
            RESPONSE_BYTES / 512 + 1
        ],
    };
    assert_eq!(render(large), limited());
}
