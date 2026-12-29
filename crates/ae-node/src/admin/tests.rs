use super::*;
use ae_codec::api::{self, ApiType};
use serde_json::Value;

#[path = "tests/gas_price.rs"]
mod gas_price;
#[path = "tests/mutations.rs"]
mod mutations;
#[path = "tests/peers.rs"]
mod peers;

#[test]
fn operator_read_output_matches_original_erlang_handlers() {
    let fixture: Value =
        serde_json::from_str(include_str!("../../tests/fixtures/erlang_admin_reads.json")).unwrap();
    for row in fixture["cases"].as_array().unwrap() {
        let arguments = row["arguments"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| {
                let s = s.as_str().unwrap();
                if s == "HASH" {
                    api::encode(ApiType::TxHash, &[0; 32])
                } else {
                    s.into()
                }
            })
            .collect();
        let request = Request::parse(arguments).unwrap();
        let input = &row["input"];
        let response = match request.operation {
            Operation::Size(show) => Response::size(
                input["active"].as_u64().unwrap() as usize,
                input["visited"].as_u64().unwrap() as usize,
                show,
            ),
            Operation::Inspect(_) => match input["error"].as_str() {
                Some(error) => {
                    Response::failure(worker::Error::Service(Failure::Policy(match error {
                        "not_found" => ae_mempool::pool::Error::NotFound,
                        "already_accepted" => ae_mempool::pool::Error::AlreadyAccepted,
                        _ => panic!("unexpected native error"),
                    })))
                }
                None => Response::inspection(ae_mempool::pool::Inspection {
                    failures: input["failures"].as_u64().unwrap(),
                    visited: input["visited"].as_bool().unwrap(),
                    expires: input["ttl"].as_str().unwrap().parse().unwrap(),
                }),
            },
            Operation::MinerGasPrice => Response::gas(
                &ae_types::Unsigned::from_decimal(input["gas"].as_str().unwrap()).unwrap(),
            ),
            _ => panic!("unexpected read fixture command"),
        };
        assert_eq!(
            u8::from(!response.success),
            row["exit_code"].as_u64().unwrap() as u8,
            "{}",
            row["name"]
        );
        assert_eq!(
            response.text,
            row[if response.success { "stdout" } else { "stderr" }]
                .as_str()
                .unwrap(),
            "{}",
            row["name"]
        );
        assert_eq!(row[if response.success { "stderr" } else { "stdout" }], "");
    }
}

#[test]
fn admin_parser_rejects_ambiguous_unbounded_and_unsupported_requests_before_io() {
    for args in [
        vec![],
        vec!["tx_pool"],
        vec!["tx_pool", "size", "--show", "other"],
        vec!["tx_pool", "size", "--show", "all", "--show", "other"],
        vec!["tx_pool", "size", "-t", "1", "-t", "bad"],
        vec!["tx_pool", "size", "-t", "-1"],
        vec!["tx_pool", "size", "-t", "4294967296"],
        vec!["tx_pool", "size", "-t", "18446744073709551616"],
        vec!["tx_pool", "size", "--force"],
        vec!["tx_pool", "inspect", "th_invalid"],
        vec!["tx_pool", "miner_gas_price", "get", "--show", "all"],
        vec!["tx_pool", "miner_gas_price", "set", "999999"],
        vec!["tx_pool", "push", "tx_invalid", "-f", "--force=bad"],
        vec!["tx_pool", "push", "tx_invalid", "--force=other"],
        vec!["tx_pool", "push", "tx_invalid", "--show", "all"],
        vec!["peers", "list", "unsupported"],
    ] {
        assert!(
            Request::parse(args.iter().map(|s| (*s).into()).collect()).is_err(),
            "{args:?}"
        );
    }
    let wrong = api::encode(ApiType::KeyBlockHash, &[0; 32]);
    assert!(Request::parse(vec!["tx_pool".into(), "inspect".into(), wrong]).is_err());
    assert!(
        Request::parse(vec![
            "tx_pool".into(),
            "inspect".into(),
            "x".repeat(FRAME_BYTES)
        ])
        .is_err()
    );
    for milliseconds in [0, 10_000, 60_000] {
        let request = Request::parse(vec![
            "tx_pool".into(),
            "size".into(),
            "-t".into(),
            milliseconds.to_string(),
        ])
        .unwrap();
        assert_eq!(request.timeout, Duration::from_millis(milliseconds));
    }
    use crate::application::command::Command;
    assert!(matches!(
        Command::parse(["admin", "--help"].map(OsString::from)).unwrap(),
        Command::Help
    ));
    assert!(matches!(
        Command::parse(
            ["admin", "--socket", "missing.sock", "tx_pool", "size"].map(OsString::from)
        )
        .unwrap(),
        Command::Admin(_)
    ));
    assert!(
        Command::parse(
            [
                "import",
                "--admin-socket",
                "missing.sock",
                "--execution-profile",
                "missing"
            ]
            .map(OsString::from)
        )
        .is_err()
    );
}

#[test]
fn pool_and_peer_options_match_the_active_release_subcommand() {
    let parse = |s: &str| Request::parse(s.split_whitespace().map(str::to_owned).collect());
    for (line, expected_ms, expected) in [
        (
            "tx_pool size --show=all --show visited -t1 -t+002",
            2,
            Operation::Size(Selection::Visited),
        ),
        (
            "tx_pool size --show=other -t-00 --show=not_visited",
            0,
            Operation::Size(Selection::NotVisited),
        ),
        (
            "tx_pool push tx_A -ff",
            10000,
            Operation::Push {
                encoded: "tx_A".into(),
                force: true,
            },
        ),
        (
            "tx_pool push -f -ffalse tx_A",
            10000,
            Operation::Push {
                encoded: "tx_A".into(),
                force: false,
            },
        ),
        (
            "tx_pool push -fft 60001 tx_A",
            60001,
            Operation::Push {
                encoded: "tx_A".into(),
                force: true,
            },
        ),
        (
            "tx_pool push --force=tx_A -t0 -t 10",
            10,
            Operation::Push {
                encoded: "tx_A".into(),
                force: true,
            },
        ),
        (
            "tx_pool push tx_A -f--force=false",
            10000,
            Operation::Push {
                encoded: "tx_A".into(),
                force: false,
            },
        ),
        (
            "tx_pool miner_gas_price get -t4294967295",
            u32::MAX as u64,
            Operation::MinerGasPrice,
        ),
        (
            "tx_pool miner_gas_price get -t4294967296 -t3",
            3,
            Operation::MinerGasPrice,
        ),
        (
            "peers add -ct 60001 addr --trusted=false",
            60001,
            Operation::Peer(super::peers::Operation::Add {
                address: "addr".into(),
                trusted: false,
            }),
        ),
        (
            "peers list blocked -cc -t 0",
            0,
            Operation::Peer(super::peers::Operation::List {
                selection: ae_p2p::registry::admin::Selection::Blocked,
                count: true,
            }),
        ),
        (
            "peers list connected --count --show=all --show outbound -cfalse",
            10000,
            Operation::Peer(super::peers::Operation::List {
                selection: ae_p2p::registry::admin::Selection::Connected(Some(
                    ae_p2p::registry::Direction::Outbound,
                )),
                count: false,
            }),
        ),
    ] {
        let request = parse(line).unwrap();
        assert_eq!(request.operation, expected, "{line}");
        assert_eq!(
            request.timeout,
            Duration::from_millis(expected_ms),
            "{line}"
        );
        let again = Request::parse(request.arguments).unwrap();
        assert_eq!(again.operation, expected, "{line}");
        assert_eq!(again.timeout, request.timeout, "{line}");
    }
    for line in [
        "tx_pool -t1 size",
        "tx_pool miner_gas_price -t3 get",
        "tx_pool push tx_A -ft22",
        "tx_pool push tx_A -fft",
        "tx_pool size --show -t3 --show all",
        "tx_pool size -t-1 -t1",
        "tx_pool size -t2 -t4294967296",
        "tx_pool size -t1_000",
        "peers list --count connected",
        "peers list connected -c=true",
        "peers list unverified --show=all",
        "peers add addr --count",
        "peers block addr -c",
    ] {
        assert!(parse(line).is_err(), "{line}");
    }
}
