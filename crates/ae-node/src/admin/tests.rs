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
        vec!["tx_pool", "size", "--show", "all", "--show", "visited"],
        vec!["tx_pool", "size", "-t", "1", "-t", "2"],
        vec!["tx_pool", "size", "-t", "-1"],
        vec!["tx_pool", "size", "-t", "60001"],
        vec!["tx_pool", "size", "-t", "18446744073709551616"],
        vec!["tx_pool", "size", "--force"],
        vec!["tx_pool", "inspect", "th_invalid"],
        vec!["tx_pool", "miner_gas_price", "get", "--show", "all"],
        vec!["tx_pool", "miner_gas_price", "set", "999999"],
        vec!["tx_pool", "push", "tx_invalid", "-f", "--force"],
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
