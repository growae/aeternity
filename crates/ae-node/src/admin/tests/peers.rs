use super::*;
use crate::admin::peers::{self as peer_admin, Decoded};
use ae_p2p::{
    address::{Address, Port},
    registry::{Command, admin::Snapshot},
};

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_admin_peers.json"
    ))
    .unwrap()
}
fn address(v: &Value) -> Address {
    Address {
        id: ae_types::PeerPublicKey(
            hex::decode(v["id"].as_str().unwrap())
                .unwrap()
                .try_into()
                .unwrap(),
        ),
        host: hex::decode(v["host"].as_str().unwrap()).unwrap(),
        port: v["port"].as_str().map(|p| Port::from_decimal(p).unwrap()),
    }
}
#[test]
fn native_peer_parser_dispatch_addresses_and_list_output_match() {
    let fixture = fixture();
    for row in fixture["cases"].as_array().unwrap() {
        let args = row["arguments"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| s.as_str().unwrap().into())
            .collect();
        let parsed = Request::parse(args);
        if row["parsed"] == false || row["options"]["show"] == "wrong" {
            assert!(parsed.is_err(), "{row}");
            continue;
        }
        let parsed = parsed.unwrap();
        assert_eq!(
            parsed.timeout.as_millis(),
            row["options"]["timeout"].as_u64().unwrap() as u128
        );
        let Operation::Peer(operation) = parsed.operation else {
            panic!()
        };
        let decoded = peer_admin::decode(operation.clone());
        if row["error"] == "decode" {
            assert_eq!(decoded.err().unwrap().text, row["stderr"].as_str().unwrap());
            continue;
        }
        if row["error"] == "handler" {
            assert!(decoded.is_err());
            continue;
        }
        if matches!(operation, peer_admin::Operation::Add { .. })
            && row["rpc"]["args"]
                .as_array()
                .unwrap()
                .iter()
                .any(|a| a["port"].is_null() && a.is_object() || a["port"] == "65536")
        {
            assert_eq!(
                decoded.err().unwrap().text,
                "Peer endpoint requires an IPv4-compatible host and port 1..65535\n"
            );
            continue;
        }
        let decoded = decoded.unwrap_or_else(|e| panic!("{}: {row}", e.text));
        match decoded {
            Decoded::List { selection, count } => {
                use ae_p2p::{
                    discovery::Target,
                    registry::{Direction, admin::Selection},
                };
                let (function, args) = match selection {
                    Selection::Connected(direction) | Selection::ConnectedWithKeys(direction) => (
                        "connected_peers",
                        serde_json::json!([match direction {
                            None => "all",
                            Some(Direction::Inbound) => "inbound",
                            Some(Direction::Outbound) => "outbound",
                        }]),
                    ),
                    Selection::Available(target) => (
                        "available_peers",
                        serde_json::json!([match target {
                            Target::Verified => "verified",
                            Target::Unverified => "unverified",
                            Target::Both => panic!(),
                        }]),
                    ),
                    Selection::Blocked => ("blocked_peers", serde_json::json!([])),
                };
                assert_eq!(row["rpc"]["function"], function);
                assert_eq!(row["rpc"]["args"], args);
                assert_eq!(count, row["options"]["count"].as_bool().unwrap());
                let infos: Vec<_> = row["peers"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|id| {
                        address(&fixture["assets"]["peers"][id.as_u64().unwrap() as usize - 1])
                    })
                    .collect();
                let snapshot = if count {
                    Snapshot::Count(infos.len())
                } else {
                    Snapshot::Peers(infos)
                };
                let rendered = peer_admin::format(selection, &snapshot).unwrap();
                assert!(rendered.success);
                assert_eq!(rendered.text, row["stdout"].as_str().unwrap(), "{row}");
            }
            Decoded::Command(command) => {
                let rpc = &row["rpc"];
                let args = rpc["args"].as_array().unwrap();
                match command {
                    Command::Resolve {
                        peer,
                        source,
                        trusted,
                    } => {
                        assert_eq!(
                            rpc["function"],
                            if trusted { "add_trusted" } else { "add_peers" }
                        );
                        assert_eq!(trusted, row["options"]["trusted"].as_bool().unwrap());
                        assert!(source.is_none());
                        assert_eq!(peer, address(args.last().unwrap()).registry_info().unwrap());
                    }
                    Command::BlockAddress(p) => {
                        assert_eq!(rpc["function"], "block_peer");
                        assert_eq!(p, address(&args[0]));
                    }
                    Command::Delete(id) | Command::Unblock(id) => assert_eq!(
                        hex::encode(id.as_bytes()),
                        args[0]["binary"].as_str().unwrap()
                    ),
                    _ => panic!(),
                }
                assert_eq!(row["stdout"], "Ok.\n");
            }
        }
    }
}
#[test]
fn peer_arguments_and_output_have_explicit_resource_and_representation_limits() {
    use ae_p2p::registry::admin::Selection;
    for args in [
        vec!["peers", "list", "connected", "--count", "--count=invalid"],
        vec!["peers", "add", "ADDR", "--count"],
        vec!["peers", "block", "ADDR", "-c"],
        vec!["peers", "list", "blocked", "-t", "4294967296"],
        vec!["peers", "list", "blocked", "-t", "18446744073709551616"],
    ] {
        assert!(Request::parse(args.into_iter().map(str::to_owned).collect()).is_err());
    }
    assert!(Request::parse(vec!["peers".into(), "block".into(), "a".repeat(32768)]).is_err());
    assert!(
        peer_admin::decode(peer_admin::Operation::Remove(format!(
            "pp_{}",
            "1".repeat(100000)
        )))
        .is_err()
    );
    let mut p = address(&fixture()["assets"]["peers"][0]);
    p.port = None;
    assert_eq!(
        peer_admin::format(Selection::Blocked, &Snapshot::Peers(vec![p.clone()]))
            .unwrap_err()
            .text,
        "Peer address has no printable port\n"
    );
    assert_eq!(
        peer_admin::format(Selection::Blocked, &Snapshot::Count(1))
            .unwrap()
            .text,
        "1\n"
    );
    p.port = Some(3015u16.into());
    p.host = vec![255];
    assert_eq!(
        peer_admin::format(Selection::Blocked, &Snapshot::Peers(vec![p.clone()]))
            .unwrap_err()
            .text,
        "Peer address output requires UTF-8\n"
    );
    p.host = vec![b'a'; 65536];
    assert!(peer_admin::format(Selection::Blocked, &Snapshot::Peers(vec![p; 33])).is_err());
}
