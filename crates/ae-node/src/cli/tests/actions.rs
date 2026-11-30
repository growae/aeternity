use super::*;
use ae_types::{Hash256, PeerPublicKey, Unsigned};
static ACTIONS: LazyLock<J> = LazyLock::new(|| {
    serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_interactive_actions.json"
    ))
    .unwrap()
});
fn hash(n: u8) -> [u8; 32] {
    let mut b = [0; 32];
    b[31] = n;
    b
}
fn atom(s: &str) -> J {
    json!(["atom", s])
}
fn binary(b: &[u8]) -> J {
    json!(["binary", hex::encode(b)])
}
fn number(n: u64) -> J {
    json!(["integer", n.to_string()])
}
fn list(v: Vec<J>) -> J {
    json!(["list", v])
}
fn call(name: &str, args: Vec<J>) -> J {
    json!({"function":name,"args":list(args)})
}
fn pool_error(input: &J, field: &str) -> Option<String> {
    match input[field].as_str().unwrap() {
        "not_found" => Some(format::pool_error(format::PoolError::NotFound).into()),
        "accepted" => Some(format::pool_error(format::PoolError::Accepted).into()),
        _ => None,
    }
}
#[test]
fn native_action_arguments_and_all_read_formats_match_declared_service_inputs() {
    let mut matched = 0;
    for row in ACTIONS["rows"].as_array().unwrap() {
        let input = &row["input"];
        let line = input["line"].as_str().unwrap();
        let plan = plan(line).unwrap_or_else(|e| panic!("{line:?}: {e:?}"));
        let n = |key: &str| input[key].as_u64().unwrap();
        let bytes = |key: &str| input[key].as_str().unwrap().as_bytes();
        let mut calls = Vec::new();
        let output = match &plan {
            Plan::Reply(text) => (*text).to_owned(),
            Plan::Exit => {
                assert_eq!(row["result"], json!({"stop":true}));
                assert!(row["calls"].as_array().unwrap().is_empty());
                matched += 1;
                continue;
            }
            Plan::Status => {
                for name in [
                    "top_key_block",
                    "get_genesis_hash",
                    "difficulty",
                    "sync_progress",
                    "get_version",
                    "get_revision",
                ] {
                    calls.push(call(name, vec![]));
                }
                calls.extend([
                    call("count", vec![atom("peers")]),
                    call("size", vec![]),
                    call("peer_pubkey", vec![]),
                    call("top_block", vec![]),
                    call("height", vec![]),
                    call("top_key_block_hash", vec![]),
                    call("count", vec![atom("inbound")]),
                    call("count", vec![atom("outbound")]),
                    call("get_network_id", vec![]),
                ]);
                let difficulty =
                    Unsigned::from_decimal(input["difficulty"].as_str().unwrap()).unwrap();
                format::status(format::Status {
                    genesis: Hash256(hash(1)),
                    key: Hash256(hash(3)),
                    peer: PeerPublicKey(hash(2)),
                    height: n("height"),
                    difficulty: &difficulty,
                    syncing: input["syncing"].as_bool().unwrap(),
                    progress: input["progress"].as_f64().unwrap(),
                    version: bytes("version"),
                    revision: bytes("revision"),
                    network: bytes("network"),
                    peers: input["counts"]["peers"].as_u64().unwrap(),
                    inbound: input["counts"]["inbound"].as_u64().unwrap(),
                    outbound: input["counts"]["outbound"].as_u64().unwrap(),
                    pending: n("active") + n("visited"),
                })
                .unwrap()
            }
            Plan::Peers(selection) => {
                calls.push(match selection {
                    Peers::Connected | Peers::Inbound | Peers::Outbound => call(
                        "connected_peers",
                        vec![atom(match selection {
                            Peers::Inbound => "inbound",
                            Peers::Outbound => "outbound",
                            _ => "all",
                        })],
                    ),
                    Peers::Verified | Peers::Unverified => call(
                        "available_peers",
                        vec![atom(if *selection == Peers::Verified {
                            "verified"
                        } else {
                            "unverified"
                        })],
                    ),
                    Peers::Blocked => call("blocked_peers", vec![]),
                });
                let mode = input["peers"].as_str().unwrap();
                let port = ae_p2p::address::Port::from_decimal(if mode == "raw_port" {
                    "18446744073709551617"
                } else {
                    "3015"
                })
                .unwrap();
                let second = ae_p2p::address::Port::from(1u16);
                let rows = if mode == "empty" {
                    vec![]
                } else {
                    vec![
                        format::Peer {
                            host: if mode == "unicode" {
                                "é.example".as_bytes()
                            } else {
                                b"example.org"
                            },
                            port: if mode == "undefined_port" {
                                None
                            } else {
                                Some(&port)
                            },
                            key: PeerPublicKey(hash(7)),
                        },
                        format::Peer {
                            host: b"127.0.0.1",
                            port: Some(&second),
                            key: PeerPublicKey(hash(8)),
                        },
                    ]
                };
                format::peers(&rows).unwrap()
            }
            Plan::Forks(request) => {
                let top = request.top.map(u64::from).unwrap_or(n("height"));
                if top > n("height") {
                    "Error executing command".into()
                } else {
                    "No forks found\r\n".into()
                }
            }
            Plan::PoolSummary => {
                calls.extend([
                    call("size", vec![]),
                    call("size", vec![atom("visited")]),
                    call("size", vec![atom("not_visited")]),
                ]);
                format::pool_summary(n("active"), n("visited")).unwrap()
            }
            Plan::PoolSize => {
                calls.push(call("size", vec![]));
                format::pool_size(n("active") + n("visited")).unwrap()
            }
            Plan::GasPrice => {
                calls.push(call("minimum_miner_gas_price", vec![]));
                format::gas_price(&Unsigned::from_decimal(input["gas"].as_str().unwrap()).unwrap())
                    .unwrap()
            }
            Plan::Inspect(hash) => {
                calls.push(call("inspect", vec![binary(hash.as_ref())]));
                pool_error(input, "inspect").unwrap_or_else(|| {
                    format::inspection(
                        n("failures"),
                        input["was_visited"].as_bool().unwrap(),
                        &num_bigint::BigInt::from(n("ttl")),
                    )
                    .unwrap()
                })
            }
            Plan::PeerAdd {
                host,
                port,
                key,
                trusted,
            } => {
                let peer = json!([
                    "map",
                    [
                        [
                            atom("host"),
                            list(
                                host.chars()
                                    .map(|c| number(u64::from(u32::from(c))))
                                    .collect()
                            )
                        ],
                        [atom("port"), number(u64::from(*port))],
                        [atom("pubkey"), binary(key.as_ref())]
                    ]
                ]);
                calls.push(if *trusted {
                    call("add_trusted", vec![peer])
                } else {
                    call("add_peers", vec![atom("undefined"), peer])
                });
                plan.success_message().unwrap().into()
            }
            Plan::PeerRemove(key) | Plan::PeerBlock(key) | Plan::PeerUnblock(key) => {
                calls.push(call(
                    match plan {
                        Plan::PeerRemove(_) => "del_peer",
                        Plan::PeerBlock(_) => "block_peer",
                        _ => "unblock_peer",
                    },
                    vec![binary(key.as_ref())],
                ));
                if input["mutation"] == "ok" {
                    plan.success_message().unwrap().into()
                } else {
                    "Error executing command".into()
                }
            }
            Plan::GasSet(price) => {
                let config = json!([
                    "map",
                    [[
                        binary(b"mining"),
                        ["map", [[binary(b"min_miner_gas_price"), number(*price)]]]
                    ]]
                ]);
                calls.push(call(
                    "update_config",
                    vec![config, atom("true"), atom("silent")],
                ));
                plan.success_message().unwrap().into()
            }
            Plan::Delete(hash) => {
                calls.push(call("delete", vec![binary(hash.as_ref())]));
                pool_error(input, "delete")
                    .unwrap_or_else(|| plan.success_message().unwrap().into())
            }
        };
        assert_eq!(json!(calls), row["calls"], "dispatch {line:?}");
        assert_eq!(
            hex::encode(output.as_bytes()),
            row["result"]["output"],
            "output {line:?}"
        );
        assert_eq!(plan.mutates(), plan.success_message().is_some());
        matched += 1;
    }
    assert_eq!(matched, 92);
}
#[test]
fn output_limits_preflight_padding_and_preserve_raw_utf8_bytes() {
    assert_eq!(format::fields(&[]), Err(Error::UnsupportedOutput));
    assert_eq!(
        format::fields(&[("x", format::Value::Binary(&[0xff]))]),
        Err(Error::UnsupportedOutput)
    );
    assert_eq!(
        format::fields(&[("x", format::Value::Float(f64::NAN))]),
        Err(Error::UnsupportedOutput)
    );
    assert_eq!(
        format::fields(&[("x", format::Value::Binary(&vec![0; 8193]))]),
        Err(Error::Limit)
    );
    assert_eq!(format::pool_summary(u64::MAX, 1), Err(Error::Limit));
    let host = vec![b'x'; 8192];
    let rows: Vec<_> = (0..1025)
        .map(|_| format::Peer {
            host: b"a",
            port: None,
            key: PeerPublicKey(hash(7)),
        })
        .collect();
    assert_eq!(format::peers(&rows), Err(Error::Limit));
    let mut rows: Vec<_> = (0..300)
        .map(|_| format::Peer {
            host: b"a",
            port: None,
            key: PeerPublicKey(hash(7)),
        })
        .collect();
    rows[0].host = &host;
    assert_eq!(format::peers(&rows), Err(Error::Limit));
    assert_eq!(
        format::fields(&[("label", format::Value::Binary("é".as_bytes()))]).unwrap(),
        "label : é\r\n"
    );
    assert_eq!(
        plan("admin peers add host"),
        Ok(Plan::Reply("Error executing command"))
    );
    assert_eq!(
        plan("show forks depth"),
        Ok(Plan::Reply("Error executing command"))
    );
    assert_eq!(
        plan("admin peers add trusted invalid"),
        Ok(Plan::Reply("Missing parameter, peer not added"))
    );
}
