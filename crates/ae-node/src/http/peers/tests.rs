use super::*;
use ae_p2p::address::Port;
use ae_types::PeerPublicKey;

fn core() -> Value {
    serde_json::from_str(include_str!(
        "../../../../ae-p2p/tests/fixtures/erlang_peer_http_selection.json"
    ))
    .unwrap()
}
fn http() -> Value {
    fn unpack(v: &Value, pool: &Value) -> Value {
        match v {
            Value::Object(m) if m.len() == 1 && m.contains_key("$ref") => {
                unpack(&pool[m["$ref"].as_u64().unwrap() as usize], pool)
            }
            Value::Object(m) => m
                .iter()
                .map(|(k, v)| (k.clone(), unpack(v, pool)))
                .collect(),
            Value::Array(a) => a.iter().map(|v| unpack(v, pool)).collect(),
            _ => v.clone(),
        }
    }
    let f: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_http_peers.json"
    ))
    .unwrap();
    unpack(&f["root"], &f["values"])
}
fn key(s: &Value) -> PeerPublicKey {
    PeerPublicKey(
        hex::decode(s.as_str().unwrap())
            .unwrap()
            .try_into()
            .unwrap(),
    )
}
fn snapshot(v: &Value) -> Snapshot {
    let peers = v["peers"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| Address {
            id: key(&p["id"]),
            host: hex::decode(p["host"].as_str().unwrap()).unwrap(),
            port: p["port"].as_str().map(|s| Port::from_decimal(s).unwrap()),
        })
        .collect();
    if let Some(keys) = v["keys"].as_array() {
        Snapshot::Connected {
            keys: keys.iter().map(key).collect(),
            peers,
        }
    } else {
        Snapshot::Peers(peers)
    }
}
async fn replay(input: &Value, expected: &Value) -> (Response, Vec<usize>) {
    let updates = std::sync::Arc::new(tokio::sync::Semaphore::new(1));
    let held =
        (input["failure"] == "overload").then(|| updates.clone().try_acquire_owned().unwrap());
    let mut reads = vec![];
    let response = match internal::admit(input["failure"] != "unstable", updates.clone()) {
        Err(r) => r,
        Ok(_permit) => collect(|selection| {
            let n = SELECTIONS.iter().position(|s| *s == selection).unwrap() + 1;
            reads.push(n);
            std::future::ready(if input["fail_at"] == n {
                Err(match input["mode"].as_str().unwrap() {
                    "rejected" => internal::network_failure(network::Error::Busy),
                    "timeout" => Response::unavailable(false),
                    _ => internal::network_failure(network::Error::Closed),
                })
            } else {
                Ok(snapshot(&expected["snapshots"][n - 1]))
            })
        })
        .await
        .and_then(body)
        .map(|b| Response::json(200, b))
        .unwrap_or_else(|r| r),
    };
    drop(held);
    assert_eq!(updates.available_permits(), 1);
    (response, reads)
}
#[tokio::test]
async fn native_peer_lists_match_full_map_order_raw_addresses_and_deferred_formatting() {
    let f = core();
    let rows = f["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 36);
    for row in rows {
        let input = &f["inputs"][row["id"].as_u64().unwrap() as usize];
        let (response, reads) = replay(input, row).await;
        assert_eq!(json!(reads), row["reads"], "{}", input["scenario"]);
        assert_eq!(
            u64::from(response.status),
            row["code"],
            "{}",
            input["scenario"]
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&response.body).unwrap(),
            row["body"],
            "{}",
            input["scenario"]
        );
        for (k, v) in row["headers"].as_object().unwrap() {
            assert_eq!(response.headers.get(k).map(String::as_str), v.as_str());
        }
    }
}
#[tokio::test]
async fn native_composed_peer_http_preserves_queries_schemas_and_error_precedence() {
    let f = http();
    let rows = f["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 1292);
    for row in rows {
        let input = &f["inputs"][row["id"].as_u64().unwrap() as usize];
        let v3 = row["module"] == "oas_endpoints";
        let strings = if v3 {
            super::super::transport::strings(input["query_base"].as_str().unwrap())
        } else {
            Ok(false)
        };
        assert_eq!(row["logic_reads"], u64::from(strings.is_ok()));
        let mut response = match strings {
            Err(r) => r,
            Ok(strings) => {
                let expected = &row["logic_params"]["dispatcher"];
                let response = if input["kind"] == "real" {
                    let (response, reads) = replay(input, expected).await;
                    assert_eq!(json!(reads), expected["reads"]);
                    response
                } else {
                    let mut response = Response::json(
                        input["code"].as_u64().unwrap() as u16,
                        input["body"].clone(),
                    );
                    response.headers.extend(
                        input["headers"]
                            .as_object()
                            .unwrap()
                            .iter()
                            .map(|(k, v)| (k.clone(), v.as_str().unwrap().into())),
                    );
                    response
                };
                internal::finish(internal::Operation::Peers, v3, strings, response)
            }
        };
        response.stamp(
            &Config::default(),
            &[("origin".into(), "https://client.example".into())].into(),
            Some(99),
        );
        let expected = &row["result"]["response"];
        assert_eq!(
            u64::from(response.status),
            expected["code"],
            "{} {} {v3}",
            input["id"],
            input["scenario"]
        );
        if row["result"]["kind"] == "stream_error" {
            assert!(response.body.is_empty());
            assert!(!response.headers.contains_key("x-ae-height"));
            assert!(!response.headers.contains_key("access-control-allow-origin"));
        } else {
            assert_eq!(
                serde_json::from_slice::<Value>(&response.body).unwrap(),
                expected["body"],
                "{} {v3}",
                input["scenario"]
            );
            for (k, v) in expected["headers"].as_object().unwrap() {
                if k == "content-length" {
                    assert_eq!(response.body.len().to_string(), v.as_str().unwrap());
                } else if !matches!(k.as_str(), "date" | "server") {
                    assert_eq!(response.headers.get(k).map(String::as_str), v.as_str());
                }
            }
        }
    }
    for version in ["v2", "v3"] {
        let op = internal::Operation::Peers;
        let native = &f["catalog"][version][op.id()];
        assert_eq!(native["path"], op.path());
        assert_eq!(native["tags"], json!(op.tags()));
        assert!(op.debug());
    }
}
#[test]
fn peer_list_limits_reject_complete_oversized_results_without_truncation() {
    let empty = || {
        [
            Snapshot::Connected {
                keys: vec![],
                peers: vec![],
            },
            Snapshot::Connected {
                keys: vec![],
                peers: vec![],
            },
            Snapshot::Connected {
                keys: vec![],
                peers: vec![],
            },
            Snapshot::Peers(vec![]),
        ]
    };
    assert_eq!(
        body(empty()).unwrap(),
        json!({"peers":[],"inbound":[],"outbound":[],"blocked":[]})
    );
    let peer = Address {
        id: PeerPublicKey([1; 32]),
        host: vec![0; 65536],
        port: Some(1u16.into()),
    };
    let mut snapshots = empty();
    snapshots[3] = Snapshot::Peers(vec![peer.clone(); 32]);
    assert_eq!(body(snapshots).unwrap_err().status, 503);
    let mut snapshots = empty();
    snapshots[0] = Snapshot::Connected {
        keys: vec![peer.id; ENTRIES + 1],
        peers: vec![],
    };
    assert_eq!(body(snapshots).unwrap_err().status, 503);
    let mut snapshots = empty();
    snapshots[3] = Snapshot::Peers(vec![Address { port: None, ..peer }]);
    assert_eq!(body(snapshots).unwrap_err().status, 500);
}
