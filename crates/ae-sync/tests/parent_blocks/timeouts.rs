use super::*;

fn cases() -> Vec<J> {
    serde_json::from_str(include_str!("../fixtures/parent_http_timing.json")).unwrap()
}
fn body(chain: Chain) -> Vec<u8> {
    serde_json::to_vec(&if chain == Chain::Aeternity {
        ae_block(json!("previous"))
    } else {
        json!({"result":{"hash":"parent","previousblockhash":"previous","height":7,"time":17,"tx":[]}})
    }).unwrap()
}
fn outcome(chain: Chain, row: &J) -> Consensus<usize> {
    match row["actual"].as_str().unwrap() {
        "ok:200" => Consensus::Block {
            node: 0,
            block: ParentBlock {
                hash: if chain == Chain::Aeternity {
                    b"kh_parent".to_vec()
                } else {
                    b"parent".to_vec()
                },
                height: Unsigned::from(7u64),
                time: Unsigned::from(17000u64),
                previous_hash: Some(b"previous".to_vec()),
            },
        },
        "error:timeout" if chain == Chain::Aeternity => Consensus::NotFound,
        "error:timeout" => Consensus::NoAgreement,
        other => panic!("unexpected native outcome {other}"),
    }
}
fn response(step: &J, chain: Chain) -> Vec<u8> {
    let payload = if step["status"] == 200 {
        body(chain)
    } else {
        vec![]
    };
    let mut raw = format!(
        "HTTP/1.1 {} OK\r\n{}Content-Length: {}\r\nConnection: close\r\n\r\n",
        step["status"],
        step["fields"].as_str().unwrap(),
        payload.len()
    )
    .into_bytes();
    raw.extend_from_slice(&payload);
    raw
}
fn run_http(chain: Chain, row: &J) -> Vec<(String, J)> {
    let l = listener();
    let b = Arc::new(
        Backend::new(
            vec![node(&l, chain)],
            Config {
                request_timeout: Duration::from_millis(row["request_timeout_ms"].as_u64().unwrap()),
                ..config()
            },
        )
        .unwrap(),
    );
    let is_retry = row["name"].as_str().unwrap().starts_with("retry");
    // Native httpc can leave a delayed manager retry after its synchronous
    // caller has timed out. Rust keeps all work in the admitted future.
    let count = if is_retry && row["actual"] == "error:timeout" {
        1
    } else {
        row["observed_native_requests"].as_u64().unwrap() as usize
    };
    let steps = row["steps"].as_array().unwrap().clone();
    let server = thread::spawn(move || {
        let mut requests = Vec::new();
        for step in steps.iter().take(count) {
            let mut stream = accept(&l);
            requests.push(read_request(&mut stream));
            thread::sleep(Duration::from_millis(
                step["response_delay_ms"].as_u64().unwrap(),
            ));
            let _ = stream.write_all(&response(step, chain));
            let _ = stream.flush();
        }
        (l, requests)
    });
    let mut p = pool(b, Arc::new(AtomicBool::new(false)));
    let q = if chain == Chain::Aeternity {
        Query::Top
    } else {
        Query::Hash(b"parent".to_vec())
    };
    assert_eq!(
        query(&mut p, q, [7; 16]),
        Ok(outcome(chain, row)),
        "{chain:?} {}",
        row["name"]
    );
    drop(p);
    let (l, requests) = server.join().unwrap();
    assert_eq!(requests.len(), count);
    assert!(l.accept().is_err());
    requests
}

#[test]
fn native_synchronous_retry_outcomes_match_all_parent_adapters() {
    let rows = cases();
    for chain in [Chain::Aeternity, Chain::Bitcoin, Chain::Dogecoin] {
        let method = if chain == Chain::Aeternity {
            "get"
        } else {
            "post"
        };
        for suffix in ["short", "long"] {
            let name = format!("retry_{method}_{suffix}");
            let row = rows.iter().find(|r| r["name"] == name).unwrap();
            let requests = run_http(chain, row);
            if suffix == "long" {
                assert_eq!(requests.len(), 2);
                assert_eq!(requests[0], requests[1]);
            } else {
                assert_eq!(row["observed_native_requests"], 2);
                assert_eq!(requests.len(), 1);
            }
        }
    }
}

#[test]
fn native_synchronous_redirects_share_the_entire_request_deadline() {
    let rows = cases();
    for chain in [Chain::Aeternity, Chain::Bitcoin, Chain::Dogecoin] {
        let method = if chain == Chain::Aeternity {
            "get"
        } else {
            "post"
        };
        for suffix in ["short", "long"] {
            let name = format!("redirect_{method}_{suffix}");
            let row = rows.iter().find(|r| r["name"] == name).unwrap();
            let requests = run_http(chain, row);
            for (i, (head, request)) in requests.iter().enumerate() {
                assert!(head.starts_with(if method == "get" { "GET " } else { "POST " }));
                assert!(head.contains(match i {
                    0 => " HTTP/1.1\r\n",
                    1 => "/next HTTP/1.1\r\n",
                    2 => "/last HTTP/1.1\r\n",
                    _ => unreachable!(),
                }));
                assert_eq!(request, &requests[0].1);
            }
        }
    }
}

#[test]
fn native_synchronous_slow_responses_keep_adapter_timeout_classifications() {
    let rows = cases();
    let row = rows.iter().find(|r| r["name"] == "slow_response").unwrap();
    for chain in [Chain::Aeternity, Chain::Bitcoin, Chain::Dogecoin] {
        assert_eq!(run_http(chain, row).len(), 1);
    }
}

#[test]
fn native_synchronous_tls_deadline_includes_connection_and_response_time() {
    const CA: &[u8] = include_bytes!("../fixtures/upnp_test_ca.der");
    const CERT: &[u8] = include_bytes!("../fixtures/upnp_test_server.der");
    const KEY: &[u8] = include_bytes!("../fixtures/upnp_test_server_key.der");
    for row in cases()
        .into_iter()
        .filter(|r| r["name"].as_str().unwrap().starts_with("tls_"))
    {
        for chain in [Chain::Aeternity, Chain::Bitcoin, Chain::Dogecoin] {
            let l = listener();
            let n = Node::new(
                chain,
                &format!("https://localhost:{}", l.local_addr().unwrap().port()),
                (chain != Chain::Aeternity).then(|| (b"u".to_vec(), b"p".to_vec())),
            )
            .unwrap();
            let b = Arc::new(
                Backend::new(
                    vec![n],
                    Config {
                        request_timeout: Duration::from_millis(
                            row["request_timeout_ms"].as_u64().unwrap(),
                        ),
                        public_roots: false,
                        roots: vec![CA.to_vec()],
                        ..config()
                    },
                )
                .unwrap(),
            );
            let fixture = row.clone();
            let server = thread::spawn(move || {
                let stream = accept(&l);
                thread::sleep(Duration::from_millis(
                    fixture["handshake_delay_ms"].as_u64().unwrap(),
                ));
                let cfg = rustls::ServerConfig::builder_with_provider(Arc::new(
                    rustls::crypto::ring::default_provider(),
                ))
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_no_client_auth()
                .with_single_cert(
                    vec![rustls::pki_types::CertificateDer::from(CERT.to_vec())],
                    rustls::pki_types::PrivateKeyDer::try_from(KEY.to_vec()).unwrap(),
                )
                .unwrap();
                let mut s = rustls::StreamOwned::new(
                    rustls::ServerConnection::new(Arc::new(cfg)).unwrap(),
                    stream,
                );
                if fixture["observed_native_requests"] == 0 {
                    assert!(!matches!(s.read(&mut [0; 128]), Ok(n) if n > 0));
                } else {
                    read_request(&mut s);
                    let step = &fixture["steps"][0];
                    thread::sleep(Duration::from_millis(
                        step["response_delay_ms"].as_u64().unwrap(),
                    ));
                    let _ = s.write_all(&response(step, chain));
                    let _ = s.flush();
                }
                l
            });
            let mut p = pool(b, Arc::new(AtomicBool::new(false)));
            let q = if chain == Chain::Aeternity {
                Query::Top
            } else {
                Query::Hash(b"parent".to_vec())
            };
            assert_eq!(
                query(&mut p, q, [8; 16]),
                Ok(outcome(chain, &row)),
                "{chain:?} {}",
                row["name"]
            );
            drop(p);
            let l = server.join().unwrap();
            assert!(l.accept().is_err());
        }
    }
}

#[test]
fn expired_retry_does_not_outlive_the_joined_connector() {
    let rows = cases();
    let row = rows
        .iter()
        .find(|r| r["name"] == "retry_get_short")
        .unwrap();
    assert_eq!(row["observed_native_requests"], 2);
    let l = listener();
    let b = Arc::new(
        Backend::new(
            vec![node(&l, Chain::Aeternity)],
            Config {
                request_timeout: Duration::from_millis(100),
                ..config()
            },
        )
        .unwrap(),
    );
    let first = row["steps"][0].clone();
    let server = thread::spawn(move || {
        let mut s = accept(&l);
        read_request(&mut s);
        s.write_all(&response(&first, Chain::Aeternity)).unwrap();
        s.flush().unwrap();
        drop(s);
        (l, Instant::now())
    });
    let mut p = pool(b, Arc::new(AtomicBool::new(false)));
    assert_eq!(query(&mut p, Query::Top, [9; 16]), Ok(Consensus::NotFound));
    drop(p);
    let (l, sent) = server.join().unwrap();
    while sent.elapsed() < Duration::from_millis(1300) {
        assert!(l.accept().is_err());
        thread::sleep(Duration::from_millis(10));
    }
    assert!(l.accept().is_err());
}
