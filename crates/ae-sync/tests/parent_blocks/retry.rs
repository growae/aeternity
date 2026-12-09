use super::*;

type Outcome = Result<Consensus<usize>, fetch::Error>;

fn body(chain: Chain) -> Vec<u8> {
    serde_json::to_vec(&if chain == Chain::Aeternity {
        ae_block(json!("previous"))
    } else {
        json!({"result":{"hash":"parent","previousblockhash":"previous","height":7,"time":17,"tx":[]}})
    }).unwrap()
}
fn block(chain: Chain) -> Outcome {
    Ok(Consensus::Block {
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
    })
}
fn script(chain: Chain, c: Config, replies: Vec<Vec<u8>>) -> (Outcome, Vec<(String, J)>) {
    let l = listener();
    let backend = Arc::new(Backend::new(vec![node(&l, chain)], c).unwrap());
    let server = thread::spawn(move || {
        let mut requests = Vec::new();
        for reply in replies {
            let mut stream = accept(&l);
            requests.push(read_request(&mut stream));
            let _ = stream.write_all(&reply);
            let _ = stream.flush();
        }
        (l, requests)
    });
    let mut p = pool(backend, Arc::new(AtomicBool::new(false)));
    let q = if chain == Chain::Aeternity {
        Query::Top
    } else {
        Query::Hash(b"parent".to_vec())
    };
    let result = query(&mut p, q, [7; 16]);
    drop(p);
    let (l, requests) = server.join().unwrap();
    assert!(l.accept().is_err());
    (result, requests)
}
fn response(status: u16, fields: &str, body: &[u8]) -> Vec<u8> {
    let mut bytes = format!(
        "HTTP/1.1 {status} OK\r\n{fields}Content-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    )
    .into_bytes();
    bytes.extend_from_slice(body);
    bytes
}

#[test]
fn retained_native_retry_vectors_match_actual_parent_request_counts() {
    use base64::{Engine, engine::general_purpose::STANDARD};
    let rows: Vec<J> =
        serde_json::from_str(include_str!("../fixtures/parent_retry_after.json")).unwrap();
    assert_eq!(rows.len(), 14);
    for row in rows {
        let mut replies = vec![
            STANDARD
                .decode(row["response_base64"].as_str().unwrap())
                .unwrap(),
        ];
        let expected = &row["expected"];
        let repeated = expected["requests"] == 2;
        if repeated {
            replies.push(response(200, "", &body(Chain::Aeternity)));
        }
        let (result, requests) = script(Chain::Aeternity, config(), replies);
        assert_eq!(
            requests.len() as u64,
            expected["requests"].as_u64().unwrap(),
            "{}",
            row["name"]
        );
        if repeated {
            assert_eq!(result, block(Chain::Aeternity), "{}", row["name"]);
            assert_eq!(requests[0], requests[1]);
        } else {
            // The AE adapter maps both terminal503 and failed reads to NotFound.
            // The paired pure decision fixture distinguishes those HTTP outcomes.
            assert_eq!(result, Ok(Consensus::NotFound), "{}", row["name"]);
        }
    }
}

#[test]
fn parent_503_retries_preserve_rpc_ids_headers_bodies_and_final_blocks() {
    for chain in [Chain::Aeternity, Chain::Bitcoin, Chain::Dogecoin] {
        let (result, requests) = script(
            chain,
            config(),
            vec![
                response(503, "Retry-After: 0\r\n", b"{}"),
                response(200, "", &body(chain)),
            ],
        );
        assert_eq!(result, block(chain));
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0], requests[1]);
        let (head, request) = &requests[0];
        if chain == Chain::Aeternity {
            assert!(head.starts_with("GET /v3/key-blocks/current HTTP/1.1\r\n"));
            assert!(!head.contains("Authorization:"));
            assert_eq!(*request, J::Null);
        } else {
            assert!(head.starts_with("POST / HTTP/1.1\r\n"));
            assert!(head.lines().any(|line| line == "Authorization: Basic dTpw"));
            assert_eq!(request["method"], "getblock");
            assert_eq!(
                request["params"],
                json!([
                    "parent",
                    if chain == Chain::Bitcoin {
                        json!(1)
                    } else {
                        json!(true)
                    }
                ])
            );
            assert!(request["id"].is_string());
        }
    }
}

#[test]
fn retry_and_redirect_counters_preserve_each_current_request() {
    for chain in [Chain::Aeternity, Chain::Bitcoin, Chain::Dogecoin] {
        for status in [300, 301, 302, 303, 307, 308] {
            let (result, requests) = script(
                chain,
                config(),
                vec![
                    response(503, "Retry-After: 0\r\n", &[]),
                    response(status, "Location: /final\r\n", &[]),
                    response(503, "Retry-After: 0\r\n", &[]),
                    response(200, "", &body(chain)),
                ],
            );
            assert_eq!(result, block(chain), "{chain:?} {status}");
            assert_eq!(requests.len(), 4);
            assert_eq!(requests[0], requests[1]);
            assert_eq!(requests[2], requests[3]);
            let post = chain != Chain::Aeternity && matches!(status, 300 | 307 | 308);
            assert!(requests[2].0.starts_with(&format!(
                "{} /final HTTP/1.1\r\n",
                if post { "POST" } else { "GET" }
            )));
            assert_eq!(
                requests[2].1,
                if post { requests[0].1.clone() } else { J::Null }
            );
            assert_eq!(
                requests[2]
                    .0
                    .lines()
                    .any(|line| line == "Authorization: Basic dTpw"),
                chain != Chain::Aeternity
            );
        }
    }
}

#[test]
fn fifth_parent_redirect_allows_retry_but_sixth_redirect_stays_terminal() {
    for chain in [Chain::Aeternity, Chain::Bitcoin, Chain::Dogecoin] {
        let mut replies: Vec<_> = (0..5)
            .map(|_| response(307, "Location: /again\r\n", &[]))
            .collect();
        replies.push(response(503, "Retry-After: 0\r\n", &[]));
        replies.push(response(200, "", &body(chain)));
        let (result, requests) = script(chain, config(), replies);
        assert_eq!(result, block(chain));
        assert_eq!(requests.len(), 7);
        assert_eq!(requests[5], requests[6]);
        let replies = (0..6)
            .map(|_| response(307, "Location: /again\r\n", &[]))
            .collect();
        let (result, requests) = script(chain, config(), replies);
        assert_eq!(result, Ok(Consensus::NoAgreement));
        assert_eq!(requests.len(), 6);
    }
}

#[test]
fn retries_beyond_sixteen_and_cumulative_body_limits_preserve_request_custody() {
    let mut replies: Vec<_> = (0..20)
        .map(|_| response(503, "Retry-After: 0\r\n", &[]))
        .collect();
    replies.push(response(200, "", &body(Chain::Aeternity)));
    let (result, requests) = script(Chain::Aeternity, config(), replies);
    assert_eq!(result, block(Chain::Aeternity));
    assert_eq!(requests.len(), 21);
    assert!(requests.iter().all(|request| request == &requests[0]));
    let (result, requests) = script(
        Chain::Aeternity,
        Config {
            maximum_body_bytes: 1024,
            ..config()
        },
        vec![
            response(503, "Retry-After: 0\r\n", &[b'a'; 512]),
            response(307, "Location: /again\r\n", &[b'b'; 512]),
            response(503, "Retry-After: 0\r\n", &[b'c'; 512]),
        ],
    );
    assert_eq!(
        result,
        Err(fetch::Error::Backend(BackendError::ResourceLimit))
    );
    assert_eq!(requests.len(), 3);
}

#[test]
fn retry_delay_obeys_original_deadline_and_chain_specific_lookup_classification() {
    for chain in [Chain::Aeternity, Chain::Bitcoin, Chain::Dogecoin] {
        let started = Instant::now();
        let (result, requests) = script(
            chain,
            Config {
                request_timeout: Duration::from_millis(80),
                ..config()
            },
            vec![response(503, "Retry-After: 1\r\n", &[])],
        );
        assert_eq!(
            result,
            Ok(if chain == Chain::Aeternity {
                Consensus::NotFound
            } else {
                Consensus::NoAgreement
            })
        );
        assert_eq!(requests.len(), 1);
        assert!(started.elapsed() < Duration::from_secs(1));
    }
}

#[test]
fn connector_stop_joins_after_first_retry_response_without_repeating() {
    let l = listener();
    let backend = Arc::new(Backend::new(vec![node(&l, Chain::Aeternity)], config()).unwrap());
    let (ready, seen) = mpsc::sync_channel(1);
    let server = thread::spawn(move || {
        let mut stream = accept(&l);
        let request = read_request(&mut stream);
        stream
            .write_all(&response(503, "Retry-After: 1\r\n", &[]))
            .unwrap();
        stream.flush().unwrap();
        drop(stream);
        ready.send(()).unwrap();
        (l, request)
    });
    let stop = Arc::new(AtomicBool::new(false));
    let mut p = pool(backend, stop.clone());
    let worker = thread::spawn(move || {
        let result = query(&mut p, Query::Top, [0; 16]);
        drop(p);
        result
    });
    seen.recv_timeout(Duration::from_secs(3)).unwrap();
    let started = Instant::now();
    stop.store(true, Ordering::Release);
    assert_eq!(worker.join().unwrap(), Err(fetch::Error::Stopped));
    assert!(started.elapsed() < Duration::from_secs(1));
    let (l, request) = server.join().unwrap();
    assert!(
        request
            .0
            .starts_with("GET /v3/key-blocks/current HTTP/1.1\r\n")
    );
    assert!(l.accept().is_err());
}
