use super::*;

type Outcome = Result<Consensus<usize>, fetch::Error>;
struct Reply {
    status: u16,
    location: Option<String>,
    body: Vec<u8>,
}
fn response(status: u16, location: Option<&str>, body: Vec<u8>) -> Reply {
    Reply {
        status,
        location: location.map(str::to_owned),
        body,
    }
}
fn send(s: &mut impl Write, reply: Reply) {
    let location = reply
        .location
        .map_or(String::new(), |l| format!("Location: {l}\r\n"));
    let _ = write!(
        s,
        "HTTP/1.1 {} OK\r\n{location}Content-Length: {}\r\nConnection: close\r\n\r\n",
        reply.status,
        reply.body.len()
    );
    let _ = s.write_all(&reply.body);
    let _ = s.flush();
}
fn script(
    chain: Chain,
    c: Config,
    q: Query,
    replies: impl FnOnce(&Node) -> Vec<Reply>,
) -> (Outcome, Vec<(String, J)>) {
    let l = listener();
    let n = node(&l, chain);
    let replies = replies(&n);
    let backend = Arc::new(Backend::new(vec![n], c).unwrap());
    let server = thread::spawn(move || {
        let mut requests = Vec::new();
        for reply in replies {
            let mut stream = accept(&l);
            requests.push(read_request(&mut stream));
            send(&mut stream, reply);
        }
        (l, requests)
    });
    let mut p = pool(backend, Arc::new(AtomicBool::new(false)));
    let result = query(&mut p, q, [0; 16]);
    drop(p);
    let (l, requests) = server.join().unwrap();
    assert!(l.accept().is_err());
    (result, requests)
}
fn body(chain: Chain) -> Vec<u8> {
    serde_json::to_vec(&if chain == Chain::Aeternity {
        ae_block(json!("previous"))
    } else {
        json!({"result":{"hash":"parent","previousblockhash":"previous","height":7,"time":17,"tx":[]}})
    }).unwrap()
}
fn expected_block(chain: Chain) -> Outcome {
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
#[test]
fn redirected_parent_requests_preserve_methods_bodies_and_final_blocks() {
    for chain in [Chain::Aeternity, Chain::Bitcoin, Chain::Dogecoin] {
        for status in [300, 301, 302, 303, 307, 308] {
            let q = if chain == Chain::Aeternity {
                Query::Top
            } else {
                Query::Hash(b"parent".to_vec())
            };
            let (result, requests) = script(chain, config(), q, |_| {
                vec![
                    response(status, Some("/final?raw=%61"), vec![]),
                    response(200, None, body(chain)),
                ]
            });
            assert_eq!(result, expected_block(chain), "{chain:?} {status}");
            assert_eq!(requests.len(), 2);
            let (first, original) = &requests[0];
            let (second, redirected) = &requests[1];
            let post = chain != Chain::Aeternity;
            let preserves = post && matches!(status, 300 | 307 | 308);
            assert!(first.starts_with(if post {
                "POST / HTTP/1.1\r\n"
            } else {
                "GET /v3/key-blocks/current HTTP/1.1\r\n"
            }));
            assert!(second.starts_with(&format!(
                "{} /final?raw=%61 HTTP/1.1\r\n",
                if preserves { "POST" } else { "GET" }
            )));
            if post {
                assert_eq!(original["method"], "getblock");
                assert_eq!(
                    original["params"],
                    json!([
                        "parent",
                        if chain == Chain::Bitcoin {
                            json!(1)
                        } else {
                            json!(true)
                        }
                    ])
                );
                assert!(
                    second
                        .lines()
                        .any(|line| line == "Authorization: Basic dTpw")
                );
            } else {
                assert!(!second.contains("Authorization:"));
            }
            if preserves {
                assert_eq!(redirected, original);
            } else {
                assert_eq!(redirected, &J::Null);
                assert!(!second.contains("Content-Type:"));
                assert!(!second.contains("Content-Length:"));
            }
        }
    }
}
#[test]
fn relative_parent_redirects_preserve_native_raw_path_and_query_resolution() {
    for (location, target) in [
        ("next", "/v3/key-blocks/next"),
        ("./next", "/v3/key-blocks/./next"),
        ("../next?q=%61", "/v3/key-blocks/../next?q=%61"),
        ("?new=%61", "/v3/key-blocks/?new=%61"),
        ("#part", "/v3/key-blocks/"),
        ("", "/v3/key-blocks/"),
        ("/final?", "/final"),
        ("/final?value?", "/final?value?"),
        ("/final#part", "/final"),
    ] {
        let (result, requests) = script(Chain::Aeternity, config(), Query::Top, |_| {
            vec![
                response(302, Some(location), vec![]),
                response(200, None, body(Chain::Aeternity)),
            ]
        });
        assert_eq!(result, expected_block(Chain::Aeternity));
        assert!(
            requests[1]
                .0
                .starts_with(&format!("GET {target} HTTP/1.1\r\n"))
        );
    }
    for scheme_relative in [false, true] {
        let (result, requests) = script(Chain::Aeternity, config(), Query::Top, |node| {
            let absolute = format!("{}final", node.origin());
            let location = if scheme_relative {
                absolute.trim_start_matches("http:")
            } else {
                &absolute
            };
            vec![
                response(307, Some(location), vec![]),
                response(200, None, body(Chain::Aeternity)),
            ]
        });
        assert_eq!(result, expected_block(Chain::Aeternity));
        assert!(requests[1].0.starts_with("GET /final HTTP/1.1\r\n"));
    }
    // Existing native wire captures location-60..63 preserve these targets.
    for scheme_relative in [false, true] {
        for suffix in ["", "?new=1"] {
            let (result, requests) = script(Chain::Aeternity, config(), Query::Top, |node| {
                let absolute = format!("{}{suffix}", node.origin().as_str().trim_end_matches('/'));
                let location = if scheme_relative {
                    absolute.trim_start_matches("http:")
                } else {
                    &absolute
                };
                vec![
                    response(302, Some(location), vec![]),
                    response(200, None, body(Chain::Aeternity)),
                ]
            });
            assert_eq!(result, expected_block(Chain::Aeternity));
            assert!(
                requests[1]
                    .0
                    .starts_with(&format!("GET {suffix} HTTP/1.1\r\n"))
            );
        }
    }
}
#[test]
fn transparent_parent_responses_and_five_follow_boundary_reach_adapter_parsing() {
    for (status, location) in [
        (300, None),
        (302, None),
        (304, Some("/unused")),
        (305, Some("/unused")),
        (306, Some("/unused")),
    ] {
        let (result, requests) = script(Chain::Aeternity, config(), Query::Top, |_| {
            vec![response(status, location, vec![])]
        });
        assert_eq!(result, Ok(Consensus::NoAgreement));
        assert_eq!(requests.len(), 1);
    }
    for final_status in [200, 302, 404] {
        let (result, requests) = script(Chain::Aeternity, config(), Query::Top, |_| {
            let mut replies: Vec<_> = (0..5)
                .map(|_| response(302, Some("/again"), vec![]))
                .collect();
            replies.push(response(
                final_status,
                Some("/again"),
                body(Chain::Aeternity),
            ));
            replies
        });
        assert_eq!(requests.len(), 6);
        assert_eq!(
            result,
            match final_status {
                200 => expected_block(Chain::Aeternity),
                404 => Ok(Consensus::NotFound),
                _ => Ok(Consensus::NoAgreement),
            }
        );
    }
}
#[test]
fn redirect_response_body_budget_is_cumulative_and_unsupported_schemes_are_operational() {
    let (result, requests) = script(
        Chain::Aeternity,
        Config {
            maximum_body_bytes: 1024,
            ..config()
        },
        Query::Top,
        |_| {
            let mut final_body = body(Chain::Aeternity);
            final_body.resize(500, b' ');
            vec![
                response(302, Some("/final"), vec![b' '; 600]),
                response(200, None, final_body),
            ]
        },
    );
    assert_eq!(
        result,
        Err(fetch::Error::Backend(BackendError::ResourceLimit))
    );
    assert_eq!(requests.len(), 2);
    let other = listener();
    let location = format!("ftp://{}/final", other.local_addr().unwrap());
    let (result, requests) = script(Chain::Aeternity, config(), Query::Top, |_| {
        vec![response(302, Some(&location), vec![])]
    });
    assert_eq!(
        result,
        Err(fetch::Error::Backend(BackendError::Unavailable))
    );
    assert_eq!(requests.len(), 1);
    assert!(other.accept().is_err());
    let (result, requests) = script(Chain::Aeternity, config(), Query::Top, |_| {
        vec![response(302, Some("/not a path"), vec![])]
    });
    assert_eq!(result, Ok(Consensus::NotFound));
    assert_eq!(requests.len(), 1);
}

#[test]
fn cancellation_after_redirect_keeps_host_admission_and_joins_the_pending_exchange() {
    let l = listener();
    let backend = Arc::new(Backend::new(vec![node(&l, Chain::Aeternity)], config()).unwrap());
    let (ready, seen) = mpsc::sync_channel(1);
    let (release, done) = mpsc::sync_channel(1);
    let server = thread::spawn(move || {
        let mut first = accept(&l);
        let a = read_request(&mut first);
        send(&mut first, response(302, Some("/pending"), vec![]));
        drop(first);
        let mut second = accept(&l);
        let b = read_request(&mut second);
        ready.send(()).unwrap();
        done.recv_timeout(Duration::from_secs(3)).unwrap();
        (a, b)
    });
    let stop = Arc::new(AtomicBool::new(false));
    let p = pool(backend.clone(), stop.clone());
    let worker = thread::spawn(move || {
        let mut p = p;
        let result = query(&mut p, Query::Top, [0; 16]);
        drop(p);
        result
    });
    let ready = seen.recv_timeout(Duration::from_secs(3));
    let mut overlap = pool(backend, Arc::new(AtomicBool::new(false)));
    let overlapping = query(&mut overlap, Query::Top, [0; 16]);
    drop(overlap);
    let start = Instant::now();
    stop.store(true, Ordering::Release);
    let result = worker.join();
    let elapsed = start.elapsed();
    let _ = release.send(());
    let requests = server.join();
    ready.unwrap();
    assert_eq!(
        overlapping,
        Err(fetch::Error::Backend(BackendError::ResourceLimit))
    );
    assert_eq!(result.unwrap(), Err(fetch::Error::Stopped));
    assert!(elapsed < Duration::from_secs(1));
    let (first, second) = requests.unwrap();
    assert!(
        first
            .0
            .starts_with("GET /v3/key-blocks/current HTTP/1.1\r\n")
    );
    assert!(second.0.starts_with("GET /pending HTTP/1.1\r\n"));
}

struct Endpoint {
    listener: TcpListener,
    tls: bool,
    host: &'static str,
}
impl Endpoint {
    fn new(tls: bool, host: &'static str) -> Self {
        Self {
            listener: listener(),
            tls,
            host,
        }
    }
    fn authority(&self) -> String {
        format!(
            "{}:{}",
            self.host,
            self.listener.local_addr().unwrap().port()
        )
    }
    fn origin(&self) -> String {
        format!(
            "{}://{}",
            if self.tls { "https" } else { "http" },
            self.authority()
        )
    }
}
trait FixtureStream: Read + Write {}
impl<T: Read + Write> FixtureStream for T {}
fn fixture_stream(endpoint: &Endpoint) -> Box<dyn FixtureStream> {
    let tcp = accept(&endpoint.listener);
    if !endpoint.tls {
        return Box::new(tcp);
    }
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(
        vec![rustls::pki_types::CertificateDer::from(
            include_bytes!("../fixtures/upnp_test_server.der").to_vec(),
        )],
        rustls::pki_types::PrivateKeyDer::try_from(
            include_bytes!("../fixtures/upnp_test_server_key.der").to_vec(),
        )
        .unwrap(),
    )
    .unwrap();
    Box::new(rustls::StreamOwned::new(
        rustls::ServerConnection::new(Arc::new(config)).unwrap(),
        tcp,
    ))
}
fn read_wire(s: &mut impl Read) -> (String, Vec<u8>) {
    let mut raw = Vec::new();
    let mut buf = [0; 2048];
    loop {
        let n = s.read(&mut buf).unwrap();
        assert_ne!(n, 0);
        raw.extend_from_slice(&buf[..n]);
        assert!(raw.len() < 65536);
        if let Some(end) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
            let head = std::str::from_utf8(&raw[..end]).unwrap();
            let length = head
                .lines()
                .find_map(|line| line.strip_prefix("Content-Length: "))
                .map_or(0, |value| value.parse::<usize>().unwrap());
            if raw.len() >= end + 4 + length {
                return (head.to_owned(), raw[end + 4..end + 4 + length].to_vec());
            }
        }
    }
}
fn route(
    chain: Chain,
    c: Config,
    endpoints: Vec<Endpoint>,
    replies: impl FnOnce(&[Endpoint]) -> Vec<(usize, Reply)>,
) -> (Outcome, Vec<(usize, String, Vec<u8>)>) {
    let n = Node::new(
        chain,
        &endpoints[0].origin(),
        (chain != Chain::Aeternity).then(|| (b"u".to_vec(), b"p".to_vec())),
    )
    .unwrap();
    let backend = Arc::new(Backend::new(vec![n], c).unwrap());
    let replies = replies(&endpoints);
    let server = thread::spawn(move || {
        let mut requests = Vec::new();
        for (endpoint, reply) in replies {
            let mut stream = fixture_stream(&endpoints[endpoint]);
            let (head, body) = read_wire(&mut stream);
            assert!(head.contains(&format!("Host: {}\r\n", endpoints[endpoint].authority())));
            requests.push((endpoint, head, body));
            send(&mut stream, reply);
        }
        (endpoints, requests)
    });
    let q = if chain == Chain::Aeternity {
        Query::Top
    } else {
        Query::Hash(b"parent".to_vec())
    };
    let mut p = pool(backend, Arc::new(AtomicBool::new(false)));
    let result = query(&mut p, q, [0; 16]);
    drop(p);
    let (endpoints, requests) = server.join().unwrap();
    for endpoint in endpoints {
        assert!(endpoint.listener.accept().is_err());
    }
    (result, requests)
}
fn retained_auth(chain: Chain, requests: &[(usize, String, Vec<u8>)]) {
    for (_, head, _) in requests {
        if chain == Chain::Aeternity {
            assert!(!head.contains("Authorization:"));
        } else {
            assert_eq!(head.matches("Authorization:").count(), 1);
            assert!(head.lines().any(|line| line == "Authorization: Basic dTpw"));
        }
    }
}

#[test]
fn cross_origin_parent_redirects_preserve_credentials_methods_and_return_routes() {
    for chain in [Chain::Aeternity, Chain::Bitcoin, Chain::Dogecoin] {
        for status in [300, 301, 302, 303, 307, 308] {
            for userinfo in ["new:secret", "%GG:secret"] {
                let (result, requests) = route(
                    chain,
                    config(),
                    vec![
                        Endpoint::new(false, "127.0.0.1"),
                        Endpoint::new(false, "LOCALHOST"),
                    ],
                    |endpoints| {
                        vec![
                            (
                                0,
                                response(
                                    status,
                                    Some(&format!(
                                        "http://{userinfo}@{}/dir/first?old=1",
                                        endpoints[1].authority()
                                    )),
                                    vec![],
                                ),
                            ),
                            (1, response(307, Some("../next?raw=%61"), vec![])),
                            (
                                1,
                                response(
                                    308,
                                    Some(&format!("//{}/final", endpoints[0].authority())),
                                    vec![],
                                ),
                            ),
                            (0, response(200, None, body(chain))),
                        ]
                    },
                );
                assert_eq!(
                    result,
                    expected_block(chain),
                    "{chain:?} {status} {userinfo}"
                );
                assert_eq!(
                    requests.iter().map(|r| r.0).collect::<Vec<_>>(),
                    vec![0, 1, 1, 0]
                );
                retained_auth(chain, &requests);
                let post = chain != Chain::Aeternity && matches!(status, 300 | 307 | 308);
                for (index, target) in [
                    (1, "/dir/first?old=1"),
                    (2, "/dir/../next?raw=%61"),
                    (3, "/final"),
                ] {
                    assert!(requests[index].1.starts_with(&format!(
                        "{} {target} HTTP/1.1\r\n",
                        if post { "POST" } else { "GET" }
                    )));
                    if post {
                        assert!(!requests[0].2.is_empty());
                        assert_eq!(requests[index].2, requests[0].2);
                    } else {
                        assert!(requests[index].2.is_empty());
                        assert!(!requests[index].1.contains("Content-Type:"));
                    }
                }
            }
        }
    }
}

#[test]
fn cross_scheme_parent_redirects_follow_destination_tls_and_keep_original_credentials() {
    for chain in [Chain::Aeternity, Chain::Bitcoin, Chain::Dogecoin] {
        for tls_first in [false, true] {
            let endpoints = if tls_first {
                vec![
                    Endpoint::new(true, "localhost"),
                    Endpoint::new(false, "127.0.0.1"),
                ]
            } else {
                vec![
                    Endpoint::new(false, "127.0.0.1"),
                    Endpoint::new(true, "LOCALHOST"),
                ]
            };
            let (result, requests) = route(
                chain,
                Config {
                    public_roots: false,
                    roots: vec![include_bytes!("../fixtures/upnp_test_ca.der").to_vec()],
                    ..config()
                },
                endpoints,
                |endpoints| {
                    vec![
                        (
                            0,
                            response(
                                307,
                                Some(&format!("{}/dir/first", endpoints[1].origin())),
                                vec![],
                            ),
                        ),
                        (
                            1,
                            response(
                                302,
                                Some(&format!("//{}/dir/next?raw=%61", endpoints[1].authority())),
                                vec![],
                            ),
                        ),
                        (
                            1,
                            response(
                                308,
                                Some(&format!("{}/final", endpoints[0].origin())),
                                vec![],
                            ),
                        ),
                        (0, response(200, None, body(chain))),
                    ]
                },
            );
            assert_eq!(
                result,
                expected_block(chain),
                "{chain:?} TLS first {tls_first}"
            );
            assert_eq!(
                requests.iter().map(|r| r.0).collect::<Vec<_>>(),
                vec![0, 1, 1, 0]
            );
            retained_auth(chain, &requests);
            assert!(requests[1].1.starts_with(&format!(
                "{} /dir/first HTTP/1.1\r\n",
                if chain == Chain::Aeternity {
                    "GET"
                } else {
                    "POST"
                }
            )));
            assert_eq!(requests[1].2, requests[0].2);
            assert!(
                requests[2]
                    .1
                    .starts_with("GET /dir/next?raw=%61 HTTP/1.1\r\n")
            );
            assert!(requests[3].1.starts_with("GET /final HTTP/1.1\r\n"));
            assert!(requests[2].2.is_empty() && requests[3].2.is_empty());
        }
    }
}

#[test]
fn cross_origin_redirects_share_response_body_and_hop_limits() {
    let (result, requests) = route(
        Chain::Aeternity,
        Config {
            maximum_body_bytes: 1024,
            ..config()
        },
        vec![
            Endpoint::new(false, "127.0.0.1"),
            Endpoint::new(false, "localhost"),
        ],
        |endpoints| {
            let mut final_body = body(Chain::Aeternity);
            final_body.resize(500, b' ');
            vec![
                (
                    0,
                    response(
                        302,
                        Some(&format!("{}/final", endpoints[1].origin())),
                        vec![b' '; 600],
                    ),
                ),
                (1, response(200, None, final_body)),
            ]
        },
    );
    assert_eq!(
        result,
        Err(fetch::Error::Backend(BackendError::ResourceLimit))
    );
    assert_eq!(requests.len(), 2);
    for final_status in [200, 302] {
        let (result, requests) = route(
            Chain::Aeternity,
            config(),
            vec![
                Endpoint::new(false, "127.0.0.1"),
                Endpoint::new(false, "localhost"),
            ],
            |endpoints| {
                (0..6)
                    .map(|hop| {
                        let destination =
                            format!("{}/step{}", endpoints[(hop + 1) % 2].origin(), hop + 1);
                        (
                            hop % 2,
                            response(
                                if hop < 5 { 302 } else { final_status },
                                Some(&destination),
                                if hop == 5 {
                                    body(Chain::Aeternity)
                                } else {
                                    vec![]
                                },
                            ),
                        )
                    })
                    .collect()
            },
        );
        assert_eq!(requests.len(), 6);
        assert_eq!(
            result,
            if final_status == 200 {
                expected_block(Chain::Aeternity)
            } else {
                Ok(Consensus::NoAgreement)
            }
        );
    }
}

#[test]
fn cross_origin_cancellation_retains_configured_host_admission_and_joins() {
    let first = listener();
    let second = listener();
    let destination = format!(
        "http://localhost:{}/pending",
        second.local_addr().unwrap().port()
    );
    let backend = Arc::new(Backend::new(vec![node(&first, Chain::Aeternity)], config()).unwrap());
    let (ready, seen) = mpsc::sync_channel(1);
    let (release, done) = mpsc::sync_channel(1);
    let server = thread::spawn(move || {
        let mut a = accept(&first);
        let request_a = read_request(&mut a);
        send(&mut a, response(302, Some(&destination), vec![]));
        drop(a);
        let mut b = accept(&second);
        let request_b = read_request(&mut b);
        ready.send(()).unwrap();
        done.recv_timeout(Duration::from_secs(3)).unwrap();
        assert!(first.accept().is_err() && second.accept().is_err());
        (request_a, request_b)
    });
    let stop = Arc::new(AtomicBool::new(false));
    let mut p = pool(backend.clone(), stop.clone());
    let worker = thread::spawn(move || {
        let result = query(&mut p, Query::Top, [0; 16]);
        drop(p);
        result
    });
    let observed = seen.recv_timeout(Duration::from_secs(3));
    let mut overlap = pool(backend, Arc::new(AtomicBool::new(false)));
    let overlapping = query(&mut overlap, Query::Top, [0; 16]);
    drop(overlap);
    let started = Instant::now();
    stop.store(true, Ordering::Release);
    let result = worker.join();
    let elapsed = started.elapsed();
    let _ = release.send(());
    let requests = server.join();
    observed.unwrap();
    assert_eq!(
        overlapping,
        Err(fetch::Error::Backend(BackendError::ResourceLimit))
    );
    assert_eq!(result.unwrap(), Err(fetch::Error::Stopped));
    assert!(elapsed < Duration::from_secs(1));
    let (a, b) = requests.unwrap();
    assert!(a.0.starts_with("GET /v3/key-blocks/current HTTP/1.1\r\n"));
    assert!(b.0.starts_with("GET /pending HTTP/1.1\r\n"));
}
