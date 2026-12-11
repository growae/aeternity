use super::super::{Cors, Protocol, Target, specification::Cache};
use super::*;
use futures_util::FutureExt;
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    panic::AssertUnwindSafe,
    sync::atomic::{AtomicUsize, Ordering},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

const WIRE_BYTES: usize = 2 << 20;
const CASE_TIMEOUT: Duration = Duration::from_secs(10);

fn fixture() -> Value {
    // This file is supplied only by the independently accepted native capture.
    let source = include_bytes!("../../../tests/fixtures/erlang_http_specification.json");
    assert!(source.len() <= 32 << 20);
    let fixture: Value = serde_json::from_slice(source).unwrap();
    assert_eq!(fixture["schema"], 1);
    fixture
}

fn bytes(value: &Value, limit: usize) -> Vec<u8> {
    let encoded = value.as_str().unwrap();
    assert!(encoded.len() <= limit * 2);
    hex::decode(encoded).unwrap()
}

fn body(fixture: &Value, reference: &Value) -> Vec<u8> {
    let hash = reference["body_sha256"].as_str().unwrap();
    let stored = &fixture["bodies"][hash];
    let body = bytes(&stored["hex"], WIRE_BYTES);
    assert_eq!(body.len() as u64, stored["length"].as_u64().unwrap());
    assert_eq!(
        body.len() as u64,
        reference["body_length"].as_u64().unwrap()
    );
    assert_eq!(hex::encode(ae_crypto::sha256(&body).0), hash);
    body
}

fn headers(pairs: &Value) -> Headers {
    let mut result = Headers::new();
    for pair in pairs.as_array().unwrap() {
        let pair = pair.as_array().unwrap();
        assert_eq!(pair.len(), 2);
        assert!(
            result
                .insert(
                    pair[0].as_str().unwrap().to_ascii_lowercase(),
                    pair[1].as_str().unwrap().to_owned(),
                )
                .is_none()
        );
    }
    result
}

fn config(row: &Value) -> (Config, Option<u64>) {
    // These are the capture's supplied environment facts, never its observed
    // status, body, response headers, or callback-read counts.
    let facts = &row["input_facts"];
    let cors = &facts["cors"]["resolved"];
    let height = &facts["height"];
    let height = height["cached"]
        .as_u64()
        .or_else(|| match height["dirty"].as_str().unwrap() {
            "height" => Some(height["height"].as_u64().unwrap()),
            "undefined" | "error" => None,
            other => panic!("unexpected controlled height input {other}"),
        });
    let config = Config {
        target: match row["listener_target"].as_str().unwrap() {
            "external" => Target::External,
            "internal" => Target::Internal,
            "rosetta" => Target::Rosetta,
            "rosetta_offline" => Target::RosettaOffline,
            other => panic!("unexpected ordinary target {other}"),
        },
        groups: facts["enabled_groups"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap().to_owned())
            .collect(),
        cors: Cors {
            domains: cors["allow_domains"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_str().unwrap().to_owned())
                .collect(),
            methods: cors["allow_methods"].as_str().unwrap().to_owned(),
            headers: cors["allow_headers"].as_str().map(str::to_owned),
            max_age: cors["max_age"].as_i64().unwrap().into(),
        },
        acceptors: 1,
        connections: 1,
        header_bytes: 16 << 10,
        body_bytes: WIRE_BYTES,
        protocol: Protocol {
            request_timeout: Duration::from_secs(3),
            idle_timeout: Duration::from_secs(3),
            max_keepalive: 1,
            ..Default::default()
        },
        timeout: Duration::from_secs(3),
        ..Default::default()
    };
    config.validate().unwrap();
    (config, height)
}

struct SpecificationHandler {
    config: Config,
    cache: Cache,
    height: Option<u64>,
    visits: Arc<AtomicUsize>,
}
impl Handler for SpecificationHandler {
    async fn response(
        &self,
        stream: &mut Socket,
        request: Result<Read, u16>,
        input: &mut body::Input,
        close: bool,
    ) -> bool {
        self.visits.fetch_add(1, Ordering::SeqCst);
        let (response, http11) = match request {
            Err(status) => (Response::stream_error(status), true),
            Ok(read) => {
                let mut response = match route_checked(&read.request, &self.config, || {
                    panic!("specification replay reached generic internal authorization")
                }) {
                    Ok((Operation::Specification, _)) => {
                        specification_response(&self.cache, &read.request)
                    }
                    Err(response) => response,
                    Ok((operation, _)) => panic!("unexpected replay route {operation:?}"),
                };
                response.stamp(&self.config, &read.request.headers, self.height);
                (response, read.http11)
            }
        };
        write(stream, response, close, http11).await.is_ok()
            && !close
            && input.finish(stream, &self.config).await
    }
}

fn clock() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
        .try_into()
        .unwrap()
}
fn date(value: &str) -> i64 {
    let parts: Vec<_> = value.split_whitespace().collect();
    assert_eq!(parts.len(), 6);
    assert_eq!(parts[5], "GMT");
    let month = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ]
    .iter()
    .position(|m| *m == parts[2])
    .unwrap() as u8
        + 1;
    let day = time::Date::from_calendar_date(
        parts[3].parse().unwrap(),
        time::Month::try_from(month).unwrap(),
        parts[1].parse().unwrap(),
    )
    .unwrap();
    let hms: Vec<_> = parts[4]
        .split(':')
        .map(|p| p.parse::<u8>().unwrap())
        .collect();
    assert_eq!(hms.len(), 3);
    day.with_hms(hms[0], hms[1], hms[2])
        .unwrap()
        .assume_utc()
        .unix_timestamp()
}

async fn exchange(handler: SpecificationHandler, raw: &[u8]) -> (Vec<u8>, i64, i64, usize) {
    assert!(raw.len() <= WIRE_BYTES);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let deadline = tokio::time::Instant::now() + CASE_TIMEOUT;
    let visits = handler.visits.clone();
    let mut server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await?;
        connection(socket, &handler.config, &handler).await;
        Ok::<_, std::io::Error>(())
    });
    // The inline client drops its socket on success, I/O failure, panic, or
    // timeout. The server owns the listener and is always joined before a
    // failure is asserted or rethrown.
    let before = clock();
    let client = AssertUnwindSafe(tokio::time::timeout_at(deadline, async {
        let mut socket = TcpStream::connect(address).await?;
        socket.write_all(raw).await?;
        let mut received = vec![];
        socket
            .take((WIRE_BYTES + 1) as u64)
            .read_to_end(&mut received)
            .await?;
        Ok::<_, std::io::Error>(received)
    }))
    .catch_unwind()
    .await;
    let joined = match tokio::time::timeout_at(deadline, &mut server).await {
        Ok(joined) => Some(joined),
        Err(_) => {
            server.abort();
            let cancelled = server.await;
            assert!(cancelled.is_err());
            None
        }
    };
    let after = clock();
    let received = match client {
        Ok(result) => result
            .expect("bounded specification client")
            .expect("specification client I/O"),
        Err(panic) => std::panic::resume_unwind(panic),
    };
    joined
        .expect("bounded specification server")
        .expect("specification server join")
        .expect("specification server I/O");
    assert!(received.len() <= WIRE_BYTES);
    (received, before, after, visits.load(Ordering::SeqCst))
}

#[test]
fn specification_routing_and_prepared_cache_precede_negotiation_and_generic_dependencies() {
    let cold = Cache::default();
    for target in [
        Target::External,
        Target::Internal,
        Target::Rosetta,
        Target::RosettaOffline,
    ] {
        let config = Config {
            target,
            groups: BTreeSet::new(),
            ..Default::default()
        };
        for method in ["GET", "HEAD", "POST", "BREW"] {
            let request = Request {
                method: method.into(),
                path: "/api".into(),
                query: "int-as-string=ordinary-invalid&unused=yes".into(),
                headers: Headers::from([
                    ("accept".into(), "ordinary-invalid-media".into()),
                    ("if-match".into(), "ordinary-invalid-tag".into()),
                ]),
            };
            assert!(matches!(
                route_checked(&request, &config, || panic!(
                    "authorization is not a specification dependency"
                )),
                Ok((Operation::Specification, false))
            ));
            let mut response = specification_response(&cold, &request);
            response.stamp(
                &config,
                &Headers::from([("origin".into(), "https://allowed.invalid".into())]),
                Some(123),
            );
            assert_eq!(response.status, 500);
            assert!(response.headers.is_empty());
            assert!(response.body.is_empty());
        }
        let options = Request {
            method: "OPTIONS".into(),
            path: "/api".into(),
            query: String::new(),
            headers: Headers::new(),
        };
        assert_eq!(
            route_checked(&options, &config, || panic!(
                "OPTIONS bypasses authorization"
            ))
            .unwrap_err()
            .status,
            200
        );
        assert!(cold.snapshot().is_err());
        let request = Request {
            method: "GET".into(),
            path: "/api".into(),
            query: "int-as-string=ordinary-invalid".into(),
            headers: Headers::new(),
        };
        let prepared = Cache::default();
        let snapshot = prepared.prepare(b"0.1.0").unwrap();
        let response = specification_response(&prepared, &request);
        assert_eq!(response.status, 200);
        assert_eq!(response.body, snapshot.body());
    }
    let channel = Config {
        target: Target::Channel,
        groups: BTreeSet::new(),
        ..Default::default()
    };
    let request = Request {
        method: "GET".into(),
        path: "/api".into(),
        query: String::new(),
        headers: Headers::new(),
    };
    assert_eq!(
        route_checked(&request, &channel, || panic!("unmatched route"))
            .unwrap_err()
            .status,
        404
    );
    // These are route/adapter dependency controls, not a runtime query or
    // service-start counter. The real four-listener application test covers
    // production orchestration; this adapter never constructs those services.
}

#[tokio::test]
async fn specification_native_wire_cases_match_real_parser_writer_with_input_facts() {
    let fixture = fixture();
    let rows: Vec<_> = fixture["version_wire"]
        .as_array()
        .unwrap()
        .iter()
        .chain(fixture["wire"].as_array().unwrap())
        .collect();
    assert!(!rows.is_empty() && rows.len() <= 150);
    let mut seen = BTreeSet::new();
    for row in rows {
        let id = row["id"].as_str().unwrap();
        assert!(seen.insert(id));
        let direct = fixture["direct"]
            .as_array()
            .unwrap()
            .iter()
            .find(|v| v["id"] == row["version_id"])
            .unwrap();
        let cache = Cache::default();
        cache
            .prepare(&bytes(&direct["effective_version_hex"], 1024))
            .unwrap();
        let (config, height) = config(row);
        let raw = bytes(&row["raw_request_hex"], WIRE_BYTES);
        let (received, before, after, visits) = exchange(
            SpecificationHandler {
                config,
                cache,
                height,
                visits: Arc::new(AtomicUsize::new(0)),
            },
            &raw,
        )
        .await;
        // These complete recorded requests have one valid request line each.
        // Native CONNECT/TRACE stop in the parser; all other recorded methods
        // reach the ordinary handler, including REST's unknown-method reply.
        let expected_visits = usize::from(!matches!(
            row["method"].as_str().unwrap(),
            "CONNECT" | "TRACE"
        ));
        assert_eq!(visits, expected_visits, "{id}: request-handler entry count");
        // No expected result is consumed by the handler, request parser, or
        // writer. Complete comparisons occur only after both socket owners exit.
        let mut fields = [httparse::EMPTY_HEADER; 64];
        let mut response = httparse::Response::new(&mut fields);
        let end = response.parse(&received).unwrap().unwrap();
        assert_eq!(
            response.code.unwrap() as u64,
            row["response"]["status"].as_u64().unwrap(),
            "{id}"
        );
        let mut actual = BTreeMap::new();
        for field in response.headers {
            assert!(
                actual
                    .insert(
                        field.name.to_ascii_lowercase(),
                        std::str::from_utf8(field.value).unwrap().to_owned()
                    )
                    .is_none()
            );
        }
        let mut expected = headers(&row["response"]["headers"]);
        match (actual.remove("date"), expected.remove("date")) {
            (Some(actual), Some(expected)) => {
                assert!(
                    (before..=after).contains(&date(&actual)),
                    "{id}: Rust Date outside observed interval"
                );
                let native_before = date(row["date_observation"]["before"].as_str().unwrap());
                let native_after = date(row["date_observation"]["after"].as_str().unwrap());
                assert!(
                    (native_before..=native_after).contains(&date(&expected)),
                    "{id}: native Date outside observed interval"
                );
            }
            (None, None) => (),
            pair => panic!("{id}: Date presence differs: {pair:?}"),
        }
        match (actual.remove("server"), expected.remove("server")) {
            (Some(actual), Some(expected)) => {
                assert_eq!(actual, "aeternity", "{id}: truthful Rust identity");
                assert_eq!(expected, "Cowboy", "{id}: recorded native identity");
            }
            (None, None) => (),
            pair => panic!("{id}: Server presence differs: {pair:?}"),
        }
        assert_eq!(actual, expected, "{id}: complete semantic headers");
        assert_eq!(
            &received[end..],
            body(&fixture, &row["response"]),
            "{id}: exact body bytes"
        );
    }
    // The controlled Handler uses the production parser, routing, prepared
    // snapshot adapter, CORS/height stamping and writer. Input height facts
    // stand in for the native boundary's cache/dirty-height provider; neither
    // its provider-call count nor full native listener catalogs are replayed.
}
