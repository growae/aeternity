use super::{
    Lab, Value, json,
    staging::{stage, stop},
};
use ae_node::{application, configuration::Configuration};
use futures_util::FutureExt;
use std::panic::AssertUnwindSafe;
use std::{
    collections::BTreeMap,
    future::Future,
    net::SocketAddr,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

async fn within<T>(f: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(10), f)
        .await
        .unwrap()
}
fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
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
    let hms: Vec<u8> = parts[4].split(':').map(|n| n.parse().unwrap()).collect();
    day.with_hms(hms[0], hms[1], hms[2])
        .unwrap()
        .assume_utc()
        .unix_timestamp()
}
#[derive(Debug)]
struct Reply {
    status: u16,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}
async fn exchange(address: SocketAddr, raw: &str) -> Vec<Reply> {
    within(async {
        let before = now();
        let mut stream = TcpStream::connect(address).await.unwrap();
        stream.write_all(raw.as_bytes()).await.unwrap();
        let mut bytes = Vec::new();
        (&mut stream)
            .take(2 << 20)
            .read_to_end(&mut bytes)
            .await
            .unwrap();
        let after = now();
        assert!(bytes.len() < 2 << 20);
        let mut remaining = bytes.as_slice();
        let mut replies = Vec::new();
        while !remaining.is_empty() {
            let mut fields = [httparse::EMPTY_HEADER; 64];
            let mut response = httparse::Response::new(&mut fields);
            let offset = response.parse(remaining).unwrap().unwrap();
            let status = response.code.unwrap();
            let headers: BTreeMap<String, String> = response
                .headers
                .iter()
                .map(|h| {
                    (
                        h.name.to_ascii_lowercase(),
                        std::str::from_utf8(h.value).unwrap().into(),
                    )
                })
                .collect();
            assert_eq!(headers["server"], "aeternity");
            assert!((before..=after).contains(&date(&headers["date"])));
            let length = if status == 304 {
                assert!(!headers.contains_key("content-length"));
                0
            } else {
                headers["content-length"].parse::<usize>().unwrap()
            };
            let body = remaining[offset..offset + length].to_vec();
            remaining = &remaining[offset + length..];
            replies.push(Reply {
                status,
                headers,
                body,
            });
        }
        replies
    })
    .await
}
fn expected() -> (Vec<u8>, String) {
    let fixture: Value =
        serde_json::from_str(include_str!("../fixtures/erlang_http_specification.json")).unwrap();
    let version = fixture["versions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|v| {
            hex::decode(v["effective_version_hex"].as_str().unwrap()).unwrap()
                == env!("CARGO_PKG_VERSION").as_bytes()
        })
        .unwrap();
    let body = &fixture["bodies"][version["body_sha256"].as_str().unwrap()];
    let bytes = hex::decode(body["hex"].as_str().unwrap()).unwrap();
    assert_eq!(bytes.len() as u64, body["length"].as_u64().unwrap());
    assert_eq!(version["body_length"], body["length"]);
    let tag = format!("\"{}\"", version["etag_unquoted"].as_str().unwrap());
    (bytes, tag)
}
fn lab() -> Lab {
    let lab = Lab::new("on_demand", false);
    let mut config = lab.config();
    config["system"]["dev_mode"] = json!(false);
    config["system"]["offline_mode"] = json!(true);
    config["chain"]["persist"] = json!(false);
    config["mining"]["strictly_follow_top"] = json!(true);
    config["http"]["cache"] = json!({"enabled":false});
    // Disable schema-backed endpoint groups. Rosetta groups retain their
    // defaults; they are not accepted keys in the public configuration schema.
    for name in [
        "chain",
        "transaction",
        "account",
        "contract",
        "oracle",
        "name_service",
        "channel",
        "node_info",
        "node_settings",
        "hyperchain",
        "debug",
        "dry-run",
        "node-operator",
    ] {
        config["http"]["endpoints"][name] = json!(false);
    }
    for target in ["external", "internal", "rosetta", "rosetta_offline"] {
        config["http"][target]["listen_address"] = json!("127.0.0.1");
        config["http"][target]["acceptors"] = json!(1);
    }
    lab.write("node.json", &config);
    lab
}
fn cache_policy(running: &application::Running, enabled: bool) {
    running
        .storage()
        .configuration()
        .update(
            Configuration::from_value(json!({"http":{"cache":{"enabled":enabled}}})).unwrap(),
            false,
            None,
            || true,
        )
        .unwrap();
}

#[tokio::test]
async fn all_four_http_listeners_serve_exact_cached_specification_and_join() {
    let lab = lab();
    let (body, tag) = expected();
    let mut running = stage(&lab).unwrap().open().unwrap().launch().unwrap();
    let attempt = AssertUnwindSafe(async {
    let listeners = within(running.start_http()).await.unwrap();
    assert_eq!(listeners.len(), 5);
    let addresses: Vec<_> = listeners.iter().map(|l| l.status().address).collect();
    assert!(addresses.iter().all(|a| a.ip().is_loopback()));
    for (index, address) in addresses[..4].iter().copied().enumerate() {
        let raw = format!("GET /api?int-as-string=ignored HTTP/1.1\r\nHost: localhost\r\n\r\nGET /api HTTP/1.1\r\nHost: localhost\r\nIf-None-Match: {tag}\r\nConnection: close\r\n\r\n");
        let replies = exchange(address, &raw).await;
        assert_eq!(replies.len(), 2, "listener {index}");
        assert_eq!(replies[0].status, 200);
        assert_eq!(replies[0].body, body);
        assert_eq!(replies[0].headers["etag"], tag);
        assert_eq!(replies[0].headers["content-type"], "application/json");
        assert!(!replies[0].headers.contains_key("expires"));
        assert!(!replies[0].headers.contains_key("cache-control"));
        assert_eq!(replies[1].status, 304);
        assert!(replies[1].body.is_empty());
        assert_eq!(replies[1].headers["etag"], tag);
        assert!(!replies[1].headers.contains_key("content-type"));
        let route = if index < 2 { "/v3/status" } else { "/network/list" };
        let absent = exchange(address, &format!("GET {route} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")).await;
        if index < 2 {
            assert_eq!(absent[0].status, 404, "disabled groups on listener {index}");
        } else {
            assert_eq!(absent[0].status, 405, "default Rosetta group on listener {index}");
            assert_eq!(absent[0].headers["allow"], "POST");
        }
    }
    for enabled in [true, false] {
        cache_policy(&running, enabled);
        for address in &addresses[..4] {
            let response = exchange(*address, "GET /api HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").await;
            assert_eq!(response[0].status, 200);
            assert_eq!(response[0].body, body);
            assert_eq!(response[0].headers["etag"], tag);
            assert!(!response[0].headers.contains_key("expires"));
        }
    }
    (listeners, addresses)
    }).catch_unwind().await;
    stop(running).await;
    let (listeners, addresses) = match attempt {
        Ok(observed) => observed,
        Err(panic) => std::panic::resume_unwind(panic),
    };
    for listener in listeners {
        let status = listener.status();
        assert!(status.joined && !status.running && status.active == 0);
    }
    for address in addresses {
        drop(std::net::TcpListener::bind(address).unwrap());
    }
}
