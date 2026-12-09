use super::{Lab, Value, json, staging::stop};
use ae_node::{
    application::{self, command::Command as OperatorCommand},
    configuration::{application_input::Snapshot, http},
};
use std::{
    collections::BTreeMap,
    ffi::OsString,
    future::Future,
    net::SocketAddr,
    path::Path,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

async fn within<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(10), future)
        .await
        .unwrap()
}
fn lab() -> Lab {
    let lab = Lab::new("on_demand", false);
    let mut config = lab.config();
    config["system"]["dev_mode"] = json!(false);
    config["system"]["offline_mode"] = json!(true);
    config["mining"]["strictly_follow_top"] = json!(true);
    config["chain"]["persist"] = json!(false);
    config["http"]["endpoints"]["debug"] = json!(true);
    lab.write("node.json", &config);
    lab
}
fn file(lab: &Lab, cache_time: i32) {
    std::fs::write(lab.0.join("http.config"), format!(
        "[{{aehttp,[{{internal,[{{debug_endpoints,true}}]}},{{external,[{{gas_limit,<<255>>}}]}},{{gas_price,[{{min_relay_gas_price,173}},{{reporting_utilization_override,79}}]}},{{dry_run,[{{timeout_ms,infinity}},{{replay_timeout_ms,0}},{{max_heap_words,0}},{{store_read_gas_metering,false}}]}},{{cache,[{{enabled,true}},{{aged_blocks_time,-1.5}},{{aged_blocks_cache_time,{cache_time}}}]}}]}}]."
    )).unwrap();
}
fn arguments(lab: &Lab) -> Box<application::command::Arguments> {
    let OperatorCommand::Run(args) = OperatorCommand::parse(
        lab.command()
            .get_args()
            .map(ToOwned::to_owned)
            .chain([OsString::from("-config"), OsString::from("http")]),
    )
    .unwrap() else {
        panic!("run expected")
    };
    args
}
fn environment(lab: &Lab) -> BTreeMap<OsString, OsString> {
    BTreeMap::from([(OsString::from("HOME"), lab.0.as_os_str().into())])
}
fn capture(lab: &Lab) -> Snapshot {
    arguments(lab)
        .capture_operator(
            &lab.0,
            &environment(lab),
            Path::new(env!("CARGO_BIN_EXE_ae-node")),
        )
        .unwrap()
}
fn stage(lab: &Lab, captured: &Snapshot) -> application::Plan {
    arguments(lab)
        .stage_with_operator(
            &lab.0,
            &environment(lab),
            Path::new(env!("CARGO_BIN_EXE_ae-node")),
            captured,
        )
        .unwrap()
}
fn seconds() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
}
fn date(value: &str) -> i64 {
    let p: Vec<_> = value.split_whitespace().collect();
    let month = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ]
    .iter()
    .position(|m| *m == p[2])
    .unwrap() as u8
        + 1;
    let day = time::Date::from_calendar_date(
        p[3].parse().unwrap(),
        time::Month::try_from(month).unwrap(),
        p[1].parse().unwrap(),
    )
    .unwrap();
    let hms: Vec<u8> = p[4].split(':').map(|x| x.parse().unwrap()).collect();
    day.with_hms(hms[0], hms[1], hms[2])
        .unwrap()
        .assume_utc()
        .unix_timestamp()
}
struct Reply {
    code: u16,
    headers: BTreeMap<String, String>,
    body: Value,
    before: i64,
    after: i64,
}
async fn request(address: SocketAddr, path: &str, body: Option<&str>) -> Reply {
    within(async {
        assert!(address.ip().is_loopback());
        let before = seconds();
        let mut socket = TcpStream::connect(address).await.unwrap();
        let text = match body {
            Some(body) => format!("POST {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}", body.len()),
            None => format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"),
        };
        socket.write_all(text.as_bytes()).await.unwrap();
        let mut bytes=vec![];
        socket.read_to_end(&mut bytes).await.unwrap();
        let after=seconds();
        let mut fields=[httparse::EMPTY_HEADER;64];
        let mut response=httparse::Response::new(&mut fields);
        let offset=response.parse(&bytes).unwrap().unwrap();
        Reply { code:response.code.unwrap(), headers:response.headers.iter().map(|h|(h.name.to_ascii_lowercase(),std::str::from_utf8(h.value).unwrap().into())).collect(), body:if offset==bytes.len(){Value::Null}else{serde_json::from_slice(&bytes[offset..]).unwrap()}, before, after }
    }).await
}
fn cached(reply: &Reply, delta: i64) -> String {
    assert_eq!(reply.code, 200);
    assert_eq!(reply.body["height"], 0);
    assert!(
        (reply.before + delta..=reply.after + delta).contains(&date(&reply.headers["expires"]))
    );
    reply.headers["etag"].clone()
}

#[tokio::test]
async fn captured_http_settings_reach_owned_listeners_and_worker_without_json_coercion() {
    let lab = lab();
    file(&lab, -7);
    let captured = capture(&lab);
    for key in ["internal", "external", "gas_price", "dry_run", "cache"] {
        assert!(!captured.retained_only().contains(&("aehttp", key)));
    }
    let plan = stage(&lab, &captured);
    assert!(
        http::external_dry_run_gas_limit(&plan.configuration().resolved()).is_err(),
        "raw binary is intentionally outside JSON projection"
    );
    file(&lab, -11);
    let mut running = plan.open().unwrap().launch().unwrap();
    let handles = within(running.start_http()).await.unwrap();
    let parent = running.handle();
    let external = handles[0].status().address;
    let internal = handles[1].status().address;
    let public = request(external, "/v3/dry-run", Some("{\"txs\":[]}")).await;
    let trusted = request(
        internal,
        "/v3/debug/transactions/dry-run",
        Some("{\"txs\":[]}"),
    )
    .await;
    let prices = request(external, "/v3/recent-gas-prices", None).await;
    let metadata = request(external, "/v3/node-settings", None).await;
    let cache = request(external, "/v3/key-blocks/current", None).await;
    stop(running).await;
    assert!(parent.status().joined);
    assert!(handles.iter().all(|h| h.status().joined));
    assert_eq!((public.code, public.body), (200, json!({"results":[]})));
    assert_eq!((trusted.code, trusted.body), (200, json!({"results":[]})));
    assert_eq!(prices.code, 200);
    assert_eq!(
        metadata.code, 500,
        "metadata facade rejects the raw non-UTF8 limit while public preflight accepts its native term domain"
    );
    let rows = prices.body.as_array().unwrap();
    assert!(!rows.is_empty());
    for row in rows {
        assert_eq!(row["min_gas_price"], 173);
        assert_eq!(row["utilization"], 79);
    }
    cached(&cache, -7);
}

#[tokio::test]
async fn captured_cache_rejects_incoherent_replacement_and_recovers_original_source() {
    let lab = lab();
    file(&lab, -7);
    let original = stage(&lab, &capture(&lab));
    let mut running = original.clone().open().unwrap().launch().unwrap();
    let handles = within(running.start_http()).await.unwrap();
    let tag = cached(
        &request(handles[0].status().address, "/v3/key-blocks/current", None).await,
        -7,
    );
    let storage = running.storage().clone();
    let cache = storage.configuration();
    let before = cache.snapshot().unwrap();
    stop(running).await;
    assert!(handles.iter().all(|h| h.status().joined));
    file(&lab, -11);
    let candidate = stage(&lab, &capture(&lab));
    let mut rejected = candidate
        .bind(&storage)
        .unwrap()
        .activate()
        .unwrap()
        .launch()
        .unwrap();
    let rejected_parent = rejected.handle();
    let error = within(rejected.start_http())
        .await
        .err()
        .expect("incompatible captured cache input refused");
    let after = cache.snapshot().unwrap();
    stop(rejected).await;
    assert!(rejected_parent.status().joined);
    assert_eq!(error.phase, "configuration publication");
    assert!(
        error
            .detail()
            .contains("HTTP input requires coherent context replacement")
    );
    assert_eq!(after.revision, before.revision);
    assert_eq!(
        after.configuration.user_map(),
        before.configuration.user_map()
    );
    assert_eq!(after.source, before.source);
    let mut recovered = original
        .bind(&storage)
        .unwrap()
        .activate()
        .unwrap()
        .launch()
        .unwrap();
    let handles = within(recovered.start_http()).await.unwrap();
    let reply = request(handles[0].status().address, "/v3/key-blocks/current", None).await;
    stop(recovered).await;
    assert!(handles.iter().all(|h| h.status().joined));
    assert_eq!(cached(&reply, -7), tag);
}
