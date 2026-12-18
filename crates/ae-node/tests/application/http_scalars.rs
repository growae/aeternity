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
    let string_metadata = request(external, "/v3/node-settings?int-as-string=true", None).await;
    let cache = request(external, "/v3/key-blocks/current", None).await;
    stop(running).await;
    assert!(parent.status().joined);
    assert!(handles.iter().all(|h| h.status().joined));
    assert_eq!((public.code, public.body), (200, json!({"results":[]})));
    assert_eq!((trusted.code, trusted.body), (200, json!({"results":[]})));
    assert_eq!(prices.code, 200);
    // JSX replaces malformed binary bytes at emission. The strict getter
    // above still rejects this term and the worker compares the native limit.
    for reply in [metadata, string_metadata] {
        assert_eq!(reply.code, 200);
        assert_eq!(reply.body["dry_run_gas_limit"], "\u{fffd}");
    }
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

fn roma_creation_body() -> String {
    use ae_codec::api::{self, ApiType};
    use ae_tx::{CanonicalTransaction, ContractTransaction};

    fn resolve<'a>(mut value: &'a Value, pool: &'a Value) -> &'a Value {
        while let Some(index) = value.get("$ref").and_then(Value::as_u64) {
            value = &pool[index as usize];
        }
        value
    }
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../ae-execution/tests/fixtures/erlang_aevm_create_preparation.json"
    ))
    .unwrap();
    let pool = &fixture["values"];
    let row = resolve(&fixture["root"]["runs"], pool)
        .as_array()
        .unwrap()
        .iter()
        .map(|row| resolve(row, pool))
        .find(|row| row["protocol"] == 1 && row["case_name"] == "return" && row["dry_run"] == true)
        .unwrap();
    let encoded = resolve(&row["transaction"], pool);
    let mut tx =
        ContractTransaction::decode(&hex::decode(encoded[1].as_str().unwrap()).unwrap()).unwrap();
    // The captured AEVM initializer costs 69 gas at 1,000,000. Keep
    // its owner and payload, but fund a fresh account on the Roma genesis.
    assert_eq!(tx.nonce(), &6u64.into());
    assert_eq!(tx.gas_price(), &1_000_000u64.into());
    tx.set_nonce(1.into());
    json!({
        "accounts":[{"pub_key":api::encode(ApiType::AccountPubkey, &tx.actor().value),
                     "amount":1_000_000_000_000_000u64}],
        "txs":[{"tx":api::encode(ApiType::Transaction, &tx.encode())}]
    })
    .to_string()
}

async fn dry_run_listeners(running: &mut application::Running) -> [SocketAddr; 2] {
    let handles = within(running.start_http()).await.unwrap();
    [handles[0].status().address, handles[1].status().address]
}

#[tokio::test]
async fn live_dry_run_price_uses_current_public_floor_and_keeps_internal_calls_unchanged() {
    use ae_node::configuration::Configuration;

    async fn check([external, internal]: [SocketAddr; 2], body: &str, version: &str, price: u64) {
        let trusted = request(
            internal,
            &format!("/{version}/debug/transactions/dry-run"),
            Some(body),
        )
        .await;
        assert_eq!(trusted.code, 200, "{}", trusted.body);
        let mut expected = trusted.body;
        assert_eq!(expected["results"].as_array().unwrap().len(), 1);
        let result = &mut expected["results"][0];
        assert_eq!(result["type"], "contract_create");
        assert_eq!(result["result"], "ok", "{result}");
        let call = &mut result["call_obj"];
        assert_eq!(call["caller_nonce"], 1);
        assert_eq!(call["height"], 0);
        assert_eq!(call["return_type"], "ok");
        assert_eq!(call["gas_used"], 69);
        assert_eq!(call["gas_price"], 1_000_000);
        call["gas_price"] = json!(price);
        let public = request(external, &format!("/{version}/dry-run"), Some(body)).await;
        assert_eq!(public.code, 200, "{}", public.body);
        assert_eq!(public.body, expected, "{version} reported price {price}");
    }

    let body = roma_creation_body();
    let lab = lab();
    let mut config = lab.config();
    config["http"]["internal"]["debug_endpoints"] = json!(true);
    config["http"]["gas_price"] =
        json!({"min_relay_gas_price":900_000, "reporting_utilization_override":41});
    lab.write("node.json", &config);
    let original = super::staging::stage(&lab).unwrap();
    let mut running = original.clone().open().unwrap().launch().unwrap();
    let addresses = dry_run_listeners(&mut running).await;
    let storage = running.storage().clone();
    let client = storage.configuration();
    check(addresses, &body, "v2", 1_000_000).await;
    for (version, floor, price) in [
        ("v3", 1_000_000, 1_000_000),
        ("v2", 2_000_000, 2_000_000),
        ("v3", 3_000_000, 3_000_000),
        ("v2", 900_000, 1_000_000),
        ("v3", 0, 1_000_000),
        ("v2", 2_000_000, 2_000_000),
    ] {
        let patch =
            Configuration::from_value(json!({"http":{"gas_price":{"min_relay_gas_price":floor}}}))
                .unwrap();
        client.update(patch, false, None, || true).unwrap();
        check(addresses, &body, version, price).await;
    }

    let mut transition = client.begin_transition().unwrap();
    config["http"]["gas_price"]["min_relay_gas_price"] = json!(3_000_000);
    lab.write("node.json", &config);
    let candidate = super::staging::stage(&lab).unwrap();
    let bound = candidate
        .clone()
        .bind_reload(&storage, &transition)
        .unwrap();
    stop(running).await;
    let mut running = bound.activate().unwrap().launch().unwrap();
    let addresses = dry_run_listeners(&mut running).await;
    // The candidate file is staged. The previous live setting remains in
    // effect until publication, and must return on joined recovery.
    check(addresses, &body, "v3", 2_000_000).await;
    within(running.apply_reload(&original, &candidate, &mut transition))
        .await
        .unwrap();
    check(addresses, &body, "v3", 3_000_000).await;
    stop(running).await;
    transition.prepare_rollback().unwrap();
    let mut recovered = original
        .bind_reload(&storage, &transition)
        .unwrap()
        .activate()
        .unwrap()
        .launch()
        .unwrap();
    let addresses = dry_run_listeners(&mut recovered).await;
    within(recovered.recover_reload(&mut transition))
        .await
        .unwrap();
    transition.commit().unwrap();
    check(addresses, &body, "v2", 2_000_000).await;
    stop(recovered).await;
}

#[tokio::test]
async fn live_external_gas_limit_matches_node_settings_and_public_admission_at_equality() {
    use ae_node::configuration::Configuration;

    // Roma creation admission charges the whole gas allowance and the 861
    // encoded bytes. The initializer's actual use of 69 gas comes later.
    const LIMIT: u64 = 5 * 15_000 + 861 * 20 + 100_000;
    let body = roma_creation_body();
    let lab = lab();
    let mut config = lab.config();
    config["http"]["internal"]["debug_endpoints"] = json!(true);
    config["http"]["external"]["gas_limit"] = json!(LIMIT);
    lab.write("node.json", &config);
    let plan = super::staging::stage(&lab).unwrap();
    let mut running = plan.open().unwrap().launch().unwrap();
    let [external, internal] = dry_run_listeners(&mut running).await;
    let client = running.storage().configuration();
    let mut settings = vec![];
    let mut calls = vec![];
    for (index, limit) in [LIMIT, LIMIT - 1, LIMIT].into_iter().enumerate() {
        if index != 0 {
            let patch = Configuration::from_value(json!({"http":{"external":{"gas_limit":limit}}}))
                .unwrap();
            client.update(patch, false, None, || true).unwrap();
        }
        let numeric = request(external, "/v3/node-settings", None).await;
        let strings = request(external, "/v3/node-settings?int-as-string=true", None).await;
        settings.push((limit, numeric, strings));
        for version in ["v2", "v3"] {
            let public = request(external, &format!("/{version}/dry-run"), Some(&body)).await;
            let trusted = request(
                internal,
                &format!("/{version}/debug/transactions/dry-run"),
                Some(&body),
            )
            .await;
            calls.push((limit, version, public, trusted));
        }
    }
    stop(running).await;

    let block_limit = settings[0].1.body["block_gas_limit"].as_u64().unwrap();
    for (limit, numeric, strings) in settings {
        assert_eq!((numeric.code, strings.code), (200, 200));
        assert_eq!(numeric.body["dry_run_gas_limit"], limit);
        assert_eq!(strings.body["dry_run_gas_limit"], limit.to_string());
        assert_eq!(numeric.body["block_gas_limit"], block_limit);
        assert_eq!(strings.body["block_gas_limit"], block_limit.to_string());
    }
    for (limit, version, public, trusted) in calls {
        assert_eq!(trusted.code, 200, "{version} internal at {limit}");
        let result = &trusted.body["results"][0];
        assert_eq!(result["result"], "ok", "{result}");
        assert_eq!(result["call_obj"]["gas_used"], 69);
        let expected = if limit == LIMIT {
            (200, trusted.body)
        } else {
            (403, json!({"reason":"Over the gas limit"}))
        };
        assert_eq!(
            (public.code, public.body),
            expected,
            "{version} public at {limit}"
        );
    }
}

#[tokio::test]
async fn live_external_gas_limit_keeps_admission_independent_of_metadata_range() {
    use ae_node::configuration::Configuration;

    // The configuration accepts integers beyond the numeric response schema.
    // Preserve the exact decimal representation of 2^200 across the update.
    const HUGE: &str = "1606938044258990275541962092341162602522202993782792835301376";
    let lab = lab();
    let mut config = lab.config();
    config["http"]["internal"]["debug_endpoints"] = json!(true);
    lab.write("node.json", &config);
    std::fs::write(
        lab.0.join("http.config"),
        "[{aehttp,[{external,[{gas_limit,192219},{gas_limit,192221}]}]}].",
    )
    .unwrap();
    let original = stage(&lab, &capture(&lab));
    let mut running = original.open().unwrap().launch().unwrap();
    let [external, internal] = dry_run_listeners(&mut running).await;
    let client = running.storage().configuration();
    let body = roma_creation_body();
    let mut replies = Vec::new();
    // The first duplicate application property wins until a user update.
    for (index, (text, admitted, numeric_ok)) in [
        ("192219", false, true),
        ("192221", true, true),
        ("0", false, true),
        ("-1", false, false),
        ("192220", true, true),
        (HUGE, true, false),
        ("6000000", true, true),
    ]
    .into_iter()
    .enumerate()
    {
        let limit: Value = serde_json::from_str(text).unwrap();
        if index != 0 {
            let patch = Configuration::from_value(json!({"http":{"external":{"gas_limit":limit}}}))
                .unwrap();
            client.update(patch, false, None, || true).unwrap();
        }
        let numeric = request(external, "/v3/node-settings", None).await;
        let strings = request(external, "/v3/node-settings?int-as-string=true", None).await;
        let public = request(external, "/v3/dry-run", Some(&body)).await;
        let trusted = request(internal, "/v3/debug/transactions/dry-run", Some(&body)).await;
        replies.push((
            text, limit, admitted, numeric_ok, numeric, strings, public, trusted,
        ));
    }
    stop(running).await;

    let success = json!({"results":[{
        "type":"contract_create","result":"ok","call_obj":{
            "caller_id":"ak_1111111111111111111111111111111237x6p1","caller_nonce":1,
            "contract_id":"ct_pAjYKeBMfXpNpyxjGT6tFiHbTC1vmjoP8QpNX23UasmPjuN1",
            "gas_price":1_000_000,"gas_used":69,"height":0,"log":[],
            "return_type":"ok","return_value":"cb_Xfbg4g=="
        }
    }]});
    for (text, limit, admitted, numeric_ok, numeric, strings, public, trusted) in replies {
        if numeric_ok {
            assert_eq!(numeric.code, 200, "numeric limit {text}");
            assert_eq!(numeric.body["dry_run_gas_limit"], limit);
        } else {
            assert_eq!(numeric.code, 500, "numeric limit {text}");
            assert_eq!(numeric.headers["content-length"], "0");
            assert_eq!(numeric.body, Value::Null);
        }
        assert_eq!(strings.code, 200, "string limit {text}");
        assert_eq!(strings.body["dry_run_gas_limit"], text);
        assert_eq!(trusted.code, 200, "internal at {text}");
        assert_eq!(trusted.body, success);
        let expected = if admitted {
            (200, success.clone())
        } else {
            (403, json!({"reason":"Over the gas limit"}))
        };
        assert_eq!((public.code, public.body), expected, "public at {text}");
    }
}
