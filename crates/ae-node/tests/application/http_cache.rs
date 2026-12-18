use super::{
    Lab, Value, json,
    staging::{stage, stop},
};
use ae_node::{application, configuration::Configuration};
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

async fn within<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(10), future)
        .await
        .unwrap()
}
fn clock() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
}
fn date(value: &str) -> i64 {
    let p: Vec<_> = value.split_whitespace().collect();
    assert_eq!(p.len(), 6);
    assert_eq!(p[5], "GMT");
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
    status: u16,
    headers: BTreeMap<String, String>,
    body: Value,
    before: i64,
    after: i64,
}
async fn get(address: SocketAddr) -> Reply {
    within(async {
        let before = clock();
        let mut socket = TcpStream::connect(address).await.unwrap();
        socket.write_all(b"GET /v3/key-blocks/current HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").await.unwrap();
        let mut bytes = vec![]; socket.read_to_end(&mut bytes).await.unwrap();
        let after = clock();
        let mut fields = [httparse::EMPTY_HEADER; 64];
        let mut response = httparse::Response::new(&mut fields);
        let offset = response.parse(&bytes).unwrap().unwrap();
        let headers: BTreeMap<String, String> = response.headers.iter()
            .map(|h| (h.name.into(), std::str::from_utf8(h.value).unwrap().into())).collect();
        assert_eq!(headers["server"], "aeternity");
        assert!((before..=after).contains(&date(&headers["date"])));
        assert_eq!(headers["content-length"].parse::<usize>().unwrap(), bytes.len() - offset);
        Reply {status: response.code.unwrap(), headers, body: serde_json::from_slice(&bytes[offset..]).unwrap(), before, after}
    }).await
}
fn cached(reply: &Reply, delta: i64) -> String {
    assert_eq!(reply.status, 200);
    assert_eq!(reply.body["height"], 0);
    let expires = date(&reply.headers["expires"]);
    assert!(
        (reply.before + delta..=reply.after + delta).contains(&expires),
        "{}",
        reply.headers["expires"]
    );
    reply.headers["etag"].clone()
}
fn patch(running: &application::Running, value: Value) {
    running
        .storage()
        .configuration()
        .update(
            Configuration::from_value(value).unwrap(),
            false,
            None,
            || true,
        )
        .unwrap();
}
fn lab(persist: bool) -> Lab {
    let lab = Lab::new("on_demand", false);
    let mut config = lab.config();
    config["system"]["dev_mode"] = json!(false);
    config["system"]["offline_mode"] = json!(true);
    config["chain"]["persist"] = json!(persist);
    config["mining"]["strictly_follow_top"] = json!(true);
    config["http"]["cache"] =
        json!({"enabled":false, "aged_blocks_time":86400, "aged_blocks_cache_time":86400});
    lab.write("node.json", &config);
    lab
}
async fn start(plan: application::Plan) -> (application::Running, SocketAddr) {
    let mut running = plan.open().unwrap().launch().unwrap();
    let address = within(running.start_http()).await.unwrap()[0]
        .status()
        .address;
    (running, address)
}

#[tokio::test]
async fn live_cache_policy_updates_and_joined_reload_preserve_signed_overrides_and_rollback() {
    for persist in [false, true] {
        for accept_candidate in [false, true] {
            let lab = lab(persist);
            let original = stage(&lab).unwrap();
            let (running, address) = start(original.clone()).await;
            let first = get(address).await;
            assert_eq!(first.status, 200);
            assert!(!first.headers.contains_key("etag"));
            assert!(!first.headers.contains_key("expires"));
            patch(
                &running,
                json!({"http":{"cache":{"enabled":true,"aged_blocks_time":-1,"aged_blocks_cache_time":-7}}}),
            );
            let tag = cached(&get(address).await, -7);
            patch(&running, json!({"http":{"cache":{"enabled":false}}}));
            let disabled = get(address).await;
            assert!(!disabled.headers.contains_key("etag"));
            assert!(!disabled.headers.contains_key("expires"));
            patch(&running, json!({"http":{"cache":{"enabled":true}}}));
            assert_eq!(cached(&get(address).await, -7), tag);

            let storage = running.storage().clone();
            let client = storage.configuration();
            let mut transition = client.begin_transition().unwrap();
            let mut changed = lab.config();
            // Only this file field changes. The live enabled and signed age
            // overrides survive; candidate launch initially reads old policy.
            changed["http"]["cache"]["aged_blocks_cache_time"] = json!(23);
            lab.write("node.json", &changed);
            let candidate = stage(&lab).unwrap();
            let bound = candidate
                .clone()
                .bind_reload(&storage, &transition)
                .unwrap();
            stop(running).await;
            let mut running = bound.activate().unwrap().launch().unwrap();
            let address = within(running.start_http()).await.unwrap()[0]
                .status()
                .address;
            assert_eq!(cached(&get(address).await, -7), tag);
            within(running.apply_reload(&original, &candidate, &mut transition))
                .await
                .unwrap();
            assert_eq!(cached(&get(address).await, 23), tag);
            if accept_candidate {
                transition.commit().unwrap();
                assert_eq!(cached(&get(address).await, 23), tag);
                let map = client.snapshot().unwrap().configuration.user_map().clone();
                assert_eq!(
                    map["http"]["cache"],
                    json!({"enabled":true,"aged_blocks_time":-1,"aged_blocks_cache_time":23})
                );
                stop(running).await;
            } else {
                // Exercise the actual joined failed-candidate recovery API,
                // after installation but before the accepted commit boundary.
                stop(running).await;
                transition.prepare_rollback().unwrap();
                let mut recovered = original
                    .clone()
                    .bind_reload(&storage, &transition)
                    .unwrap()
                    .activate()
                    .unwrap()
                    .launch()
                    .unwrap();
                let address = within(recovered.start_http()).await.unwrap()[0]
                    .status()
                    .address;
                within(recovered.recover_reload(&mut transition))
                    .await
                    .unwrap();
                transition.commit().unwrap();
                assert_eq!(cached(&get(address).await, -7), tag);
                let map = client.snapshot().unwrap().configuration.user_map().clone();
                assert_eq!(
                    map["http"]["cache"],
                    json!({"enabled":true,"aged_blocks_time":-1,"aged_blocks_cache_time":-7})
                );
                stop(recovered).await;
            }
        }
    }
}

#[tokio::test]
async fn live_gas_reporting_reads_accepted_updates_and_restores_previous_rows_after_rollback() {
    async fn check(address: SocketAddr, price: u64, utilization: u64) {
        let expected = json!([1, 5, 15, 60].map(|minutes| json!({
            "minutes": minutes, "min_gas_price": price, "utilization": utilization,
        })));
        for path in ["/v2/recent-gas-prices", "/v3/recent-gas-prices"] {
            let (status, rows) = within(super::staging::query(address, path)).await;
            assert_eq!(status, 200, "{path}");
            assert_eq!(rows, expected, "{path}");
        }
    }

    let lab = lab(false);
    let mut config = lab.config();
    config["http"]["gas_price"] =
        json!({"min_relay_gas_price":17,"reporting_utilization_override":41});
    lab.write("node.json", &config);
    let original = stage(&lab).unwrap();
    let (running, address) = start(original.clone()).await;
    check(address, 17, 41).await;
    // An empty genesis has no observed gas or utilization. Changes affect
    // reporting on the same listener without altering the observation cache.
    for (fields, price, utilization) in [
        (json!({"min_relay_gas_price":9}), 9, 41),
        (json!({"min_relay_gas_price":0}), 0, 0),
        (json!({}), 0, 0),
        (json!({"min_relay_gas_price":17}), 17, 41),
        (json!({"min_relay_gas_price":9}), 9, 41),
    ] {
        patch(&running, json!({"http":{"gas_price":fields}}));
        check(address, price, utilization).await;
    }
    let storage = running.storage().clone();
    let client = storage.configuration();
    let mut transition = client.begin_transition().unwrap();
    // The file changes utilization only. Its original price cannot replace
    // the price that was accepted while the first listener was running.
    config["http"]["gas_price"]["reporting_utilization_override"] = json!(73);
    lab.write("node.json", &config);
    let candidate = stage(&lab).unwrap();
    let bound = candidate
        .clone()
        .bind_reload(&storage, &transition)
        .unwrap();
    stop(running).await;
    let mut running = bound.activate().unwrap().launch().unwrap();
    let address = within(running.start_http()).await.unwrap()[0]
        .status()
        .address;
    check(address, 9, 41).await;
    within(running.apply_reload(&original, &candidate, &mut transition))
        .await
        .unwrap();
    check(address, 9, 73).await;
    assert_eq!(
        client.snapshot().unwrap().configuration.user_map()["http"]["gas_price"],
        json!({"min_relay_gas_price":9,"reporting_utilization_override":73})
    );
    stop(running).await;
    transition.prepare_rollback().unwrap();
    let mut recovered = original
        .bind_reload(&storage, &transition)
        .unwrap()
        .activate()
        .unwrap()
        .launch()
        .unwrap();
    let address = within(recovered.start_http()).await.unwrap()[0]
        .status()
        .address;
    within(recovered.recover_reload(&mut transition))
        .await
        .unwrap();
    transition.commit().unwrap();
    check(address, 9, 41).await;
    assert_eq!(
        client.snapshot().unwrap().configuration.user_map()["http"]["gas_price"],
        json!({"min_relay_gas_price":9,"reporting_utilization_override":41})
    );
    stop(recovered).await;
}
