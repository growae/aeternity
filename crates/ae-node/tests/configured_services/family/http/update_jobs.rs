use super::*;
use ae_node::http::{Target, test_support::UpdateProbe};

fn prepared(lab: &Lab, policy: Value, rate_environment: Option<&str>) -> node::Prepared {
    with_regulators(lab, json!({"http_update":policy}), rate_environment)
}
pub(super) fn with_regulators(
    lab: &Lab,
    regulators: Value,
    rate_environment: Option<&str>,
) -> node::Prepared {
    let configuration = Configuration::from_value(json!({
        "fork_management":{"network_id":"ae_configured_services"},
        "system":{"offline_mode":true,"custom_prefunded_accs_file":"alloc.json"},
        "chain":{"hard_forks":{"1":0,"6":1},"consensus":{"0":{"type":"on_demand"}}},
        "http":{"cache":{"enabled":false},"internal":{"debug_endpoints":true}}, "regulators":regulators
    }))
    .unwrap();
    let effective = if let Some(rate) = rate_environment {
        configuration
            .with_environment(&[("AE__REGULATORS__HTTP_UPDATE__RATE".into(), rate.into())].into())
            .unwrap()
    } else {
        configuration
    };
    let context = Context::new(Directories {
        home: "release".into(),
        data: "data".into(),
        log: "log".into(),
    })
    .unwrap();
    let open = configured::Prepared::load(
        &effective.resolve(&context).unwrap(),
        None,
        &lab.0,
        &empty(),
        &Specification::from_value(&profile::default_value()).unwrap(),
        Default::default(),
        &6_000_000u64.into(),
        Default::default(),
        Default::default(),
    )
    .unwrap()
    .open("chain", Default::default())
    .unwrap();
    node::Prepared::new(open, Default::default()).unwrap()
}
fn configured(probe: &UpdateProbe, target: Target) -> Config {
    Config {
        target,
        groups: match target {
            Target::External => ["external".into()].into(),
            Target::Internal => ["internal".into()].into(),
            _ => ["Construction".into(), "Network".into()].into(),
        },
        update_probe: probe.clone(),
        timeout: Duration::from_secs(5),
        ..config()
    }
}
async fn queue(probe: &UpdateProbe, active: usize, waiting: usize) {
    within(async {
        loop {
            let status = probe.status().unwrap();
            assert!(!status.closed, "{status:?}");
            if (status.active, status.waiting) == (active, waiting) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
}
fn wire(path: &str, body: &Value) -> String {
    let body = body.to_string();
    format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
}
async fn post(address: SocketAddr, path: &str, body: &Value) -> (u16, Value) {
    let (status, _, bytes) = request(address, &wire(path, body)).await;
    (status, serde_json::from_slice(&bytes).unwrap())
}
fn derive() -> Value {
    json!({"network_identifier":{"blockchain":"aeternity","network":"ae_configured_services"},
        "public_key":{"curve_type":"edwards25519","hex_bytes":hex::encode(payer().public_key().as_ref())}})
}

#[tokio::test]
async fn http_update_queue_is_shared_schema_first_and_independent_of_reads_and_socket_output() {
    let lab = Lab::new();
    let prepared = prepared(
        &lab,
        json!({"counter":1,"rate":0,"max_size":1,"max_time":0}),
        None,
    );
    let db = prepared.configured().chain().database().clone();
    let before = db.view().unwrap().status();
    let mut running = prepared
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut handle = running.handle();
    ready(&mut handle).await;
    let (a_probe, b_probe, c_probe) = (
        UpdateProbe::default(),
        UpdateProbe::default(),
        UpdateProbe::default(),
    );
    let external = configured(&a_probe, Target::External);
    let output = external.output_probe.clone();
    let servers = running
        .listen_http_group(
            vec![
                external,
                configured(&b_probe, Target::Rosetta),
                configured(&c_probe, Target::Internal),
            ],
            Some(ae_node::http::DryRunConfig::new(
                env!("CARGO_BIN_EXE_ae-dry-run-worker").into(),
                lab.0.join("dry-run-not-launched"),
            )),
        )
        .await
        .unwrap();
    let (a, b, c) = (
        servers[0].status().address,
        servers[1].status().address,
        servers[2].status().address,
    );
    let mut held = a_probe.hold_next();
    let first = tokio::spawn(async move { get(a, "/v3/currency").await });
    within(held.entered()).await.unwrap();
    queue(&a_probe, 1, 0).await;
    assert_eq!(a_probe.status(), b_probe.status());
    assert_eq!(a_probe.status(), c_probe.status());
    // Actual body/query validation precedes the occupied update queue.
    assert_eq!(post(a, "/v3/transactions", &json!({})).await.0, 400);
    assert_eq!(post(b, "/construction/derive", &json!({})).await.0, 400);
    // Actual direct HTTP dry-run wiring validates schema before named admission.
    // The configured executable is checked only as metadata in this test.
    assert_eq!(post(a, "/v3/dry-run", &json!({})).await.0, 400);
    assert_eq!(get(c, "/v3/debug/names/commitment-id").await.0, 400);
    queue(&a_probe, 1, 0).await;
    // The separate read queue continues, including the Rosetta worker branch.
    assert_eq!(
        get(a, "/v3/key-blocks/current/height").await.2,
        json!({"height":0})
    );
    assert_eq!(post(b, "/network/list", &json!({})).await.0, 200);
    let second = tokio::spawn(async move { post(b, "/construction/derive", &derive()).await });
    queue(&b_probe, 1, 1).await;
    // Both occupied slots force the real Service::submit dispatch guard to
    // refuse before capture or disposable-child execution, even for valid input.
    let (status, headers, body) = request(a, &wire("/v3/dry-run", &json!({"txs":[]}))).await;
    assert_eq!(status, 503);
    assert_eq!(headers["retry-after"], "3");
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({"reason":"Temporary overload"})
    );
    queue(&a_probe, 1, 1).await;
    let (status, headers, body) = get(c, "/v3/debug/accounts/node").await;
    assert_eq!(
        (status, body),
        (503, json!({"reason":"Temporary overload"}))
    );
    assert_eq!(headers["retry-after"], "3");
    // The same genesis account uses different queues by hash and by height.
    let owner = api::encode(ApiType::AccountPubkey, payer().public_key().as_ref());
    let genesis = api::encode(ApiType::KeyBlockHash, before.tip.unwrap().as_ref());
    for version in ["v2", "v3"] {
        let path = format!("/{version}/accounts/{owner}");
        let (status, headers, body) = get(a, &format!("{path}/hash/{genesis}")).await;
        assert_eq!(
            (status, body),
            (503, json!({"reason":"Temporary overload"}))
        );
        assert_eq!(headers["retry-after"], "3");
        let (status, _, account) = get(a, &format!("{path}/height/0")).await;
        assert_eq!(status, 200, "{path} {account}");
        assert_eq!(account["id"], owner);
    }
    queue(&a_probe, 1, 1).await;
    let mut writing = output.hold_next();
    assert!(held.release());
    assert_eq!(within(writing.entered()).await.unwrap(), 200);
    let (status, body) = within(second).await.unwrap();
    assert_eq!(status, 200);
    assert_eq!(
        body["address"],
        api::encode(ApiType::AccountPubkey, payer().public_key().as_ref())
    );
    queue(&a_probe, 0, 0).await;
    assert!(!first.is_finished());
    assert!(writing.release());
    assert_eq!(within(first).await.unwrap().0, 200);
    assert_eq!(db.view().unwrap().status(), before);
    assert!(within(running.shutdown()).await.unwrap().status().joined);
    assert!(
        servers
            .iter()
            .all(|s| s.status().joined && s.status().active == 0)
    );
    assert!(a_probe.status().unwrap().closed);
    assert_eq!(a_probe.status(), b_probe.status());
    assert_eq!(a_probe.status(), c_probe.status());
}

#[tokio::test]
async fn http_update_cancelled_mutation_keeps_its_real_acknowledgement_and_joined_lease() {
    let lab = Lab::new();
    let prepared = prepared(
        &lab,
        json!({"counter":1,"rate":0,"max_size":1,"max_time":0}),
        None,
    );
    let tx = transfer(prepared.configured());
    let db = prepared.configured().chain().database().clone();
    let before = db.view().unwrap().status();
    let mut running = prepared
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut handle = running.handle();
    ready(&mut handle).await;
    let pool = handle
        .pow()
        .unwrap()
        .workers()
        .unwrap()
        .bindings()
        .admission
        .current()
        .unwrap()
        .client;
    let submitted = pool.info().submitted;
    let probe = UpdateProbe::default();
    let server = running
        .listen_http(configured(&probe, Target::External))
        .await
        .unwrap();
    let address = server.status().address;
    tokio::time::pause();
    let mut admitted = probe.hold_next();
    let mut acknowledged = probe.hold_submitted();
    let mut socket = paused(TcpStream::connect(address)).await.unwrap();
    paused(
        socket.write_all(
            wire(
                "/v3/transactions",
                &json!({"tx":api::encode(ApiType::Transaction,&tx.encode())}),
            )
            .as_bytes(),
        ),
    )
    .await
    .unwrap();
    paused(admitted.entered()).await.unwrap();
    assert_eq!(
        pool.info().submitted,
        submitted,
        "admission has not fabricated a ticket"
    );
    tokio::time::advance(Duration::from_secs(4)).await;
    assert!(admitted.release());
    paused(acknowledged.entered()).await.unwrap();
    assert_eq!(pool.info().submitted, submitted + 1);
    // Preparation used four of its five seconds. The real ticket starts a
    // fresh five-second acknowledgement window; crossing the old combined
    // deadline must not release this callback's lease.
    tokio::time::advance(Duration::from_secs(2)).await;
    for _ in 0..32 {
        tokio::task::yield_now().await;
    }
    assert_eq!(probe.status().unwrap().active, 1);
    assert!(!server.status().joined);
    tokio::time::resume();
    // This is the real durable pool effect while the actual ticket remains
    // owned by the callback; the probe never supplies its result.
    let hash = api::encode(ApiType::TxHash, tx.hash().as_ref());
    within(async {
        loop {
            if get(address, &format!("/v3/transactions/{hash}")).await.0 == 200 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    drop(socket);
    let waiting = tokio::spawn(async move { get(address, "/v3/currency").await });
    queue(&probe, 1, 1).await;
    assert_eq!(pool.info().submitted, submitted + 1);
    server.request_shutdown();
    within(async {
        while !probe.status().unwrap().closed {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert_eq!(probe.status().unwrap().active, 1);
    assert!(
        !server.status().joined,
        "accepted mutation callback is still owned"
    );
    assert!(acknowledged.release());
    // The queued read may be cancelled with its connection by group shutdown.
    // Its task is joined below without asserting a response was delivered.
    waiting.abort();
    let _ = waiting.await;
    let exit = within(running.shutdown()).await.unwrap();
    assert!(exit.status().joined && exit.status().failure.is_none());
    assert!(server.status().joined);
    assert_eq!(
        (
            probe.status().unwrap().active,
            probe.status().unwrap().waiting
        ),
        (0, 0)
    );
    assert_eq!(pool.info().submitted, submitted + 1);
    assert_eq!(db.view().unwrap().status(), before);
    assert!(db.pool_view().unwrap().revision() > 0);
}

async fn paused<F: std::future::Future>(future: F) -> F::Output {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    tokio::pin!(future);
    loop {
        tokio::select! {
            value = &mut future => return value,
            _ = tokio::task::yield_now() => assert!(std::time::Instant::now() < deadline),
        }
    }
}

// Keep real loopback I/O progressing while preventing automatic virtual-time jumps.
async fn spin(mut done: impl FnMut() -> bool) {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !done() {
        assert!(std::time::Instant::now() < deadline);
        tokio::task::yield_now().await;
    }
}
#[tokio::test]
async fn http_update_rate_environment_and_queue_expiration_do_not_change_read_policy() {
    let lab = Lab::new();
    let prepared = prepared(
        &lab,
        json!({"counter":0,"rate":9,"max_size":1,"max_time":10}),
        Some("1"),
    );
    let mut running = prepared
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut handle = running.handle();
    ready(&mut handle).await;
    let probe = UpdateProbe::default();
    let server = running
        .listen_http(configured(&probe, Target::External))
        .await
        .unwrap();
    let address = server.status().address;
    tokio::time::pause();
    let first = tokio::spawn(async move { get(address, "/v3/currency").await });
    spin(|| first.is_finished()).await;
    assert_eq!(first.await.unwrap().0, 200);
    let second = tokio::spawn(async move { get(address, "/v3/currency").await });
    spin(|| probe.status().unwrap().waiting == 1).await;
    tokio::time::advance(Duration::from_millis(10)).await;
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
    assert!(!second.is_finished(), "strict native age comparison");
    // Strict expiry is 10ms + 1us; allow the timer wheel to round up to its next millisecond.
    tokio::time::advance(Duration::from_millis(2)).await;
    spin(|| second.is_finished()).await;
    let (status, headers, body) = second.await.unwrap();
    assert_eq!(
        (status, body),
        (503, json!({"reason":"Temporary overload"}))
    );
    assert_eq!(headers["retry-after"], "3");
    tokio::time::advance(Duration::from_millis(989)).await;
    let third = tokio::spawn(async move { get(address, "/v3/currency").await });
    spin(|| third.is_finished()).await;
    assert_eq!(third.await.unwrap().0, 200);
    tokio::time::resume();
    assert_eq!(get(address, "/v3/key-blocks/current/height").await.0, 200);
    assert!(within(running.shutdown()).await.unwrap().status().joined);
    assert!(probe.status().unwrap().closed);
}
