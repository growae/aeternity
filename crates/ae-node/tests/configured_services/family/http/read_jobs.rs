use super::*;
use ae_node::http::{Target, test_support::ReadProbe};

fn prepared(lab: &Lab, policy: Value, rate_environment: Option<&str>) -> node::Prepared {
    let configuration = Configuration::from_value(json!({
        "fork_management":{"network_id":"ae_configured_services"},
        "system":{"offline_mode":true,"custom_prefunded_accs_file":"alloc.json"},
        "chain":{"hard_forks":{"1":0,"6":1},"consensus":{"0":{"type":"on_demand"}}},
        "http":{"cache":{"enabled":false}}, "regulators":{"http_read":policy}
    }))
    .unwrap();
    let effective = if let Some(rate) = rate_environment {
        configuration
            .with_environment(&[("AE__REGULATORS__HTTP_READ__RATE".into(), rate.into())].into())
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
fn configured(probe: &ReadProbe) -> Config {
    Config {
        read_probe: probe.clone(),
        timeout: Duration::from_secs(5),
        ..config()
    }
}
async fn queue(probe: &ReadProbe, active: usize, waiting: usize) {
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
async fn post_list(address: SocketAddr, body: &str) -> (u16, Value) {
    let (status, _, bytes) = request(address, &format!(
        "POST /network/list HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}", body.len()
    )).await;
    (status, serde_json::from_slice(&bytes).unwrap())
}

#[tokio::test]
async fn http_read_queue_is_shared_across_targets_and_releases_before_socket_output() {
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
    let external_probe = ReadProbe::default();
    let rosetta_probe = ReadProbe::default();
    let mut external = configured(&external_probe);
    external.groups.insert("account".into());
    let output = external.output_probe.clone();
    let rosetta = Config {
        target: Target::Rosetta,
        groups: ["Network".into()].into(),
        ..configured(&rosetta_probe)
    };
    let servers = running
        .listen_http_group(vec![external, rosetta], None)
        .await
        .unwrap();
    let (a, b) = (servers[0].status().address, servers[1].status().address);
    let mut held = external_probe.hold_next();
    let first = tokio::spawn(async move { get(a, "/v3/key-blocks/current/height").await });
    within(held.entered()).await.unwrap();
    queue(&external_probe, 1, 0).await;
    assert_eq!(external_probe.status(), rosetta_probe.status());
    // The actual Rosetta schema error must precede a full read queue.
    assert_eq!(post_list(b, "[]").await.0, 400);
    assert_eq!(rosetta_probe.status().unwrap().waiting, 0);
    let second = tokio::spawn(async move { post_list(b, "{}").await });
    queue(&rosetta_probe, 1, 1).await;
    let (status, headers, body) = get(a, "/v3/key-blocks/current/height").await;
    assert_eq!(
        (status, body),
        (503, json!({"reason":"Temporary overload"}))
    );
    assert_eq!(headers["retry-after"], "3");
    // Hash lookups can still reach committed state when http_read is full.
    let owner = api::encode(ApiType::AccountPubkey, payer().public_key().as_ref());
    let genesis = api::encode(ApiType::KeyBlockHash, before.tip.unwrap().as_ref());
    for version in ["v2", "v3"] {
        let path = format!("/{version}/accounts/{owner}/hash/{genesis}");
        let (status, _, account) = get(a, &path).await;
        assert_eq!(status, 200, "{path} {account}");
        assert_eq!(account["id"], owner);
        assert_eq!(account["balance"], 1_000_000_000_000_000_000u64);
    }
    queue(&external_probe, 1, 1).await;
    // Install the output barrier after the overload response has completed.
    let mut writing = output.hold_next();
    assert!(held.release());
    assert_eq!(within(writing.entered()).await.unwrap(), 200);
    let (status, body) = within(second).await.unwrap();
    assert_eq!(status, 200);
    assert_eq!(
        body["network_identifiers"][0]["network"],
        "ae_configured_services"
    );
    queue(&external_probe, 0, 0).await;
    assert!(
        !first.is_finished(),
        "first socket remains held after its queue lease ends"
    );
    assert!(writing.release());
    let (status, _, body) = within(first).await.unwrap();
    assert_eq!((status, body), (200, json!({"height":0})));
    assert_eq!(db.view().unwrap().status(), before);
    let exit = within(running.shutdown()).await.unwrap();
    assert!(exit.status().joined && exit.status().failure.is_none());
    assert!(
        servers
            .iter()
            .all(|s| s.status().joined && s.status().active == 0)
    );
    assert_eq!(
        external_probe.status().unwrap(),
        ae_node::channels::websocket::jobs::Status {
            active: 0,
            waiting: 0,
            closed: true
        }
    );
    assert_eq!(external_probe.status(), rosetta_probe.status());
}

// Yield continuously while the virtual clock is paused: Tokio cannot advance
// it automatically during real loopback I/O. The wall deadline bounds the test.
async fn spin(phase: &str, probe: &ReadProbe, mut complete: impl FnMut() -> bool) {
    let virtual_start = tokio::time::Instant::now();
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !complete() {
        assert!(
            std::time::Instant::now() < deadline,
            "paused-clock HTTP phase timed out: {phase}; queue={:?}; virtual_elapsed={:?}",
            probe.status(),
            virtual_start.elapsed()
        );
        tokio::task::yield_now().await;
    }
}

#[tokio::test]
async fn http_read_rate_uses_captured_environment_and_rearms_after_each_dispatch() {
    let lab = Lab::new();
    // The environment's rate1, not the user's rate9, determines admission.
    let prepared = prepared(
        &lab,
        json!({"counter":0,"rate":9,"max_size":1,"max_time":0}),
        Some("1"),
    );
    let mut running = prepared
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut handle = running.handle();
    ready(&mut handle).await;
    let probe = ReadProbe::default();
    let server = running.listen_http(configured(&probe)).await.unwrap();
    let address = server.status().address;
    tokio::time::pause();
    let first = tokio::spawn(async move { get(address, "/v3/key-blocks/current/height").await });
    spin("first response", &probe, || first.is_finished()).await;
    assert_eq!(first.await.unwrap().0, 200);
    let second = tokio::spawn(async move { get(address, "/v3/key-blocks/current/height").await });
    spin("second request queued", &probe, || {
        probe.status().unwrap().waiting == 1
    })
    .await;
    tokio::time::advance(Duration::from_millis(999)).await;
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
    assert!(!second.is_finished());
    assert_eq!(probe.status().unwrap().waiting, 1);
    // Tokio rounds timer deadlines up to a millisecond. Keep the 999ms
    // no-early assertion above, then allow that one-millisecond wake granularity.
    tokio::time::advance(Duration::from_millis(2)).await;
    spin("second response after rate wake", &probe, || {
        second.is_finished()
    })
    .await;
    assert_eq!(second.await.unwrap().0, 200);
    let third = tokio::spawn(async move { get(address, "/v3/key-blocks/current/height").await });
    spin("third request queued", &probe, || {
        probe.status().unwrap().waiting == 1
    })
    .await;
    tokio::time::advance(Duration::from_millis(999)).await;
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
    assert!(!third.is_finished());
    assert_eq!(probe.status().unwrap().waiting, 1);
    // Apply the same timer-wheel allowance after the next actual dispatch.
    tokio::time::advance(Duration::from_millis(2)).await;
    spin("third response after rearmed rate wake", &probe, || {
        third.is_finished()
    })
    .await;
    assert_eq!(third.await.unwrap().0, 200);
    assert_eq!(
        (
            probe.status().unwrap().active,
            probe.status().unwrap().waiting
        ),
        (0, 0)
    );
    tokio::time::resume();
    assert!(within(running.shutdown()).await.unwrap().status().joined);
    assert!(probe.status().unwrap().closed);
}

#[tokio::test]
async fn http_read_bind_failure_and_shutdown_leave_no_queue_or_callback_owner() {
    let lab = Lab::new();
    let prepared = prepared(
        &lab,
        json!({"counter":1,"rate":0,"max_size":1,"max_time":0}),
        None,
    );
    let mut running = prepared
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut handle = running.handle();
    ready(&mut handle).await;
    let occupied = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let probe = ReadProbe::default();
    let first = configured(&probe);
    let second = Config {
        listen: occupied.local_addr().unwrap(),
        target: Target::Internal,
        ..configured(&probe)
    };
    assert!(
        running
            .listen_http_group(vec![first, second], None)
            .await
            .is_err()
    );
    assert!(
        probe.status().is_none(),
        "failed group published no queue handle"
    );
    assert!(handle.http().is_none());
    let server = running.listen_http(configured(&probe)).await.unwrap();
    let address = server.status().address;
    let mut held = probe.hold_next();
    let raw = b"GET /v3/key-blocks/current/height HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
    let mut first = TcpStream::connect(address).await.unwrap();
    first.write_all(raw).await.unwrap();
    within(held.entered()).await.unwrap();
    let mut second = TcpStream::connect(address).await.unwrap();
    second.write_all(raw).await.unwrap();
    queue(&probe, 1, 1).await;
    let exit = within(running.shutdown()).await.unwrap();
    within(held.cancelled()).await;
    assert!(exit.status().joined && exit.status().failure.is_none());
    assert!(server.status().joined && server.status().active == 0);
    assert_eq!(
        probe.status().unwrap(),
        ae_node::channels::websocket::jobs::Status {
            active: 0,
            waiting: 0,
            closed: true
        }
    );
    drop((first, second, held, occupied));
    drop(TcpListener::bind(address).await.unwrap());
}
