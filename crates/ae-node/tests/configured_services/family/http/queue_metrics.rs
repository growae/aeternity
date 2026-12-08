use super::*;
use ae_node::{
    http::{
        Target,
        test_support::{ReadProbe, UpdateProbe},
    },
    operational_log,
};
use ae_sync::observe::{registry, report, reporter};
use ae_sync::routing::{Name, Part};

fn metric(queue: &str, suffix: &str) -> Name {
    ["ae", "epoch", "aecore", "queues", queue]
        .into_iter()
        .chain(suffix.split('.'))
        .map(Part::atom)
        .collect()
}
fn integer(client: &registry::Client, queue: &str, suffix: &str, point: &str) -> registry::Value {
    let registry::Reading::Values(mut values) = client
        .get_value(
            &metric(queue, suffix),
            &reporter::Points::One(Part::atom(point)),
        )
        .unwrap()
    else {
        panic!("enabled queue metric")
    };
    assert_eq!(values.len(), 1);
    values.remove(0).1
}
async fn queued(probe: &ReadProbe, active: usize, waiting: usize) {
    within(async {
        while probe.status().unwrap().active != active || probe.status().unwrap().waiting != waiting
        {
            tokio::task::yield_now().await;
        }
    })
    .await;
}
async fn post(address: SocketAddr, path: &str, body: &str) -> u16 {
    request(address, &format!("POST {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}", body.len())).await.0
}

#[tokio::test]
async fn http_queue_outcomes_reach_real_registry_routing_reporter_and_joined_optional_services() {
    let lab = Lab::new();
    let udp = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let cfg = Configuration::from_value(json!({
        "fork_management":{"network_id":"ae_configured_services"},
        "system":{"offline_mode":true,"custom_prefunded_accs_file":"alloc.json"},
        "chain":{"hard_forks":{"1":0,"6":1},"consensus":{"0":{"type":"on_demand"}}},
        "http":{"cache":{"enabled":false}},
        "regulators":{"http_read":{"counter":1,"rate":0,"max_size":1,"max_time":0},
                      "http_update":{"counter":1,"rate":0,"max_size":1,"max_time":0}},
        "monitoring":{"active":true,"publisher":{"pubkey":api::encode(ApiType::AccountPubkey, &payer().public_key().0),
            "privkey":"","autostart":false,"amount":20000,"ttl":2,"interval":3600000}},
        "metrics":{"host":"127.0.0.1","port":udp.local_addr().unwrap().port(),"rules":[
            {"name":"ae.**","actions":"none"}
        ]}
    })).unwrap();
    let ctx = Context::new(Directories {
        home: "release".into(),
        data: "data".into(),
        log: "log".into(),
    })
    .unwrap();
    let resolved = cfg.resolve(&ctx).unwrap();
    let open = configured::Prepared::load(
        &resolved,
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
    let mut prepared = node::Prepared::new(open, Default::default()).unwrap();
    let mut settings = commands(&lab);
    prepared
        .configure_metrics(&resolved, &mut settings)
        .unwrap();
    let logger = operational_log::Owner::open(
        operational_log::Settings {
            root: lab.0.join("queue-metrics"),
            level: None,
            hwm: None,
            history_layout: None,
        },
        operational_log::Limits {
            console: false,
            ..Default::default()
        },
    )
    .unwrap();
    let log = logger.handle();
    prepared
        .configure_metrics_output(Some(Box::new(log.metrics_output())))
        .unwrap();
    let mut running = prepared
        .launch(settings, || Ok(Default::default()))
        .unwrap();
    let mut handle = running.handle();
    ready(&mut handle).await;
    let export = handle.metrics().unwrap();
    let store = export.store().unwrap();
    let client = export.registry().unwrap();
    let reporter = export.reporter().unwrap();
    // Stop and join the periodic callback before installing live queue routes.
    // Any earlier reports were filtered; drain their actual pipeline prefix.
    within(reporter.enable("aec_metrics_main".into(), false).unwrap())
        .await
        .unwrap();
    let input = export.input().unwrap();
    within(async {
        while input.info().pending != 0 || export.info().outstanding != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    let monitor = handle.monitoring().unwrap();
    within(async {
        while monitor.status().revision.is_none() {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert_eq!(monitor.status().metric_errors, 0);
    assert_eq!(
        store.histogram_usage().workers,
        27,
        "8 predefined +15 monitor +4 HTTP"
    );
    let routing = handle
        .pow()
        .unwrap()
        .workers()
        .unwrap()
        .bindings()
        .routing
        .unwrap()
        .current()
        .unwrap();
    let live_rules = Configuration::from_value(json!({"metrics":{"rules":[
        {"name":"ae.**","actions":"none"},
        {"name":"ae.epoch.aecore.queues.http_read.accepted","datapoints":"value","actions":"send"},
        {"name":"ae.epoch.aecore.queues.http_update.accepted","datapoints":"value","actions":"log"}
    ]}}))
    .unwrap();
    let rules =
        ae_node::configuration::metrics::Metrics::resolve(&live_rules.resolve(&ctx).unwrap())
            .unwrap()
            .rules;
    within(routing.check_config(rules).unwrap()).await.unwrap();
    assert!(export.same_owner(&handle.metrics().unwrap()));
    assert!(std::sync::Arc::ptr_eq(
        &store,
        &handle.metrics().unwrap().store().unwrap()
    ));
    let reads = ReadProbe::default();
    let updates = UpdateProbe::default();
    let external = Config {
        groups: ["external".into()].into(),
        read_probe: reads.clone(),
        update_probe: updates.clone(),
        timeout: Duration::from_secs(5),
        ..config()
    };
    let rosetta_reads = ReadProbe::default();
    let rosetta = Config {
        target: Target::Rosetta,
        groups: ["Network".into()].into(),
        read_probe: rosetta_reads.clone(),
        timeout: Duration::from_secs(5),
        ..config()
    };
    let servers = running
        .listen_http_group(vec![external, rosetta], None)
        .await
        .unwrap();
    let (a, b) = (servers[0].status().address, servers[1].status().address);
    let mut held = reads.hold_next();
    let first = tokio::spawn(async move { get(a, "/v3/key-blocks/current/height").await });
    within(held.entered()).await.unwrap();
    assert_eq!(
        integer(&client, "http_read", "accepted", "value"),
        registry::Value::Integer(1.into()),
        "recorded before callback"
    );
    assert_eq!(post(b, "/network/list", "[]").await, 400);
    let second = tokio::spawn(async move { post(b, "/network/list", "{}").await });
    queued(&reads, 1, 1).await;
    assert_eq!(get(a, "/v3/key-blocks/current/height").await.0, 503);
    assert_eq!(
        integer(&client, "http_read", "rejected", "value"),
        registry::Value::Integer(1.into())
    );
    // Native n counts calculation samples, not updates: one slot mean plus
    // min/max for this single wait. Exact outcome counters stay independent.
    assert_eq!(
        integer(&client, "http_read", "accepted.wait", "n"),
        registry::Value::Integer(3.into())
    );
    // Third ordinary callback can enter the independent update queue.
    assert_eq!(get(a, "/v3/currency").await.0, 200);
    assert_eq!(
        integer(&client, "http_update", "accepted", "value"),
        registry::Value::Integer(1.into())
    );
    assert!(held.release());
    assert_eq!(within(first).await.unwrap().0, 200);
    assert_eq!(within(second).await.unwrap(), 200);
    queued(&reads, 0, 0).await;
    assert_eq!(
        integer(&client, "http_read", "accepted", "value"),
        registry::Value::Integer(2.into())
    );
    // These two real waits can share a 10ms slot or occupy two slots. No
    // fourth-in-slot extra is added: native n is therefore 3 or 4, not a fixed
    // updates-plus-two invariant. The accepted outcome counter is exactly 2.
    let samples = integer(&client, "http_read", "accepted.wait", "n");
    assert!(
        [
            registry::Value::Integer(3.into()),
            registry::Value::Integer(4.into())
        ]
        .contains(&samples),
        "two waits occupy one or two slots: {samples:?}"
    );
    let mut held_update = updates.hold_next();
    let first_update = tokio::spawn(async move { get(a, "/v3/currency").await });
    within(held_update.entered()).await.unwrap();
    let second_update = tokio::spawn(async move { get(a, "/v3/currency").await });
    within(async {
        while updates.status().unwrap().waiting != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert_eq!(
        post(a, "/v3/transactions", "{}").await,
        400,
        "schema precedes update ask"
    );
    assert_eq!(get(a, "/v3/currency").await.0, 503);
    assert!(held_update.release());
    assert_eq!(within(first_update).await.unwrap().0, 200);
    assert_eq!(within(second_update).await.unwrap().0, 200);
    assert_eq!(
        integer(&client, "http_update", "accepted", "value"),
        registry::Value::Integer(3.into())
    );
    assert_eq!(
        integer(&client, "http_update", "rejected", "value"),
        registry::Value::Integer(1.into())
    );
    assert_eq!(
        integer(&client, "http_update", "rejected.wait", "n"),
        registry::Value::Integer(3.into())
    );
    // Report actual stored outcomes, with opposite routing actions. A missing
    // routing catalog entry defaults to both destinations and fails this proof.
    within(
        reporter
            .add(reporter::Config {
                name: "queue-outcomes".into(),
                intervals: vec![reporter::NamedInterval {
                    name: "manual".into(),
                    period: reporter::Period::Manual,
                    delay_ms: 0,
                }],
                ..Default::default()
            })
            .unwrap(),
    )
    .await
    .unwrap();
    for queue in ["http_read", "http_update"] {
        within(
            reporter
                .subscribe(
                    reporter::Subscription {
                        reporter: "queue-outcomes".into(),
                        metric: reporter::Selector::Metric(metric(queue, "accepted")),
                        points: reporter::Points::One(Part::atom("value")),
                        retry: true,
                        extra: report::Extra::Undefined,
                    },
                    reporter::Interval::Named("manual".into()),
                )
                .unwrap(),
        )
        .await
        .unwrap();
    }
    let before = input.info();
    within(
        reporter
            .trigger("queue-outcomes".into(), "manual".into())
            .unwrap(),
    )
    .await
    .unwrap();
    within(async {
        while input.info().sent < before.sent + 1 || input.info().logged < before.logged + 1 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    let after = input.info();
    assert_eq!(
        (after.sent - before.sent, after.logged - before.logged),
        (1, 1)
    );
    let mut packet = [0; 256];
    let n = within(udp.recv(&mut packet)).await.unwrap();
    assert_eq!(
        &packet[..n],
        b"ae.epoch.aecore.queues.http_read.accepted.value:2|g"
    );
    within(log.flush()).await.unwrap();
    assert_eq!(
        std::fs::read(log.settings().root.join("aeternity_metrics.log")).unwrap(),
        b"ae.epoch.aecore.queues.http_update.accepted.value:3|g\n"
    );
    assert!(std::sync::Arc::ptr_eq(
        &store,
        &handle.metrics().unwrap().store().unwrap()
    ));
    // A second real routing configuration must not reset registered values or
    // reinstall their probes. It changes output policy, not queue ownership.
    within(routing.check_config(vec![]).unwrap()).await.unwrap();
    assert_eq!(
        integer(&client, "http_read", "accepted", "value"),
        registry::Value::Integer(2.into())
    );
    assert_eq!(
        integer(&client, "http_update", "accepted", "value"),
        registry::Value::Integer(3.into())
    );
    assert_eq!(store.histogram_usage().workers, 27);
    assert!(export.same_owner(&handle.metrics().unwrap()));
    let exit = within(running.shutdown()).await.unwrap();
    assert!(exit.status().joined && exit.status().failure.is_none());
    assert!(monitor.status().joined);
    assert!(client.info().joined && export.info().joined && input.info().joined);
    assert_eq!(store.histogram_usage().workers, 0);
    assert!(
        servers
            .iter()
            .all(|s| s.status().joined && s.status().active == 0)
    );
    assert!(within(logger.shutdown()).await.unwrap().joined);
}
