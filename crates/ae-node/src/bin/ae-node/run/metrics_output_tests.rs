use super::*;
use ae_node::operational_log::Level;
use ae_sync::{
    observe::{registry, report, reporter},
    routing::Part,
};

async fn sample(active: &Active, receiver: &tokio::net::UdpSocket, n: i64, accepted: bool) {
    let handle = active.running.as_ref().unwrap().handle();
    let metrics = handle.metrics().unwrap();
    within(async {
        while !metrics.info().ready {
            tokio::task::yield_now().await;
        }
    })
    .await;
    let registry = metrics.registry().unwrap();
    // Each full release activation has its own registry. A rejected reload
    // retains it; ordinary HTTP callbacks must bind the current one.
    let name_read: Vec<_> = ["ae", "epoch", "aecore", "queues", "http_read", "accepted"]
        .into_iter()
        .map(Part::atom)
        .collect();
    let points_read = reporter::Points::One(Part::atom("value"));
    let registry::Reading::Values(before_read) =
        registry.get_value(&name_read, &points_read).unwrap()
    else {
        panic!("queue counter")
    };
    let registry::Value::Integer(before_read) = &before_read[0].1 else {
        panic!("integer counter")
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let address = handle.http().unwrap().listeners()[0].address;
    let mut socket = within(tokio::net::TcpStream::connect(address))
        .await
        .unwrap();
    within(socket.write_all(b"GET /v3/key-blocks/current/height HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")).await.unwrap();
    let mut response = vec![];
    within(socket.read_to_end(&mut response)).await.unwrap();
    assert!(
        response.starts_with(b"HTTP/1.1 200"),
        "{}",
        String::from_utf8_lossy(&response)
    );
    assert_eq!(
        registry.get_value(&name_read, &points_read).unwrap(),
        registry::Reading::Values(vec![(
            Part::atom("value"),
            registry::Value::Integer(before_read + 1)
        )])
    );
    assert_eq!(metrics.store().unwrap().histogram_usage().workers, 24);

    let name = vec![Part::atom(format!("release_metric_{n}"))];
    registry
        .create(&name, registry::Kind::Counter, true)
        .unwrap()
        .await
        .unwrap();
    registry
        .update(&name, &registry::Value::Integer(n.into()))
        .unwrap();
    let points = reporter::Points::One(Part::atom("value"));
    assert_eq!(
        registry.get_value(&name, &points).unwrap(),
        registry::Reading::Values(vec![(
            Part::atom("value"),
            registry::Value::Integer(n.into())
        )])
    );
    // An ordinary manual reporter reads the real registry. Its metric is outside
    // the application's ae prefix, so the periodic application subscription does
    // not produce duplicate samples or require timer sleeps.
    let reporter = metrics.reporter().unwrap();
    let reporter_name = format!("release_reporter_{n}");
    reporter
        .add(reporter::Config {
            name: reporter_name.clone(),
            intervals: vec![reporter::NamedInterval {
                name: "manual".into(),
                period: reporter::Period::Manual,
                delay_ms: 0,
            }],
            ..Default::default()
        })
        .unwrap()
        .await
        .unwrap();
    reporter
        .subscribe(
            reporter::Subscription {
                reporter: reporter_name.clone(),
                metric: reporter::Selector::Metric(name.clone()),
                points: points.clone(),
                retry: true,
                extra: report::Extra::Undefined,
            },
            reporter::Interval::Named("manual".into()),
        )
        .unwrap()
        .await
        .unwrap();
    let input = metrics.input().unwrap();
    let before = input.info();
    reporter
        .trigger(reporter_name.clone(), "manual".into())
        .unwrap()
        .await
        .unwrap();
    let mut bytes = [0u8; 512];
    let (length, _) = within(receiver.recv_from(&mut bytes)).await.unwrap();
    assert_eq!(
        &bytes[..length],
        format!("release_metric_{n}.value:{n}|g").as_bytes()
    );
    within(async {
        loop {
            let info = input.info();
            if info.logged + info.suppressed_log == before.logged + before.suppressed_log + 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    let after = input.info();
    assert_eq!(after.logged - before.logged, u64::from(accepted));
    assert_eq!(
        after.suppressed_log - before.suppressed_log,
        u64::from(!accepted)
    );
    assert_eq!(after.skipped_log - before.skipped_log, 0);
    assert_eq!(after.sent - before.sent, 1);
    assert_eq!(
        registry.get_value(&name, &points).unwrap(),
        registry::Reading::Values(vec![(
            Part::atom("value"),
            registry::Value::Integer(n.into())
        )])
    );
    reporter.remove(reporter_name).unwrap().await.unwrap();
}

#[tokio::test]
async fn release_metrics_binding_keeps_registry_and_statsd_through_committed_rejected_and_recovered_logging_policy()
 {
    let fixture = Fixture::new();
    let receiver = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let (account, _) = identity(96);
    fixture.write(
        "alloc.json",
        &json!({account.clone():1_000_000_000_000_000_000u64}),
    );
    fixture.write("profile.json", &profile::default_value());
    let mut config = json!({
        "fork_management":{"network_id":"ae_application_tests"},
        "system":{"dev_mode":false,"offline_mode":true,"custom_prefunded_accs_file":"alloc.json"},
        "chain":{"persist":false,"hard_forks":{"1":0,"6":1},"consensus":{"0":{"type":"on_demand"}}},
        "mining":{"strictly_follow_top":true,"autostart":false,"beneficiary":account,"cuckoo":{"miners":[]}},
        "keys":{"dir":"keys","peer_password":"local-test"},"include_default_peers":false,
        "sync":{"listen_address":"127.0.0.1","port":0,"max_outbound":0,"upnp_enabled":false,"peer_analytics":false},
        "metrics":{"host":"127.0.0.1","port":receiver.local_addr().unwrap().port(),"rules":[{"name":"ae.**","actions":"none"}]},
        "websocket":{"channel":{"port":0}},
        "http":{"external":{"listen_address":"127.0.0.1","port":0},"internal":{"port":0},"rosetta":{"port":0},"rosetta_offline":{"port":0}},
        "logging":{"level":"info","hwm":50}
    });
    fixture.write("node.json", &config);
    let executable = std::env::current_exe().unwrap();
    let application::command::Command::Run(arguments) = application::command::Command::parse(
        [
            "--config",
            "node.json",
            "--execution-profile",
            "profile.json",
            "--database",
            "chain",
            "--resource-dir",
            "resources",
            "--release-home",
            ".",
        ]
        .map(OsString::from)
        .into_iter()
        .chain([
            OsString::from("--dry-run-worker"),
            executable.as_os_str().into(),
        ]),
    )
    .unwrap() else {
        panic!("runtime arguments")
    };
    let launch = Launch {
        arguments: *arguments,
        cwd: fixture.0.clone(),
        environment: BTreeMap::from([(OsString::from("HOME"), fixture.0.as_os_str().into())]),
        executable,
        logging: Default::default(),
    };
    let mut plan = launch
        .arguments
        .clone()
        .stage(&launch.cwd, &launch.environment, &launch.executable)
        .unwrap();
    let mut logger = None;
    logging::prepare(&launch, &mut logger, &plan).unwrap();
    let log = launch.logging.get().unwrap().clone();
    let root = log.settings().root;
    assert_eq!(root, fixture.0.join("./log"));
    let mut prepared = plan.clone().open().unwrap();
    logging::bind(&launch, &mut prepared).unwrap();
    let mut running = prepared.launch().unwrap();
    within(running.start_http()).await.unwrap();
    let mut active = Active::new(running);
    active.accepted(&launch);
    let mut owner = control::Owner::new();
    owner.ready().unwrap();
    let progress = Progress::default();
    let shutdown = std::future::pending::<()>();
    tokio::pin!(shutdown);
    let mut transition = Transition {
        launch: &launch,
        owner: &mut owner,
        control: None,
        progress: &progress,
        shutdown: shutdown.as_mut(),
    };

    sample(&active, &receiver, 1, true).await;
    let first_metrics = active.running.as_ref().unwrap().handle().metrics().unwrap();
    config["logging"] = json!({"level":"error","hwm":70});
    fixture.write("node.json", &config);
    assert!(
        within(transition.reload(&mut active, &mut plan, &Default::default()))
            .await
            .unwrap()
    );
    assert_eq!(log.settings().level, Some(Level::Error));
    assert_eq!(log.settings().root, root);
    let applied_metrics = active.running.as_ref().unwrap().handle().metrics().unwrap();
    assert!(first_metrics.registry().unwrap().info().joined);
    assert!(!first_metrics.same_owner(&applied_metrics));
    sample(&active, &receiver, 2, false).await;
    let applied = log.settings();
    config["logging"]["level"] = json!("unsupported");
    fixture.write("node.json", &config);
    assert!(
        within(transition.reload(&mut active, &mut plan, &Default::default()))
            .await
            .unwrap()
    );
    assert_eq!(log.settings(), applied);
    let retained_metrics = active.running.as_ref().unwrap().handle().metrics().unwrap();
    assert!(applied_metrics.same_owner(&retained_metrics));
    assert!(std::sync::Arc::ptr_eq(
        &applied_metrics.store().unwrap(),
        &retained_metrics.store().unwrap()
    ));
    sample(&active, &receiver, 3, false).await;
    let occupied = std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).unwrap();
    config["logging"] = json!({"level":"debug"});
    config["http"]["external"]["port"] = json!(occupied.local_addr().unwrap().port());
    fixture.write("node.json", &config);
    assert!(
        within(transition.reload(&mut active, &mut plan, &Default::default()))
            .await
            .unwrap()
    );
    assert_eq!(log.settings(), applied);
    assert_eq!(plan.logging().unwrap(), applied);
    let recovered_metrics = active.running.as_ref().unwrap().handle().metrics().unwrap();
    assert!(retained_metrics.registry().unwrap().info().joined);
    assert!(!retained_metrics.same_owner(&recovered_metrics));
    sample(&active, &receiver, 4, false).await;
    drop(occupied);
    config["http"]["external"]["port"] = json!(0);
    config["logging"] = json!({});
    fixture.write("node.json", &config);
    assert!(
        within(transition.reload(&mut active, &mut plan, &Default::default()))
            .await
            .unwrap()
    );
    assert_eq!(log.settings().level, None);
    assert_eq!(log.settings().root, root);
    sample(&active, &receiver, 5, true).await;
    let old_metrics = active.running.as_ref().unwrap().handle().metrics().unwrap();
    let old_input = old_metrics.input().unwrap();
    assert!(!within(transition.stop(&mut active, false)).await.unwrap());
    assert!(old_metrics.info().joined);
    assert!(old_input.info().joined);
    assert!(old_metrics.registry().unwrap().info().joined);
    assert!(old_metrics.reporter().unwrap().info().joined);
    owner.close();
    let status = within(logger.take().unwrap().shutdown()).await.unwrap();
    assert!(status.joined && !status.running && !status.accepting);
    assert_eq!(
        std::fs::read(root.join("aeternity_metrics.log")).unwrap(),
        b"release_metric_1.value:1|g\nrelease_metric_5.value:5|g\n"
    );
}
