use super::*;

async fn peer(path: &Path, args: &[&str]) -> Response {
    let arguments = [
        OsString::from("--socket"),
        path.as_os_str().to_owned(),
        OsString::from("peers"),
    ]
    .into_iter()
    .chain(args.iter().map(OsString::from));
    within(execute(Arguments::parse(arguments).unwrap()))
        .await
        .unwrap()
}
async fn expect(path: &Path, args: &[&str], expected: &str) {
    within(async {
        loop {
            let response = peer(path, args).await;
            if response == ok(expected) {
                break;
            }
            assert!(response.success, "{response:?}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
}
fn id(n: u8) -> String {
    api::encode(ApiType::PeerPubkey, &[n; 32])
}
fn address(n: u8) -> String {
    format!(
        "aenode://{}@{}:{}",
        id(n),
        if n == 2 { "localhost" } else { "127.0.0.1" },
        4300 + u16::from(n)
    )
}
#[tokio::test]
async fn peer_admin_owns_resolution_lists_blocks_and_current_network_generation() {
    for kind in ["on_demand", "pow_cuckoo"] {
        let lab = Lab::new();
        let p = prepare(lab.services(kind, json!({}), Default::default()));
        let database = p.configured().chain().database().clone();
        let mut settings = if kind == "on_demand" {
            commands(&lab)
        } else {
            cuckoo(&lab)
        };
        match &mut settings {
            node::Settings::OnDemand(s) => s.config.workers.admission.requests = 4,
            node::Settings::Cuckoo(s) => s.config.workers.admission.requests = 4,
            _ => unreachable!(),
        }
        let running = p.launch(settings, || Ok(Default::default())).unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        let mut connections = h.connections().unwrap();
        let mut old = connection_ready(&mut connections, 1).await;
        while !old.network.status().ready {
            old.network.changed().await.unwrap();
        }
        let directory = socket::Directory::new();
        let path = directory.path();
        let server = Listener::bind(&path).unwrap().start(h.clone());
        for list in ["connected", "verified", "unverified", "blocked"] {
            assert_eq!(peer(&path, &["list", list]).await, ok("\n"));
            assert_eq!(peer(&path, &["list", list, "-c"]).await, ok("0\n"));
        }
        let pool = h
            .pow()
            .unwrap()
            .workers()
            .unwrap()
            .bindings()
            .admission
            .current()
            .unwrap()
            .client;
        let mut held = Vec::new();
        for _ in 0..4 {
            held.push(pool.policy_settings(1024).unwrap().await.unwrap());
        }
        assert!(pool.policy_settings(1024).is_err());
        assert_eq!(peer(&path, &["list", "connected", "-c"]).await, ok("0\n"));
        drop(held);
        let original = old
            .network
            .metrics()
            .unwrap()
            .wait()
            .await
            .unwrap()
            .registry
            .policy_revision;
        assert_eq!(
            peer(&path, &["block", &address(1), "-t", "0"]).await.text,
            "Admin request timed out before submission\n"
        );
        assert_eq!(
            peer(&path, &["block", "aenode://pp_bad@host:3015", "-t", "0"])
                .await
                .text,
            "Decode error, the address is invalid\n"
        );
        assert_eq!(
            old.network
                .metrics()
                .unwrap()
                .wait()
                .await
                .unwrap()
                .registry
                .policy_revision,
            original
        );
        {
            use ae_p2p::{noise, ping, runtime as net};
            let local = h
                .pow()
                .unwrap()
                .workers()
                .unwrap()
                .bindings()
                .keys
                .unwrap()
                .current()
                .unwrap()
                .peer_identity()
                .unwrap()
                .await
                .unwrap()
                .public_key();
            let remote = noise::Identity::from_secret([131; 32]);
            let remote_key = api::encode(ApiType::PeerPubkey, remote.public_key().as_bytes());
            let binding = database.view().unwrap().identity().clone();
            let context = noise::Network::new(1, binding.genesis, &binding.network).unwrap();
            let socket = tokio::net::TcpStream::connect(old.network.status().listening.unwrap())
                .await
                .unwrap();
            let (client, _events, driver) = within(net::establish(
                socket,
                &remote,
                &context,
                noise::Role::Initiator(local),
                Default::default(),
            ))
            .await
            .unwrap();
            let task = tokio::spawn(driver.run());
            let ping = ping::encode(
                &ae_sync::peer::snapshot::local(&database.view().unwrap(), false).unwrap(),
                vec![],
                &[],
                ping::Encoding {
                    version: 2,
                    minimum_version: 1,
                    port: 4999,
                    share: 0.into(),
                    limits: Default::default(),
                },
            )
            .unwrap();
            assert!(matches!(
                within(client.request(&ping, None).unwrap()).await.unwrap(),
                net::Reply::Response(_)
            ));
            expect(
                &path,
                &["list", "connected", "--show=inbound", "--count"],
                "1\n",
            )
            .await;
            assert_eq!(
                peer(&path, &["list", "connected", "--show=outbound", "-c"]).await,
                ok("0\n")
            );
            assert_eq!(
                peer(&path, &["list", "connected"]).await,
                ok(&format!("aenode://{remote_key}@127.0.0.1:4999\n"))
            );
            assert_eq!(
                peer(
                    &path,
                    &["block", &format!("aenode://{remote_key}@ignored:65536")]
                )
                .await,
                ok("Ok.\n")
            );
            within(task).await.unwrap();
            expect(&path, &["list", "connected", "-c"], "0\n").await;
            assert_eq!(
                peer(&path, &["list", "blocked"]).await,
                ok(&format!("aenode://{remote_key}@127.0.0.1:4999\n"))
            );
            assert_eq!(peer(&path, &["unblock", &remote_key]).await, ok("Ok.\n"));
        }
        assert_eq!(
            peer(&path, &["add", &address(1), "--trusted"]).await,
            ok("Ok.\n")
        );
        expect(&path, &["list", "verified", "-c"], "1\n").await;
        assert_eq!(peer(&path, &["block", &address(1)]).await, ok("Ok.\n"));
        assert_eq!(peer(&path, &["list", "blocked", "-c"]).await, ok("0\n"));
        for n in [2, 3] {
            assert_eq!(
                peer(&path, &["add", &address(n), "--trusted=false"]).await,
                ok("Ok.\n")
            );
        }
        expect(&path, &["list", "unverified", "--count=true"], "2\n").await;
        assert_eq!(
            peer(&path, &["list", "unverified"]).await,
            ok(&format!("{}{}\n", address(2), address(3)))
        );
        assert_eq!(peer(&path, &["remove", &id(2)]).await, ok("Ok.\n"));
        expect(&path, &["list", "unverified", "-c"], "1\n").await;
        assert_eq!(
            peer(
                &path,
                &["block", &format!("aenode://{}@[::1]:65536", id(3))]
            )
            .await,
            ok("Ok.\n")
        );
        assert_eq!(
            peer(&path, &["list", "blocked"]).await,
            ok(&format!("{}\n", address(3)))
        );
        assert_eq!(peer(&path, &["unblock", &id(3)]).await, ok("Ok.\n"));
        let raw = format!("aenode://{}@[::1]:65536", id(4));
        assert_eq!(peer(&path, &["block", &raw]).await, ok("Ok.\n"));
        assert_eq!(
            peer(&path, &["list", "blocked"]).await,
            ok(&format!("aenode://{}@::1:65536\n", id(4)))
        );
        let missing = format!("aenode://{}@host:", id(5));
        assert_eq!(peer(&path, &["block", &missing]).await, ok("Ok.\n"));
        assert_eq!(peer(&path, &["list", "blocked", "-c"]).await, ok("2\n"));
        assert_eq!(
            peer(&path, &["list", "blocked"]).await.text,
            "Peer address has no printable port\n"
        );
        for n in [4, 5] {
            assert_eq!(peer(&path, &["unblock", &id(n)]).await, ok("Ok.\n"));
        }
        let mut expected = String::new();
        for n in 20..33 {
            let a = format!("aenode://{}@{}:65536", id(n), "h".repeat(400));
            expected.push_str(&a);
            expected.push('\n');
            assert_eq!(peer(&path, &["block", &a]).await, ok("Ok.\n"));
        }
        assert!(expected.len() > 4096);
        assert_eq!(peer(&path, &["list", "blocked"]).await, ok(&expected));
        // Leave one ordinary saved peer for recovery. Administrative blocks
        // and ad-hoc trusted peers are native ephemeral registry state.
        assert_eq!(peer(&path, &["add", &address(6)]).await, ok("Ok.\n"));
        expect(&path, &["list", "unverified", "-c"], "1\n").await;
        let workers = h.pow().unwrap().workers().unwrap();
        workers
            .restart(
                workers::Child::Admission,
                workers.status().admission_generation,
            )
            .unwrap()
            .wait()
            .await
            .unwrap();
        ready(&mut h).await;
        assert_eq!(connections.current().unwrap().number, old.number);
        assert_eq!(peer(&path, &["list", "blocked", "-c"]).await, ok("13\n"));
        old.network.shutdown();
        let new = connection_ready(&mut connections, old.number + 1).await;
        ready(&mut h).await;
        assert!(old.network.status().joined);
        assert!(
            old.network
                .admin_peers(ae_sync::network::admin::Query {
                    selection: ae_sync::network::admin::Selection::Blocked,
                    count: true,
                    entries: 0,
                    bytes: 0
                })
                .is_err()
        );
        expect(&path, &["list", "unverified", "-c"], "1\n").await;
        assert_eq!(peer(&path, &["list", "blocked", "-c"]).await, ok("0\n"));
        assert_eq!(peer(&path, &["remove", &id(6)]).await, ok("Ok.\n"));
        server.stop_accepting();
        let exit = running.shutdown().await.unwrap();
        server.join().await.unwrap();
        assert!(exit.status().joined);
        assert!(new.network.status().joined);
    }
}
#[tokio::test]
async fn peer_admin_reports_disabled_network_without_requiring_or_mutating_pool() {
    let lab = Lab::new();
    let p = prepare(lab.services("on_demand", json!({"dev_mode":true}), Default::default()));
    let running = p.launch(commands(&lab), || Ok(Default::default())).unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    assert!(h.connections().is_none());
    let directory = socket::Directory::new();
    let path = directory.path();
    let server = Listener::bind(&path).unwrap().start(h.clone());
    for args in [
        vec!["list", "connected"],
        vec!["add", &address(1)],
        vec!["block", &address(2)],
    ] {
        assert_eq!(
            peer(&path, &args).await,
            Response {
                success: false,
                text: "Peer network unavailable\n".into()
            }
        );
    }
    assert_eq!(read(&path, &["size"]).await, ok("0"));
    server.stop_accepting();
    running.shutdown().await.unwrap();
    server.join().await.unwrap();
}
