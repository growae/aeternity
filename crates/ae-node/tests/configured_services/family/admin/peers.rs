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
        for line in [
            "show peers",
            "show peers connected",
            "show peers connected all",
            "show peers connected inbound",
            "show peers connected outbound",
            "show peers verified",
            "show peers unverified",
            "show peers blocked",
        ] {
            assert_eq!(cli(&path, line, None).await, ok("No peers found\r\n"));
        }
        assert_eq!(
            cli(&path, &format!("admin peers block pubkey {}", id(99)), None)
                .await
                .text,
            "Peer not found; cannot block by public key\n"
        );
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
            let table = cli(&path, "show peers connected inbound", None).await;
            assert!(
                table.success
                    && table.text.contains(&remote_key)
                    && table.text.contains("127.0.0.1")
                    && table.text.contains("4999")
            );
            assert_eq!(
                table.text.split("\r\n").filter(|s| !s.is_empty()).count(),
                3
            );
            assert_eq!(
                cli(&path, "show peers connected outbound", None).await,
                ok("No peers found\r\n")
            );
            assert_eq!(
                cli(
                    &path,
                    &format!("admin peers block pubkey {remote_key}"),
                    None
                )
                .await,
                ok("Peer blocked")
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
            cli(
                &path,
                &format!(
                    "admin peers add host 127.0.0.1 port 4301 pubkey {} trusted true",
                    id(1)
                ),
                None
            )
            .await,
            ok("Peer added")
        );
        expect(&path, &["list", "verified", "-c"], "1\n").await;
        assert_eq!(peer(&path, &["block", &address(1)]).await, ok("Ok.\n"));
        assert_eq!(
            cli(&path, &format!("admin peers block pubkey {}", id(1)), None).await,
            ok("Peer blocked")
        );
        assert_eq!(peer(&path, &["list", "blocked", "-c"]).await, ok("0\n"));
        for n in [2, 3] {
            assert_eq!(
                cli(
                    &path,
                    &format!(
                        "admin peers add host {} port {} pubkey {} trusted false",
                        if n == 2 { "localhost" } else { "127.0.0.1" },
                        4300 + u16::from(n),
                        id(n)
                    ),
                    None
                )
                .await,
                ok("Peer added")
            );
        }
        expect(&path, &["list", "unverified", "--count=true"], "2\n").await;
        assert_eq!(
            peer(&path, &["list", "unverified"]).await,
            ok(&format!("{}{}\n", address(2), address(3)))
        );
        assert_eq!(
            cli(&path, &format!("admin peers remove pubkey {}", id(2)), None).await,
            ok("Peer removed")
        );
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
        assert_eq!(
            cli(
                &path,
                &format!("admin peers unblock pubkey {}", id(3)),
                None
            )
            .await,
            ok("Peer unblocked")
        );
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
        let raw_table = cli(&path, "show peers blocked", None).await;
        assert!(
            raw_table.success
                && raw_table.text.contains("65536")
                && raw_table.text.contains("undefined")
        );
        // URI input rejects negative ports; the lossless registry model can
        // retain them. Seed that typed owner state to verify its CLI rendering.
        old.network
            .command(ae_p2p::registry::Command::BlockAddress(
                ae_p2p::address::Address {
                    id: ae_types::PeerPublicKey([7; 32]),
                    host: b"negative".to_vec(),
                    port: Some(
                        ae_p2p::address::Port::from_decimal("-18446744073709551617").unwrap(),
                    ),
                },
            ))
            .unwrap()
            .wait()
            .await
            .unwrap();
        let signed_table = cli(&path, "show peers blocked", None).await;
        assert!(signed_table.success && signed_table.text.contains("-18446744073709551617"));
        assert_eq!(
            cli(
                &path,
                &format!("admin peers unblock pubkey {}", id(7)),
                None
            )
            .await,
            ok("Peer unblocked")
        );
        assert_eq!(
            cli(
                &path,
                &format!("admin peers add host 127.0.0.1 port 65536 pubkey {}", id(8)),
                None
            )
            .await
            .text,
            "Peer endpoint requires an IPv4-compatible host and port 1..65535\n"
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
        let production = h.pow().unwrap().status().production_starts;
        workers
            .restart(
                workers::Child::Admission,
                workers.status().admission_generation,
            )
            .unwrap()
            .wait()
            .await
            .unwrap();
        after_admission_restart(&mut h, production).await;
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
    assert_eq!(
        cli(&path, "show peers", None).await.text,
        "Peer network unavailable\n"
    );
    assert_eq!(
        cli(&path, "admin peers add", None).await,
        ok("Missing parameter, peer not added")
    );
    server.stop_accepting();
    running.shutdown().await.unwrap();
    server.join().await.unwrap();
}
