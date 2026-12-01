use super::*;
use ae_node::http::Target;
use ae_p2p::{address::Address, discovery::Peer, registry::Command as PeerCommand};
use ae_sync::network::admin::{Query, Selection};
use ae_types::PeerPublicKey;

const PATH: &str = "/v3/node/operator/peers/count";
fn internal() -> Config {
    Config {
        target: Target::Internal,
        groups: ["node-operator".into()].into(),
        ..config()
    }
}
fn prepared(lab: &Lab, persist: bool) -> node::Prepared {
    prepared_with_debug(lab, persist, false)
}
pub(super) fn prepared_with_debug(lab: &Lab, persist: bool, debug: bool) -> node::Prepared {
    let configuration = Configuration::from_value(json!({
        "fork_management":{"network_id":"ae_configured_services"},
        "system":{"custom_prefunded_accs_file":"alloc.json"},
        "chain":{"persist":persist,"hard_forks":{"1":0,"6":1},"consensus":{"0":{"type":"on_demand"}}},
        "http":{"internal":{"debug_endpoints":debug}}
    })).unwrap();
    let context = Context::new(Directories {
        home: "release".into(),
        data: "data".into(),
        log: "log".into(),
    })
    .unwrap();
    let open = configured::Prepared::load(
        &configuration.resolve(&context).unwrap(),
        None,
        &lab.0,
        &empty(),
        &Specification::from_value(&profile::default_value()).unwrap(),
        Default::default(),
        &6_000_000.into(),
        Default::default(),
        Default::default(),
    )
    .unwrap()
    .open("chain", Default::default())
    .unwrap();
    node::Prepared::new(open, Default::default()).unwrap()
}
fn body(inbound: u64, outbound: u64, verified: u64, unverified: u64, blocked: u64) -> Value {
    json!({"connected":{"inbound":inbound,"outbound":outbound},"available":{"verified":verified,"unverified":unverified},"blocked":blocked})
}
async fn expect(address: SocketAddr, expected: Value) {
    within(async {
        loop {
            let (code, headers, actual) = get(address, PATH).await;
            assert_eq!(code, 200, "{actual}");
            assert_eq!(headers["x-ae-height"], "0");
            assert_eq!(
                headers["access-control-allow-origin"],
                "https://client.example"
            );
            if actual == expected {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
}
pub(super) async fn generation(h: &node::Handle, minimum: u64) -> connection::Generation {
    let mut owner = h.connections().unwrap();
    let mut g = connection_ready(&mut owner, minimum).await;
    while !g.network.status().ready {
        g.network.changed().await.unwrap();
    }
    g
}

#[tokio::test]
async fn peer_count_http_tracks_available_connected_blocked_and_replaced_network_in_both_stores() {
    use ae_p2p::{noise, ping, runtime as net};
    for persist in [false, true] {
        let lab = Lab::new();
        let p = prepared(&lab, persist);
        let db = p.configured().chain().database().clone();
        assert_eq!(db.is_persistent(), persist);
        let mut running = p.launch(commands(&lab), || Ok(Default::default())).unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        let old = generation(&h, 1).await;
        let server = running.listen_http(internal()).await.unwrap();
        let address = server.status().address;
        expect(address, body(0, 0, 0, 0, 0)).await;
        for (n, trusted) in [(10, true), (11, false)] {
            old.network
                .command(PeerCommand::Add(Peer {
                    id: PeerPublicKey([n; 32]),
                    address: std::net::Ipv4Addr::LOCALHOST,
                    source: std::net::Ipv4Addr::LOCALHOST,
                    host: b"127.0.0.1".to_vec(),
                    port: 4300 + u16::from(n),
                    trusted,
                }))
                .unwrap()
                .wait()
                .await
                .unwrap();
        }
        expect(address, body(0, 0, 1, 1, 0)).await;
        for n in [20, 21] {
            old.network
                .command(PeerCommand::BlockAddress(Address {
                    id: PeerPublicKey([n; 32]),
                    host: vec![0xff, b':'],
                    port: None,
                }))
                .unwrap()
                .wait()
                .await
                .unwrap();
        }
        // Count reads must not attempt to format malformed/raw blocked endpoints.
        expect(address, body(0, 0, 1, 1, 2)).await;
        assert_eq!(
            get(address, &format!("{PATH}?int-as-string=true")).await.2,
            json!({"connected":{"inbound":"0","outbound":"0"},"available":{"verified":"1","unverified":"1"},"blocked":"2"})
        );
        let before = old
            .network
            .metrics()
            .unwrap()
            .wait()
            .await
            .unwrap()
            .registry
            .policy_revision;
        for _ in 0..3 {
            expect(address, body(0, 0, 1, 1, 2)).await;
        }
        assert_eq!(
            old.network
                .metrics()
                .unwrap()
                .wait()
                .await
                .unwrap()
                .registry
                .policy_revision,
            before
        );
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
        let binding = db.view().unwrap().identity().clone();
        let context = noise::Network::new(1, binding.genesis, &binding.network).unwrap();
        let socket = TcpStream::connect(old.network.status().listening.unwrap())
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
            &ae_sync::peer::snapshot::local(&db.view().unwrap(), false).unwrap(),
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
        expect(address, body(1, 0, 1, 1, 2)).await;
        old.network
            .command(PeerCommand::BlockId(remote.public_key()))
            .unwrap()
            .wait()
            .await
            .unwrap();
        within(task).await.unwrap();
        expect(address, body(0, 0, 1, 1, 3)).await;
        old.network.shutdown();
        let new = generation(&h, old.number + 1).await;
        ready(&mut h).await;
        assert!(!new.sync.same_owner(&old.sync));
        assert!(old.network.status().joined);
        assert!(
            old.network
                .admin_peers(Query {
                    selection: Selection::Blocked,
                    count: true,
                    entries: 0,
                    bytes: 0
                })
                .is_err()
        );
        // Blocks belong to the retired registry; the request follows its replacement.
        assert_eq!(get(address, PATH).await.2["blocked"], 0);
        assert!(running.shutdown().await.unwrap().status().joined);
        assert!(server.status().joined && new.network.status().joined);
    }
}

#[tokio::test]
async fn peer_count_http_releases_each_network_reply_with_one_slot_and_preserves_gates() {
    let lab = Lab::new();
    let mut settings = commands(&lab);
    if let node::Settings::OnDemand(s) = &mut settings {
        s.config.connections.network.commands = 1;
    }
    let mut running = prepared(&lab, false)
        .launch(settings, || Ok(Default::default()))
        .unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    let g = generation(&h, 1).await;
    let servers = running
        .listen_http_group(vec![internal(), config()], None)
        .await
        .unwrap();
    let address = servers[0].status().address;
    // Five sequential count reads complete with only one retained network slot.
    expect(address, body(0, 0, 0, 0, 0)).await;
    let held = g
        .network
        .admin_peers(Query {
            selection: Selection::Blocked,
            count: true,
            entries: 0,
            bytes: 0,
        })
        .unwrap()
        .wait()
        .await
        .unwrap();
    let (code, headers, b) = get(address, PATH).await;
    assert_eq!((code, b), (503, json!({"reason":"Temporary overload"})));
    assert_eq!(headers["retry-after"], "3");
    for (method, path, accept, status) in [
        ("POST", PATH, "text/html", 405),
        ("GET", PATH, "text/html", 406),
        (
            "GET",
            "/v3/node/operator/peers/count?int-as-string=bad",
            "application/json",
            500,
        ),
        (
            "GET",
            "/v3/node/operator/peers/count?bad=%xx",
            "application/json",
            400,
        ),
        (
            "GET",
            "/v2/node/operator/peers/count",
            "application/json",
            404,
        ),
    ] {
        let (code,headers,bytes)=request(address,&format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nAccept: {accept}\r\nConnection: close\r\n\r\n")).await;
        assert_eq!(code, status, "{path}");
        assert!(bytes.is_empty());
        if status == 405 {
            assert_eq!(headers["allow"], "GET");
        }
    }
    assert_eq!(
        request(
            servers[1].status().address,
            &format!("GET {PATH} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        )
        .await
        .0,
        404
    );
    drop(held);
    expect(address, body(0, 0, 0, 0, 0)).await;
    assert!(running.shutdown().await.unwrap().status().joined);
    assert!(servers.iter().all(|s| s.status().joined));
}

#[tokio::test]
async fn peer_count_http_reports_missing_peer_service_instead_of_zero() {
    let lab = Lab::new();
    let mut running = super::internal::prepared(&lab, false, false)
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    assert!(h.connections().is_none());
    let server = running.listen_http(internal()).await.unwrap();
    assert_eq!(get(server.status().address, PATH).await.0, 500);
    assert!(running.shutdown().await.unwrap().status().joined && server.status().joined);
}
