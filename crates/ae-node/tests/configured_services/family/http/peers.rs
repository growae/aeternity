use super::*;
use ae_node::http::Target;
use ae_p2p::{
    address::{Address, Port},
    noise, ping,
    registry::Command as PeerCommand,
    runtime as net,
};
use ae_sync::network::admin::{Query, Selection};
use ae_types::PeerPublicKey;

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../../../ae-p2p/tests/fixtures/erlang_peer_http_selection.json"
    ))
    .unwrap()
}
fn internal() -> Config {
    Config {
        target: Target::Internal,
        groups: ["internal".into()].into(),
        ..config()
    }
}
fn empty() -> Value {
    json!({"peers":[],"inbound":[],"outbound":[],"blocked":[]})
}
async fn check(address: SocketAddr, expected: &Value) {
    for version in ["v2", "v3"] {
        let (code, headers, body) = get(
            address,
            &format!("/{version}/debug/peers?int-as-string=true"),
        )
        .await;
        assert_eq!(code, 200, "{body}");
        assert_eq!(&body, expected);
        assert_eq!(headers["x-ae-height"], "0");
        assert_eq!(
            headers["access-control-allow-origin"],
            "https://client.example"
        );
    }
}
#[tokio::test]
async fn peers_http_matches_native_35_peer_order_and_raw_blocks_across_both_stores_and_restarts() {
    let f = fixture();
    let live = f["inputs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|i| i["scenario"] == "live-35-inbound")
        .unwrap();
    let native = &f["rows"][live["id"].as_u64().unwrap() as usize]["body"];
    let blocked = f["inputs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|i| i["scenario"] == "raw-blocked-hosts-and-wide-ports")
        .unwrap();
    let native_blocked = &f["rows"][blocked["id"].as_u64().unwrap() as usize]["body"]["blocked"];
    for persist in [false, true] {
        let lab = Lab::new();
        let p = peer_count::prepared_with_debug(&lab, persist, true);
        let db = p.configured().chain().database().clone();
        assert_eq!(db.is_persistent(), persist);
        let mut running = p.launch(commands(&lab), || Ok(Default::default())).unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        let old = peer_count::generation(&h, 1).await;
        let server = running.listen_http(internal()).await.unwrap();
        let address = server.status().address;
        check(address, &empty()).await;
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
        let binding = db.view().unwrap().identity().clone();
        let context = noise::Network::new(1, binding.genesis, &binding.network).unwrap();
        let mut remotes = vec![];
        for (n, peer) in live["connections"].as_array().unwrap().iter().enumerate() {
            let remote = noise::Identity::from_secret([131 + n as u8; 32]);
            assert_eq!(hex::encode(remote.public_key().as_ref()), peer["id"]);
            let socket = TcpStream::connect(old.network.status().listening.unwrap())
                .await
                .unwrap();
            let (client, events, driver) = within(net::establish(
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
                    port: peer["port"].as_str().unwrap().parse().unwrap(),
                    share: 0.into(),
                    limits: Default::default(),
                },
            )
            .unwrap();
            assert!(matches!(
                within(client.request(&ping, None).unwrap()).await.unwrap(),
                net::Reply::Response(_)
            ));
            remotes.push((client, events, task));
        }
        check(address, native).await;
        for p in blocked["blocked"].as_array().unwrap() {
            old.network
                .command(PeerCommand::BlockAddress(Address {
                    id: PeerPublicKey(
                        hex::decode(p["id"].as_str().unwrap())
                            .unwrap()
                            .try_into()
                            .unwrap(),
                    ),
                    host: hex::decode(p["host"].as_str().unwrap()).unwrap(),
                    port: p["port"]
                        .as_str()
                        .map(|s| Port::from_decimal(s.strip_prefix('+').unwrap_or(s)).unwrap()),
                }))
                .unwrap()
                .wait()
                .await
                .unwrap();
        }
        let mut expected = native.clone();
        expected["blocked"] = native_blocked.clone();
        check(address, &expected).await;
        let revision = old
            .network
            .metrics()
            .unwrap()
            .wait()
            .await
            .unwrap()
            .registry
            .policy_revision;
        check(address, &expected).await;
        assert_eq!(
            old.network
                .metrics()
                .unwrap()
                .wait()
                .await
                .unwrap()
                .registry
                .policy_revision,
            revision
        );
        old.network
            .command(PeerCommand::BlockAddress(Address {
                id: PeerPublicKey([199; 32]),
                host: b"missing".to_vec(),
                port: None,
            }))
            .unwrap()
            .wait()
            .await
            .unwrap();
        for v in ["v2", "v3"] {
            assert_eq!(get(address, &format!("/{v}/debug/peers")).await.0, 500);
        }
        old.network
            .command(PeerCommand::Unblock(PeerPublicKey([199; 32])))
            .unwrap()
            .wait()
            .await
            .unwrap();
        check(address, &expected).await;
        old.network.shutdown();
        let new = peer_count::generation(&h, old.number + 1).await;
        ready(&mut h).await;
        assert!(old.network.status().joined && !new.sync.same_owner(&old.sync));
        for (_, _, task) in remotes {
            within(task).await.unwrap();
        }
        check(address, &empty()).await;
        assert!(running.shutdown().await.unwrap().status().joined);
        assert!(server.status().joined && new.network.status().joined);
    }
}
#[tokio::test]
async fn peers_http_uses_one_network_slot_and_keeps_native_debug_and_request_gates() {
    for debug in [false, true] {
        let lab = Lab::new();
        let mut settings = commands(&lab);
        if let node::Settings::OnDemand(s) = &mut settings {
            s.config.connections.network.commands = 1;
        }
        let mut running = peer_count::prepared_with_debug(&lab, false, debug)
            .launch(settings, || Ok(Default::default()))
            .unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        let g = peer_count::generation(&h, 1).await;
        let servers = running
            .listen_http_group(vec![internal(), config()], None)
            .await
            .unwrap();
        let address = servers[0].status().address;
        let mut expected = empty();
        if debug {
            check(address, &empty()).await;
            g.network
                .command(PeerCommand::BlockAddress(Address {
                    id: PeerPublicKey([201; 32]),
                    host: b"::1".to_vec(),
                    port: Some(Port::from_decimal("65536").unwrap()),
                }))
                .unwrap()
                .wait()
                .await
                .unwrap();
            expected["blocked"] = json!([format!(
                "aenode://{}@::1:65536",
                api::encode(ApiType::PeerPubkey, &[201; 32])
            )]);
            check(address, &expected).await;
        }
        // Background network reads share this single slot. Acquire it before
        // asserting overload; a transient Busy during setup is not a failure
        // to retain the deliberately held response below.
        let held = within(async {
            loop {
                match g.network.admin_peers(Query {
                    selection: Selection::Blocked,
                    count: true,
                    entries: 0,
                    bytes: 0,
                }) {
                    Ok(ticket) => break ticket.wait().await.unwrap(),
                    Err(ae_sync::network::Error::Busy) => tokio::task::yield_now().await,
                    Err(error) => panic!("acquiring network slot: {error:?}"),
                }
            }
        })
        .await;
        for version in ["v2", "v3"] {
            let (code, headers, body) = request(address, &format!("GET /{version}/debug/peers HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")).await;
            assert_eq!(code, if debug { 503 } else { 403 });
            if debug {
                assert_eq!(headers["retry-after"], "3");
                assert_eq!(
                    serde_json::from_slice::<Value>(&body).unwrap(),
                    json!({"reason":"Temporary overload"})
                );
            } else {
                assert!(body.is_empty());
            }
            for (method, accept, query, status) in [
                ("POST", "text/html", "int-as-string=bad", 405),
                (
                    "GET",
                    "text/html",
                    "int-as-string=bad",
                    if debug { 406 } else { 403 },
                ),
                (
                    "GET",
                    "application/json",
                    "int-as-string=bad",
                    if !debug {
                        403
                    } else if version == "v3" {
                        500
                    } else {
                        503
                    },
                ),
            ] {
                let (code,_,_)=request(address,&format!("{method} /{version}/debug/peers?{query} HTTP/1.1\r\nHost: localhost\r\nAccept: {accept}\r\nConnection: close\r\n\r\n")).await;
                assert_eq!(code, status);
            }
            assert_eq!(request(servers[1].status().address,&format!("GET /{version}/debug/peers HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")).await.0,404);
        }
        drop(held);
        if debug {
            check(address, &expected).await;
        }
        assert!(running.shutdown().await.unwrap().status().joined);
        assert!(servers.iter().all(|s| s.status().joined));
    }
}
#[tokio::test]
async fn peers_http_requires_actual_peer_service_even_in_development_mode() {
    let lab = Lab::new();
    let mut running = super::internal::prepared(&lab, false, true)
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    assert!(h.connections().is_none());
    let server = running.listen_http(internal()).await.unwrap();
    for v in ["v2", "v3"] {
        assert_eq!(
            get(server.status().address, &format!("/{v}/debug/peers"))
                .await
                .0,
            500
        );
    }
    assert!(running.shutdown().await.unwrap().status().joined && server.status().joined);
}
