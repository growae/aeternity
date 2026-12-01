use super::*;
use ae_node::http::Target;

pub(super) fn prepared(lab: &Lab, persist: bool, debug: bool) -> node::Prepared {
    prepared_family(lab, persist, debug, "on_demand")
}
pub(super) fn prepared_family(lab: &Lab, persist: bool, debug: bool, kind: &str) -> node::Prepared {
    let config = Configuration::from_value(json!({
        "fork_management":{"network_id":"ae_configured_services"},
        "system":{"dev_mode":true,"custom_prefunded_accs_file":"alloc.json"},
        "chain":{"persist":persist,"hard_forks":{"1":0,"6":1},"consensus":{"0":{"type":kind}}},
        "http":{"internal":{"debug_endpoints":debug}}
    }))
    .unwrap();
    let context = Context::new(Directories {
        home: "release".into(),
        data: "data".into(),
        log: "log".into(),
    })
    .unwrap();
    let open = configured::Prepared::load(
        &config.resolve(&context).unwrap(),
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
fn internal() -> Config {
    Config {
        target: Target::Internal,
        groups: ["internal".into()].into(),
        ..config()
    }
}

async fn check(address: SocketAddr, keys: &ae_sync::keys::Client) {
    let signing = keys.signing_public_key().unwrap().await.unwrap();
    let candidate = keys.candidate_public_key().unwrap().await.unwrap();
    assert_ne!(signing, candidate);
    let expected = json!({"pub_key":api::encode(ApiType::AccountPubkey,signing.as_ref())});
    let submitted = keys.info().submitted;
    for version in ["v2", "v3"] {
        let (code, headers, body) = get(
            address,
            &format!("/{version}/debug/accounts/node?int-as-string=true"),
        )
        .await;
        assert_eq!((code, body), (200, expected.clone()));
        assert_eq!(headers["x-ae-height"], "0");
        assert_eq!(
            headers["access-control-allow-origin"],
            "https://client.example"
        );
        let (code, headers, body) = get(address, &format!("/{version}/debug/crash")).await;
        assert_eq!(
            (code, body),
            (500, json!({"reason":"Internal server error"}))
        );
        assert_eq!(headers["x-ae-height"], "0");
        assert_eq!(
            headers["access-control-allow-origin"],
            "https://client.example"
        );
    }
    assert_eq!(keys.info().submitted, submitted + 2);
    for (query, expected) in [("int-as-string=invalid", 500), ("ignored=%zz", 400)] {
        // Both are original request-process errors, before dispatcher entry.
        let (code,headers,body) = request(address,&format!("GET /v3/debug/accounts/node?{query} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nOrigin: https://client.example\r\n\r\n")).await;
        assert_eq!(code, expected, "{query}");
        assert!(body.is_empty());
        assert!(!headers.contains_key("x-ae-height"));
        assert!(!headers.contains_key("access-control-allow-origin"));
        assert_eq!(keys.info().submitted, submitted + 2);
    }
}

#[tokio::test]
async fn internal_identity_http_observes_signing_promotion_and_worker_replacement_in_both_stores() {
    for persist in [false, true] {
        let lab = Lab::new();
        let p = prepared(&lab, persist, true);
        assert_eq!(p.configured().chain().database().is_persistent(), persist);
        let mut running = p.launch(commands(&lab), || Ok(Default::default())).unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        let workers = h.pow().unwrap().workers().unwrap();
        let old = workers.bindings().keys.unwrap().current().unwrap();
        let server = running.listen_http(internal()).await.unwrap();
        let address = server.status().address;
        check(address, &old).await;
        let candidate = old.candidate_public_key().unwrap().await.unwrap();
        old.promote_candidate(candidate).unwrap().await.unwrap();
        assert_eq!(old.signing_public_key().unwrap().await.unwrap(), candidate);
        check(address, &old).await;
        let command = h.commands().unwrap().number;
        let generation = workers.status().keys_generation;
        assert_eq!(
            workers
                .restart(ae_sync::runtime::workers::Child::Keys, generation)
                .unwrap()
                .wait()
                .await
                .unwrap(),
            generation + 1
        );
        within(async {
            loop {
                assert!(h.status().running && h.status().failure.is_none());
                if h.status().ready && h.commands().is_some_and(|c| c.number > command) {
                    break;
                }
                h.changed().await.unwrap();
            }
        })
        .await;
        let current = workers.bindings().keys.unwrap().current().unwrap();
        assert!(!old.same_worker(&current));
        assert!(matches!(
            old.signing_public_key(),
            Err(ae_sync::keys::Error::Stopped)
        ));
        check(address, &current).await;
        assert!(running.shutdown().await.unwrap().status().joined);
        assert!(server.status().joined);
        assert!(TcpStream::connect(address).await.is_err());
    }
}

#[tokio::test]
async fn internal_identity_http_keeps_debug_permission_method_order_and_target_isolation() {
    let lab = Lab::new();
    let mut running = prepared(&lab, false, false)
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    let keys = h
        .pow()
        .unwrap()
        .workers()
        .unwrap()
        .bindings()
        .keys
        .unwrap()
        .current()
        .unwrap();
    let servers = running
        .listen_http_group(vec![internal(), config()], None)
        .await
        .unwrap();
    let server = &servers[0];
    let external = &servers[1];
    let before = keys.info().submitted;
    for version in ["v2", "v3"] {
        for path in ["debug/accounts/node", "debug/crash"] {
            for method in ["GET", "POST"] {
                let (code,headers,_) = request(server.status().address,&format!("{method} /{version}/{path}?int-as-string=invalid HTTP/1.1\r\nHost: localhost\r\nAccept: text/html\r\nConnection: close\r\n\r\n")).await;
                assert_eq!(code, if method == "GET" { 403 } else { 405 });
                if method == "POST" {
                    assert_eq!(headers["allow"], "GET");
                }
            }
            assert_eq!(request(external.status().address,&format!("GET /{version}/{path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")).await.0,404);
        }
    }
    assert_eq!(keys.info().submitted, before);
    assert!(running.shutdown().await.unwrap().status().joined);
}
