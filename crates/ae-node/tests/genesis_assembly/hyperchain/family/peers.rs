use super::admin_socket as socket;
use super::*;
use ae_node::admin::{Arguments, Listener, execute};

#[tokio::test]
async fn peer_admin_uses_hyperchain_network_with_borrowed_admission() {
    let parent = Parent::start();
    let mut lab = Hc::new(8, json!({}), &parent);
    let mut value = lab.config.user_map().clone();
    value["http"] = json!({"internal":{"debug_endpoints":true}});
    lab.config = Configuration::from_value(value).unwrap();
    let p = prepare(&lab, Default::default());
    let clock = Clock::new();
    let s = settings(&lab, &p, Arc::new(move |_| Ok(clock.clone())));
    let mut running = p.launch(s, || Ok(Default::default())).unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    assert!(
        h.hyperchain()
            .unwrap()
            .workers()
            .unwrap()
            .status()
            .borrowed_producer
    );
    let mut connections = h.connections().unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if connections
                .current()
                .is_some_and(|g| g.network.status().ready)
            {
                break;
            }
            connections.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    let http = running
        .listen_http(ae_node::http::Config {
            listen: ([127, 0, 0, 1], 0).into(),
            target: ae_node::http::Target::Internal,
            groups: ["internal".into()].into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let directory = socket::Directory::new();
    let path = directory.path();
    let admin = Listener::bind(&path).unwrap().start(h.clone());
    let key = api::encode(ApiType::PeerPubkey, &[77; 32]);
    let address = format!("aenode://{key}@[::1]:65536");
    for (args, expected) in [
        (vec!["list", "connected", "-c"], "0\n"),
        (vec!["block", &address], "Ok.\n"),
        (vec!["list", "blocked", "--count=true"], "1\n"),
        (vec!["unblock", &key], "Ok.\n"),
        (vec!["list", "blocked"], "\n"),
    ] {
        let arguments = [
            std::ffi::OsString::from("--socket"),
            path.as_os_str().to_owned(),
            std::ffi::OsString::from("peers"),
        ]
        .into_iter()
        .chain(args.into_iter().map(std::ffi::OsString::from));
        let response = execute(Arguments::parse(arguments).unwrap()).await.unwrap();
        assert!(response.success, "{response:?}");
        assert_eq!(response.text, expected);
        let (code, body) =
            super::http_hyperchain::get(&http, "/v3/node/operator/peers/count").await;
        assert_eq!(code, 200);
        let body: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["connected"], json!({"inbound":0,"outbound":0}));
        let blocked = connections
            .current()
            .unwrap()
            .network
            .admin_peers(ae_sync::network::admin::Query {
                selection: ae_sync::network::admin::Selection::Blocked,
                count: true,
                entries: 0,
                bytes: 0,
            })
            .unwrap()
            .wait()
            .await
            .unwrap();
        let ae_sync::network::admin::Snapshot::Count(n) = blocked.snapshot.value else {
            panic!("count reply")
        };
        assert_eq!(body["blocked"], n);
        drop(blocked);
        for version in ["v2", "v3"] {
            let (code, body) =
                super::http_hyperchain::get(&http, &format!("/{version}/debug/peers")).await;
            assert_eq!(code, 200);
            let body: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(
                body,
                json!({"peers":[],"inbound":[],"outbound":[],"blocked":
                if n==0 {vec![]}else{vec![format!("aenode://{key}@::1:65536")]}})
            );
        }
    }
    admin.stop_accepting();
    let exit = running.shutdown().await.unwrap();
    admin.join().await.unwrap();
    assert!(exit.status().joined && exit.status().failure.is_none());
    assert!(http.status().joined);
}
