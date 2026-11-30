use super::admin_socket as socket;
use super::*;
use ae_node::admin::{Arguments, Listener, execute};

#[tokio::test]
async fn status_admin_uses_hyperchain_raw_difficulty_and_borrowed_pool_in_both_modes() {
    let parent = Parent::start();
    for dev in [false, true] {
        let lab = Hc::new(8, json!({"dev_mode":dev}), &parent);
        let p = prepare(&lab, Default::default());
        let clock = Clock::new();
        let s = settings(&lab, &p, Arc::new(move |_| Ok(clock.clone())));
        let running = p.launch(s, || Ok(Default::default())).unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        if let Some(mut c) = h.connections() {
            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    if c.current().is_some_and(|g| g.network.status().ready) {
                        break;
                    }
                    c.changed().await.unwrap();
                }
            })
            .await
            .unwrap();
        }
        let directory = socket::Directory::new();
        let path = directory.path();
        let admin = Listener::bind(&path).unwrap().start(h.clone());
        let args = [
            std::ffi::OsString::from("--socket"),
            path.as_os_str().to_owned(),
            std::ffi::OsString::from("status"),
        ];
        let response = execute(Arguments::parse(args).unwrap()).await.unwrap();
        assert!(response.success, "{response:?}");
        let fields = socket::status_fields(&response.text);
        let key = h
            .importer()
            .unwrap()
            .top_key()
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert_eq!(fields["Difficulty"], key.header.target.to_string());
        assert_eq!(fields["Top block protocol"], "8 (salus)");
        assert_eq!(fields["Top block height"], key.selected.height.to_string());
        assert_eq!(
            fields["Genesis block Hash"],
            api::encode(ApiType::KeyBlockHash, key.genesis.as_ref())
        );
        assert_eq!(
            fields["Top key block hash"],
            api::encode(ApiType::KeyBlockHash, key.selected.key.as_ref())
        );
        assert_eq!(fields["Peer count"], "0");
        assert_eq!(fields["Peer connections (inbound)"], "0");
        assert_eq!(fields["Peer connections (outbound)"], "0");
        let workers = h.hyperchain().unwrap().workers().unwrap();
        assert!(workers.status().borrowed_producer);
        let keys = workers.bindings().keys.unwrap().current().unwrap();
        let peer = keys.peer_public_key().unwrap().await.unwrap();
        assert_eq!(
            fields["Peer pubkey"],
            api::encode(ApiType::PeerPubkey, peer.as_ref())
        );
        let pool = workers
            .bindings()
            .admission
            .current()
            .unwrap()
            .client
            .inspection()
            .unwrap()
            .await
            .unwrap();
        assert_eq!(
            fields["Pending transactions count"],
            (pool.active + pool.visited).to_string()
        );
        let args = [
            std::ffi::OsString::from("--socket"),
            path.as_os_str().to_owned(),
            std::ffi::OsString::from("forks"),
        ];
        let response = execute(Arguments::parse(args).unwrap()).await.unwrap();
        assert!(response.success, "{response:?}");
        assert_eq!(
            response.text,
            format!(
                "fork_check({}, 100)\nNo forks found\r\n",
                key.selected.height
            )
        );
        for (line, expected) in [
            ("show forks", "No forks found\r\n"),
            ("show tx_pool size", "All : 0\r\n"),
            (
                "admin tx_pool set minimum_gas_price 1000000",
                "Gas price updated",
            ),
            (
                "show tx_pool miner_gas_price",
                "Expected minumum gas_price : 1000000\r\n",
            ),
        ] {
            let args = [
                std::ffi::OsString::from("--socket"),
                path.as_os_str().to_owned(),
                std::ffi::OsString::from("cli"),
                std::ffi::OsString::from(line),
            ];
            let actual = execute(Arguments::parse(args).unwrap()).await.unwrap();
            assert!(actual.success, "{actual:?}");
            assert_eq!(actual.text, expected);
        }
        let args = [
            std::ffi::OsString::from("--socket"),
            path.as_os_str().to_owned(),
            std::ffi::OsString::from("cli"),
            std::ffi::OsString::from("show"),
        ];
        let actual = execute(Arguments::parse(args).unwrap()).await.unwrap();
        assert!(actual.success, "{actual:?}");
        let interactive: std::collections::BTreeMap<_, _> = actual
            .text
            .split("\r\n")
            .filter(|s| !s.is_empty())
            .map(|s| {
                let (k, v) = s.split_once(" : ").unwrap();
                (k.trim_end(), v)
            })
            .collect();
        assert_eq!(interactive.len(), 14);
        for (k, v) in interactive {
            assert_eq!(v, fields[k], "Hyperchain interactive {k}");
        }
        admin.stop_accepting();
        let exit = running.shutdown().await.unwrap();
        admin.join().await.unwrap();
        assert!(exit.status().joined && exit.status().failure.is_none());
    }
}
