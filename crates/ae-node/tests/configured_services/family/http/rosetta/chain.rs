use super::*;
use ae_types::Unsigned;

async fn mine(handle: &node::Handle, count: i64, kind: Kind) {
    let result = handle
        .commands()
        .unwrap()
        .client
        .submit(Command::Blocks { count, kind })
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert!(
        result.result.as_ref().unwrap().command.result.is_ok(),
        "{result:?}"
    );
}
fn decimal(value: &Unsigned) -> String {
    num_bigint::BigUint::from_bytes_be(value.as_bytes()).to_string()
}
#[tokio::test]
async fn chain_reads_use_generation_closing_state_and_previous_key_status_in_both_stores() {
    for persist in [false, true] {
        let lab = Lab::new();
        let prepared = construction::prepared(&lab, persist, false, &construction::initial());
        let database = prepared.configured().chain().database().clone();
        let network = prepared
            .configured()
            .chain()
            .settings()
            .profile()
            .network_id()
            .to_vec();
        let genesis = database.view().unwrap().identity().genesis;
        let initial = ae_chain::account::repository::Reader::new(
            &database.view().unwrap(),
            Default::default(),
            false,
        )
        .unwrap()
        .account(payer().public_key(), ae_chain::account::Selection::Current)
        .unwrap()
        .balance()
        .clone();
        let tx = transfer(prepared.configured());
        let mut settings = commands(&lab);
        if let node::Settings::OnDemand(s) = &mut settings {
            s.config.workers.gc.as_mut().unwrap().policy.enabled = true;
        }
        let mut running = prepared
            .launch(settings, || Ok(Default::default()))
            .unwrap();
        let mut handle = running.handle();
        ready(&mut handle).await;
        let server = running
            .listen_http(Config {
                target: if persist {
                    Target::RosettaOffline
                } else {
                    Target::Rosetta
                },
                groups: ["Network".into(), "Account".into(), "Mempool".into()].into(),
                ..config()
            })
            .await
            .unwrap();
        let address = server.status().address;
        let net =
            json!({"blockchain":"aeternity","network":std::str::from_utf8(&network).unwrap()});
        let genesis_id =
            json!({"index":0,"hash":api::encode(ApiType::KeyBlockHash,genesis.as_ref())});
        let base = json!({"network_identifier":net,"account_identifier":{"address":api::encode(ApiType::AccountPubkey,payer().public_key().as_ref())}});
        let request = json!({"network_identifier":net});
        let (code, status) = post(address, "/network/status", &request).await;
        assert_eq!(code, 200, "{status}");
        assert_eq!(status["current_block_identifier"], genesis_id);
        assert_eq!(status["genesis_block_identifier"], genesis_id);
        assert_eq!(status["sync_status"], json!({"synced":true}));
        let (code, balance) = post(address, "/account/balance", &base).await;
        assert_eq!(code, 200, "{balance}");
        assert_eq!(balance["balances"][0]["value"], decimal(&initial));
        assert_eq!(balance["block_identifier"], genesis_id);
        let mut selected = base.clone();
        selected["block_identifier"] = json!({"index":0});
        assert_eq!(
            post(address, "/account/balance", &selected).await.1["code"],
            6
        );
        mine(&handle, 1, Kind::Key).await;
        let first = database.view().unwrap().canonical_key(1).unwrap().unwrap();
        let pool = handle
            .pow()
            .unwrap()
            .workers()
            .unwrap()
            .bindings()
            .admission
            .current()
            .unwrap()
            .client;
        pool.push(tx.clone(), ae_mempool::pool::Event::Created, false)
            .unwrap()
            .await
            .unwrap();
        mine(&handle, 1, Kind::Micro).await;
        // Transactions in the open generation do not move the last reported
        // closing balance; its next key block has not been committed yet.
        assert_eq!(
            post_height(address, "/account/balance", &base, Some("1"))
                .await
                .1["balances"][0]["value"],
            decimal(&initial)
        );
        selected["block_identifier"] = json!({"index":1});
        assert_eq!(
            post_height(address, "/account/balance", &selected, Some("1"))
                .await
                .1["code"],
            6
        );
        mine(&handle, 1, Kind::Key).await;
        let spent = initial
            .checked_sub(&Unsigned::from(100_000_000_000_007u64))
            .unwrap();
        let closed_id = json!({"index":1,"hash":api::encode(ApiType::KeyBlockHash,first.as_ref())});
        let expected = json!({"block_identifier":closed_id,"balances":[{"value":decimal(&spent),"currency":{"symbol":"AE","decimals":18}}]});
        assert_eq!(
            post_height(address, "/account/balance", &base, Some("2")).await,
            (200, expected.clone())
        );
        assert_eq!(
            post_height(address, "/account/balance", &selected, Some("2")).await,
            (200, expected.clone())
        );
        for selector in [
            json!({"hash":closed_id["hash"]}),
            json!({"index":1,"hash":"ignored"}),
        ] {
            selected["block_identifier"] = selector;
            assert_eq!(
                post_height(address, "/account/balance", &selected, Some("2")).await,
                (200, expected.clone())
            );
        }
        selected["block_identifier"] = json!({"index":0});
        assert_eq!(
            post_height(address, "/account/balance", &selected, Some("2"))
                .await
                .1["balances"][0]["value"],
            decimal(&initial)
        );
        selected["block_identifier"] = json!({"hash":api::encode(ApiType::KeyBlockHash,&[199;32])});
        assert_eq!(
            post_height(address, "/account/balance", &selected, Some("2")).await,
            (500, json!({"reason":"Internal server error"}))
        );
        selected["block_identifier"] = json!({"hash":"bad"});
        assert_eq!(
            post_height(address, "/account/balance", &selected, Some("2"))
                .await
                .1["code"],
            6
        );
        let (code, status) = post_height(address, "/network/status", &request, Some("2")).await;
        assert_eq!(code, 200, "{status}");
        assert_eq!(status["current_block_identifier"], closed_id);
        assert_eq!(status["genesis_block_identifier"], genesis_id);
        let mut contract = base.clone();
        contract["account_identifier"]["address"] = json!(api::encode(
            ApiType::ContractPubkey,
            payer().public_key().as_ref()
        ));
        assert_eq!(
            post_height(address, "/account/balance", &contract, Some("2")).await,
            (200, expected)
        );
        let wrong = json!({"network_identifier":{"blockchain":"aeternity","network":"wrong"}});
        assert_eq!(
            post_height(address, "/network/status", &wrong, Some("2"))
                .await
                .1["code"],
            2
        );
        // Height selection honors the collection floor, while the default
        // hash-selected top state remains readable when only calls are pruned.
        assert!(
            database
                .begin_gc(
                    ae_chain::repository::retention::Selection::new(&[
                        ae_chain::repository::retention::Tree::Calls
                    ])
                    .unwrap()
                )
                .unwrap()
        );
        selected["block_identifier"] = json!({"index":0});
        assert_eq!(
            post_height(address, "/account/balance", &selected, Some("2"))
                .await
                .1["code"],
            6
        );
        assert_eq!(
            post_height(address, "/account/balance", &base, Some("2"))
                .await
                .0,
            200
        );
        handle.importer().unwrap().stop();
        assert_eq!(
            post_height(address, "/account/balance", &base, None)
                .await
                .0,
            503
        );
        assert_eq!(
            post_height(address, "/account/balance", &json!({}), None)
                .await
                .0,
            400
        );
        assert!(within(running.shutdown()).await.unwrap().status().joined);
        assert!(server.status().joined);
    }
}

#[tokio::test]
async fn gc_startup_floor_is_temporary_across_account_supply_and_rosetta_reads() {
    let lab = Lab::new();
    let owner = api::encode(ApiType::AccountPubkey, payer().public_key().as_ref());
    let base = json!({
        "network_identifier":{"blockchain":"aeternity","network":"ae_configured_services"},
        "account_identifier":{"address":owner}
    });
    let mut tip = None;
    let mut original = Vec::new();
    for enabled in [None, Some(true), Some(false)] {
        let prepared = internal::prepared(&lab, true, true);
        let db = prepared.configured().chain().database().clone();
        let mut settings = commands(&lab);
        let node::Settings::OnDemand(s) = &mut settings else {
            unreachable!()
        };
        match enabled {
            None => s.config.workers.gc = None,
            Some(value) => s.config.workers.gc.as_mut().unwrap().policy.enabled = value,
        }
        let mut running = prepared
            .launch(settings, || Ok(Default::default()))
            .unwrap();
        let mut handle = running.handle();
        ready(&mut handle).await;
        let workers = handle.pow().unwrap().workers().unwrap();
        assert_eq!(
            workers
                .bindings()
                .gc
                .map(|b| b.current().unwrap().info().unwrap().enabled),
            enabled
        );
        if enabled.is_none() {
            mine(&handle, 2, Kind::Key).await;
            tip = Some(db.view().unwrap().canonical_key(2).unwrap().unwrap());
        }
        assert_eq!(db.view().unwrap().status().tip, tip);
        let listeners = [
            (Target::External, "account"),
            (Target::Internal, "debug"),
            (Target::Rosetta, "Account"),
        ]
        .map(|(target, group)| Config {
            target,
            groups: [group.into()].into(),
            ..config()
        });
        let servers = running
            .listen_http_group(listeners.into(), None)
            .await
            .unwrap();
        let accounts = servers[0].status().address;
        let supply = servers[1].status().address;
        let rosetta = servers[2].status().address;

        // With no recorded collection, the enabled owner starts at the tip.
        let restricted = enabled == Some(true);
        for height in 0..=2 {
            let (account_code, _, account) =
                get(accounts, &format!("/v3/accounts/{owner}/height/{height}")).await;
            let (supply_code, _, tokens) =
                get(supply, &format!("/v3/debug/token-supply/height/{height}")).await;
            if restricted && height < 2 {
                let reason = "State data at the requested height has been garbage-collected";
                assert_eq!(
                    (account_code, account),
                    (
                        410,
                        json!({"reason":reason,"error_code":"garbage_collected"})
                    )
                );
                assert_eq!((supply_code, tokens), (410, json!({"reason":reason})));
            } else {
                assert_eq!(
                    (account_code, supply_code),
                    (200, 200),
                    "{account} {tokens}"
                );
                assert_eq!(account["balance"], 1_000_000_000_000_000_000u64);
                assert_eq!(tokens["accounts"], account["balance"]);
                if enabled.is_none() {
                    original.push((account, tokens));
                } else {
                    assert_eq!((account, tokens), original[height]);
                }
            }
        }

        // Rosetta resolves a selected generation at the next key's state.
        for index in 0..=1 {
            let key = db.view().unwrap().canonical_key(index).unwrap().unwrap();
            let hash = api::encode(ApiType::KeyBlockHash, key.as_ref());
            let expected = if restricted && index == 0 {
                (
                    500,
                    json!({"code":6,"message":"Invalid account format","retriable":false}),
                )
            } else {
                (
                    200,
                    json!({
                        "block_identifier":{"index":index,"hash":hash},
                        "balances":[{"value":"1000000000000000000","currency":{"symbol":"AE","decimals":18}}]
                    }),
                )
            };
            for selector in [json!({"index":index}), json!({"hash":hash})] {
                let mut selected = base.clone();
                selected["block_identifier"] = selector;
                assert_eq!(
                    post_height(rosetta, "/account/balance", &selected, Some("2")).await,
                    expected
                );
            }
            if index == 1 {
                assert_eq!(
                    post_height(rosetta, "/account/balance", &base, Some("2")).await,
                    expected
                );
            }
        }
        let state = db.gc_state().unwrap();
        assert_eq!((state.epoch, state.height, state.removed), (0, 0, 0));
        assert_eq!(db.view().unwrap().status().tip, tip);
        assert!(within(running.shutdown()).await.unwrap().status().joined);
        assert!(servers.iter().all(|server| server.status().joined));
    }
}

#[tokio::test]
async fn network_status_uses_live_peer_order_and_replacement_network_in_both_stores() {
    use ae_p2p::{noise, ping, runtime as net};
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../../../ae-p2p/tests/fixtures/erlang_peer_http_selection.json"
    ))
    .unwrap();
    let live = fixture["inputs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|i| i["scenario"] == "live-35-inbound")
        .unwrap();
    let native = &fixture["rows"][live["id"].as_u64().unwrap() as usize]["body"]["peers"];
    let expected:Vec<_>=native.as_array().unwrap().iter().map(|url| {
        let address=ae_p2p::address::parse(url.as_str().unwrap().as_bytes(), Default::default()).unwrap();
        json!({"peer_id":api::encode(ApiType::PeerPubkey,address.id.as_ref()),"metadata":{"ip":std::str::from_utf8(&address.host).unwrap(),"port":serde_json::from_str::<Value>(address.port.as_ref().unwrap().as_decimal()).unwrap()}})
    }).collect();
    for persist in [false, true] {
        let lab = Lab::new();
        let prepared = peer_count::prepared_with_debug(&lab, persist, false);
        let db = prepared.configured().chain().database().clone();
        let mut running = prepared
            .launch(commands(&lab), || Ok(Default::default()))
            .unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        let old = peer_count::generation(&h, 1).await;
        let server = running
            .listen_http(Config {
                target: Target::Rosetta,
                groups: ["Network".into()].into(),
                ..config()
            })
            .await
            .unwrap();
        let address = server.status().address;
        let request = json!({"network_identifier":{"blockchain":"aeternity","network":"ae_configured_services"}});
        let (code, empty) = post(address, "/network/status", &request).await;
        assert_eq!(code, 200, "{empty}");
        assert_eq!(empty["peers"], json!([]));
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

        let (code, connected) = post(address, "/network/status", &request).await;
        assert_eq!(code, 200, "{connected}");
        assert_eq!(connected["peers"], json!(expected));
        old.network.shutdown();
        let replacement = peer_count::generation(&h, old.number + 1).await;
        ready(&mut h).await;
        assert!(!replacement.sync.same_owner(&old.sync));
        for (_, _, task) in remotes {
            within(task).await.unwrap();
        }
        assert_eq!(
            post(address, "/network/status", &request).await,
            (200, empty)
        );
        assert!(within(running.shutdown()).await.unwrap().status().joined);
        assert!(server.status().joined && replacement.network.status().joined);
    }
}
