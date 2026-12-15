use super::*;
use ae_types::AccountPublicKey;

fn input(selector: Value) -> Value {
    json!({"network_identifier":{"blockchain":"aeternity","network":"ae_configured_services"},"block_identifier":selector})
}
fn listener() -> Config {
    Config {
        target: Target::Rosetta,
        groups: ["Block".into()].into(),
        timeout: Duration::from_secs(10),
        ..config()
    }
}

#[tokio::test]
async fn block_native_heap_failure_keeps_generation_and_micro_http_boundaries() {
    let lab = Lab::new();
    let prepared = super::super::dry_run::configured(
        &lab,
        &construction::initial(),
        json!({"dry_run":{"max_heap_words":1}}),
    );
    let tx = transfer(prepared.configured());
    let db = prepared.configured().chain().database().clone();
    let mut running = prepared
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut handle = running.handle();
    ready(&mut handle).await;
    info::mine(&handle, 1, Kind::Key).await;
    let listeners = running
        .listen_http_group(vec![listener()], Some(transactions::worker()))
        .await
        .unwrap();
    let address = listeners[0].status().address;
    // An empty generation does not start a replay child or consult its heap limit.
    let (code, body) = post_height(address, "/block", &input(json!({"index":1})), Some("1")).await;
    assert_eq!(code, 200, "{body}");
    assert_eq!(body["block"]["transactions"], json!([]));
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
    pool.force_push(tx.clone()).unwrap().await.unwrap();
    info::mine(&handle, 1, Kind::Micro).await;
    let micro = db.view().unwrap().location(tx.hash()).unwrap().unwrap();
    let before = db.view().unwrap().source().prefix(&[], 100_000).unwrap();
    let (code, body) = post_height(address, "/block", &input(json!({"index":1})), Some("1")).await;
    assert_eq!(code, 500, "{body}");
    assert_eq!(body, json!({"reason":"Internal server error"}));
    let body = input(json!({"hash":api::encode(ApiType::KeyBlockHash,micro.as_ref())})).to_string();
    let (code, headers, body) = request(
        address,
        &format!("POST /block HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}", body.len()),
    ).await;
    assert_eq!(code, 500);
    assert!(body.is_empty());
    assert!(!headers.contains_key("x-ae-height"));
    assert_eq!(
        db.view().unwrap().source().prefix(&[], 100_000).unwrap(),
        before
    );
    assert_eq!(pool.account_query_usage(), (0, 0));
    assert!(within(running.shutdown()).await.unwrap().status().joined);
}

#[tokio::test]
async fn full_blocks_replay_distinct_microstates_and_bound_custom_rewards_and_forks_in_both_stores()
{
    for persist in [false, true] {
        let lab = Lab::new();
        let fork_account = AccountPublicKey([202; 32]);
        lab.write(
            "data/aecore/rosetta-fork.json",
            serde_json::to_vec(&json!({api::encode(ApiType::AccountPubkey, &fork_account.0):99}))
                .unwrap(),
        );
        let prepared = construction::prepared_with_forks_and_reward_delay(
            &lab,
            persist,
            false,
            &construction::initial(),
            json!({"1":0,"6":1,"7":{"height":2,"accounts_file":"rosetta-fork.json"}}),
            Some(2),
        );
        let mut rules = prepared.pow().unwrap().rules().clone();
        assert_eq!(rules.reward_delay, 2);
        let beneficiary = AccountPublicKey([201; 32]);
        rules.reward_policy = Some(
            ae_chain::rewards::Policy::custom(
                true,
                vec![ae_chain::rewards::Beneficiary {
                    key: beneficiary,
                    shares: 500,
                    from: ae_protocol::Protocol::Fortuna,
                    through: ae_protocol::Protocol::try_from(8).unwrap(),
                }],
            )
            .unwrap(),
        );
        assert_eq!(
            rules.custom_forks[&ae_protocol::Protocol::Arcus].accounts,
            vec![(fork_account, 99.into())]
        );
        let prepared = node::Prepared::new(
            prepared.into_open(),
            node::Preparation {
                pow: node::PowPreparation {
                    rules: Some(rules),
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .unwrap();
        let first = transfer_with_nonce(prepared.configured(), 1);
        let second = transfer_with_nonce(prepared.configured(), 2);
        let db = prepared.configured().chain().database().clone();
        let mut running = prepared
            .launch(commands(&lab), || Ok(Default::default()))
            .unwrap();
        let mut handle = running.handle();
        ready(&mut handle).await;
        info::mine(&handle, 1, Kind::Key).await;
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
        for tx in [&first, &second] {
            pool.force_push(tx.clone()).unwrap().await.unwrap();
            info::mine(&handle, 1, Kind::Micro).await;
        }
        let first_micro = db.view().unwrap().location(first.hash()).unwrap().unwrap();
        let second_micro = db.view().unwrap().location(second.hash()).unwrap().unwrap();
        assert_ne!(first_micro, second_micro);
        info::mine(&handle, 3, Kind::Key).await;
        let key = db.view().unwrap().canonical_key(1).unwrap().unwrap();
        let parent = db.view().unwrap().canonical_key(0).unwrap().unwrap();
        let listeners = running
            .listen_http_group(
                vec![
                    listener(),
                    Config {
                        target: Target::RosettaOffline,
                        ..listener()
                    },
                ],
                Some(transactions::worker()),
            )
            .await
            .unwrap();
        let before = db.view().unwrap().source().prefix(&[], 100_000).unwrap();
        let first_expected = transactions::expected(&first)["transaction"].clone();
        let second_expected = transactions::expected(&second)["transaction"].clone();
        let mut canonical = None;
        for server in &listeners {
            let address = server.status().address;
            let (code, body) =
                post_height(address, "/block", &input(json!({"index":1})), Some("4")).await;
            assert_eq!(code, 200, "{body}");
            let block = &body["block"];
            assert_eq!(
                block["block_identifier"],
                json!({"index":1,"hash":api::encode(ApiType::KeyBlockHash,key.as_ref())})
            );
            assert_eq!(
                block["parent_block_identifier"],
                json!({"index":0,"hash":api::encode(ApiType::KeyBlockHash,parent.as_ref())})
            );
            let txs = block["transactions"].as_array().unwrap();
            assert_eq!(txs.len(), 3);
            assert_eq!(
                txs[0]["transaction_identifier"]["hash"],
                api::encode(ApiType::TxHash, &[])
            );
            assert_eq!(
                &txs[1..],
                &[first_expected.clone(), second_expected.clone()]
            );
            assert!(
                txs[0]["operations"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|op| op["type"] == "Chain.amount"
                        && op["account"]["address"]
                            == api::encode(ApiType::AccountPubkey, fork_account.as_ref())
                        && op["amount"]["value"] == "99")
            );
            assert_eq!(
                post_height(
                    address,
                    "/block",
                    &input(json!({"index":1,"hash":"ignored-invalid-hash"})),
                    Some("4")
                )
                .await,
                (200, body.clone())
            );
            assert_eq!(
                post_height(
                    address,
                    "/block",
                    &input(json!({"hash":api::encode(ApiType::KeyBlockHash,key.as_ref())})),
                    Some("4")
                )
                .await,
                (200, body.clone())
            );
            if let Some(previous) = &canonical {
                assert_eq!(previous, &body)
            } else {
                canonical = Some(body)
            }
            let (code, default) =
                post_height(address, "/block", &input(json!({})), Some("4")).await;
            assert_eq!(code, 200, "{default}");
            assert_eq!(default["block"]["block_identifier"]["index"], 3);
            let rewards = &default["block"]["transactions"][0]["operations"];
            assert!(
                rewards
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|op| op["type"] == "Chain.reward"
                        && op["account"]["address"]
                            == api::encode(ApiType::AccountPubkey, beneficiary.as_ref())
                        && op["amount"]["value"] != "0")
            );
            let (code, micro) = post_height(
                address,
                "/block",
                &input(json!({"hash":api::encode(ApiType::KeyBlockHash,second_micro.as_ref())})),
                Some("4"),
            )
            .await;
            assert_eq!(code, 200, "{micro}");
            assert_eq!(
                micro["block"]["transactions"],
                json!([second_expected.clone()])
            );
            assert_eq!(
                post_height(
                    address,
                    "/block",
                    &input(json!({"hash":api::encode(ApiType::KeyBlockHash,&[99;32])})),
                    Some("4")
                )
                .await
                .1["code"],
                3
            );
            let mut wrong = input(json!({"index":1}));
            wrong["network_identifier"]["network"] = "wrong".into();
            assert_eq!(
                post_height(address, "/block", &wrong, Some("4")).await.1["code"],
                2
            );
            let (status, genesis) =
                post_height(address, "/block", &input(json!({"index":0})), Some("4")).await;
            assert_eq!(status, 200);
            assert_eq!(genesis["block"]["timestamp"], 0);
            assert_eq!(
                genesis["block"]["block_identifier"],
                genesis["block"]["parent_block_identifier"]
            );
        }
        assert_eq!(
            db.view().unwrap().source().prefix(&[], 100_000).unwrap(),
            before
        );
        assert_eq!(pool.account_query_usage(), (0, 0));
        handle.importer().unwrap().stop();
        assert_eq!(
            post_height(
                listeners[0].status().address,
                "/block",
                &input(json!({"index":1})),
                None
            )
            .await
            .0,
            503
        );
        assert!(within(running.shutdown()).await.unwrap().status().joined);
    }
}

#[tokio::test]
async fn block_selection_and_replay_share_read_limits_and_worker_admission() {
    for resource in ["requests", "bytes", "admission"] {
        let lab = Lab::new();
        let prepared = construction::prepared(&lab, false, false, &construction::initial());
        let tx = transfer(prepared.configured());
        let db = prepared.configured().chain().database().clone();
        let mut running = prepared
            .launch(commands(&lab), || Ok(Default::default()))
            .unwrap();
        let mut handle = running.handle();
        ready(&mut handle).await;
        info::mine(&handle, 1, Kind::Key).await;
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
        pool.force_push(tx).unwrap().await.unwrap();
        info::mine(&handle, 1, Kind::Micro).await;
        let mut worker = transactions::worker();
        worker.admission.requests = 1;
        worker.admission.threads = 1;
        if resource == "requests" {
            worker.pipeline.process.read_requests = 1;
        }
        if resource == "bytes" {
            worker.pipeline.process.read_bytes = 1;
        }
        let mut config = listener();
        config.submissions.requests = 1;
        let listeners = running
            .listen_http_group(
                vec![
                    Config {
                        groups: ["dry-run".into()].into(),
                        ..super::super::config()
                    },
                    config,
                ],
                Some(worker),
            )
            .await
            .unwrap();
        let address = listeners[1].status().address;
        let before = db.view().unwrap().source().prefix(&[], 100_000).unwrap();
        let mut held = None;
        if resource == "admission" {
            let mut socket = TcpStream::connect(listeners[0].status().address)
                .await
                .unwrap();
            socket.write_all(b"POST /v3/dry-run HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: 10\r\nExpect: 100-continue\r\n\r\n").await.unwrap();
            let mut interim = [0; 25];
            within(socket.read_exact(&mut interim)).await.unwrap();
            assert_eq!(&interim, b"HTTP/1.1 100 Continue\r\n\r\n");
            held = Some(socket);
        }
        assert_eq!(
            post_height(address, "/block", &input(json!({"index":1})), Some("1"))
                .await
                .0,
            503
        );
        drop(held);
        if resource != "admission" {
            let mut wrong = input(json!({"index":1}));
            wrong["network_identifier"]["network"] = "wrong".into();
            assert_eq!(
                post_height(address, "/block", &wrong, Some("1")).await.1["code"],
                2
            );
        }

        if resource == "admission" {
            within(async {
                loop {
                    let (code, body) =
                        post_height(address, "/block", &input(json!({"index":1})), Some("1")).await;
                    if code == 200 {
                        assert_eq!(body["block"]["transactions"].as_array().unwrap().len(), 1);
                        break;
                    }
                    assert_eq!(code, 503);
                    tokio::task::yield_now().await;
                }
            })
            .await;
        }
        assert_eq!(
            db.view().unwrap().source().prefix(&[], 100_000).unwrap(),
            before
        );
        assert_eq!(pool.account_query_usage(), (0, 0));
        within(running.shutdown()).await.unwrap();
    }
}
