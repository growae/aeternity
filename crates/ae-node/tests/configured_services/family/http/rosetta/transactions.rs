use super::*;
use ae_node::http::DryRunConfig;

pub(super) fn worker() -> DryRunConfig {
    DryRunConfig::new(
        env!("CARGO_BIN_EXE_ae-dry-run-worker").into(),
        std::env::temp_dir(),
    )
}
pub(super) fn body(tx: &ae_mempool::pool::Signed) -> Value {
    json!({"network_identifier":{"blockchain":"aeternity","network":"ignored"},"transaction_identifier":{"hash":api::encode(ApiType::TxHash,tx.hash().as_ref())}})
}
pub(super) fn expected(tx: &ae_mempool::pool::Signed) -> Value {
    let account = api::encode(ApiType::AccountPubkey, payer().public_key().as_ref());
    let recipient = api::encode(ApiType::AccountPubkey, &[43; 32]);
    let operation = |i, kind, account, value| json!({"operation_identifier":{"index":i},"type":kind,"status":"SUCCESS","account":{"address":account},"amount":{"value":value,"currency":{"symbol":"AE","decimals":18}}});
    json!({"transaction":{"transaction_identifier":body(tx)["transaction_identifier"],"operations":[operation(0,"Chain.fee",account.clone(),"-100000000000000"),operation(1,"Spend.amount",account,"-7"),operation(2,"Spend.amount",recipient,"7")]}})
}

#[tokio::test]
async fn transaction_routes_replay_pending_and_mined_prefixes_without_mutating_either_store() {
    for persist in [false, true] {
        let lab = Lab::new();
        let prepared = construction::prepared(&lab, persist, false, &construction::initial());
        let first = transfer_with_nonce(prepared.configured(), 1);
        let target = transfer_with_nonce(prepared.configured(), 2);
        let future = transfer_with_nonce(prepared.configured(), 4);
        let db = prepared.configured().chain().database().clone();
        let mut running = prepared
            .launch(commands(&lab), || Ok(Default::default()))
            .unwrap();
        let mut handle = running.handle();
        ready(&mut handle).await;
        info::mine(&handle, 1, Kind::Key).await;
        let key = db.view().unwrap().canonical_key(1).unwrap().unwrap();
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
        for tx in [&future, &target, &first] {
            pool.force_push(tx.clone()).unwrap().await.unwrap();
        }
        let listeners = running
            .listen_http_group(
                [Target::Rosetta, Target::RosettaOffline]
                    .into_iter()
                    .map(|target| Config {
                        target,
                        groups: ["Block".into(), "Mempool".into()].into(),
                        timeout: Duration::from_secs(5),
                        ..config()
                    })
                    .collect(),
                Some(worker()),
            )
            .await
            .unwrap();
        let mut mined = body(&target);
        mined["block_identifier"] =
            json!({"index":1,"hash":api::encode(ApiType::KeyBlockHash,key.as_ref())});
        let before = db.view().unwrap().source().prefix(&[], 100000).unwrap();
        let expected = expected(&target);
        for listener in &listeners {
            let address = listener.status().address;
            assert_eq!(
                post_height(address, "/mempool/transaction", &body(&target), Some("1")).await,
                (200, expected.clone())
            );
            assert_eq!(
                post_height(address, "/block/transaction", &mined, Some("1"))
                    .await
                    .1["code"],
                3
            );
            let mut missing = body(&target);
            missing["transaction_identifier"]["hash"] =
                json!(api::encode(ApiType::TxHash, &[99; 32]));
            assert_eq!(
                post_height(address, "/mempool/transaction", &missing, Some("1")).await,
                (500, json!({"reason":"Internal server error"}))
            );
            // Nonce 4 cannot execute without nonce 3; Rosetta must not treat
            // the rejected result as a successful empty transaction.
            assert_eq!(
                post_height(address, "/mempool/transaction", &body(&future), Some("1")).await,
                (500, json!({"reason":"Internal server error"}))
            );
        }
        assert_eq!(
            db.view().unwrap().source().prefix(&[], 100000).unwrap(),
            before
        );
        assert_eq!(pool.account_query_usage(), (0, 0));
        let workers = handle.pow().unwrap().workers().unwrap();
        let generation = workers.status().admission_generation;
        let command_generation = handle.commands().unwrap().number;
        workers
            .restart(ae_sync::runtime::workers::Child::Admission, generation)
            .unwrap()
            .wait()
            .await
            .unwrap();
        within(async {
            while !handle.status().ready
                || handle
                    .commands()
                    .is_none_or(|c| c.number <= command_generation)
            {
                handle.changed().await.unwrap();
            }
        })
        .await;
        let replacement = workers.bindings().admission.current().unwrap().client;
        assert!(!replacement.same_worker(&pool));
        assert_eq!(
            post_height(
                listeners[0].status().address,
                "/mempool/transaction",
                &body(&target),
                Some("1")
            )
            .await,
            (200, expected.clone())
        );
        assert_eq!(pool.account_query_usage(), (0, 0));
        assert_eq!(replacement.account_query_usage(), (0, 0));
        info::mine(&handle, 1, Kind::Micro).await;
        let location = db.view().unwrap().location(target.hash()).unwrap().unwrap();
        let micro = db.view().unwrap().block(location).unwrap().unwrap();
        assert!(matches!(micro,ae_chain::block::Block::Micro(ref b)if b.transactions.len()==2));
        let before = db.view().unwrap().source().prefix(&[], 100000).unwrap();
        for listener in &listeners {
            let address = listener.status().address;
            assert_eq!(
                post_height(address, "/block/transaction", &mined, Some("1")).await,
                (200, expected.clone())
            );
            assert_eq!(
                post_height(address, "/mempool/transaction", &body(&target), Some("1")).await,
                (500, json!({"reason":"Internal server error"}))
            );
            let mut mismatched = mined.clone();
            mismatched["block_identifier"]["index"] = 0.into();
            assert_eq!(
                post_height(address, "/block/transaction", &mismatched, Some("1"))
                    .await
                    .1["code"],
                3
            );
            mismatched = mined.clone();
            mismatched["block_identifier"]["hash"] = "bad".into();
            assert_eq!(
                post_height(address, "/block/transaction", &mismatched, Some("1")).await,
                (500, json!({"reason":"Internal server error"}))
            );
        }
        assert_eq!(
            db.view().unwrap().source().prefix(&[], 100000).unwrap(),
            before
        );
        handle.importer().unwrap().stop();
        assert_eq!(
            post_height(
                listeners[0].status().address,
                "/block/transaction",
                &mined,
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
async fn transaction_replay_shares_worker_capacity_and_releases_abandoned_body_reservations() {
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
    pool.force_push(tx.clone()).unwrap().await.unwrap();
    let mut replay = worker();
    replay.admission.requests = 1;
    replay.admission.threads = 1;
    let mut rosetta = Config {
        target: Target::Rosetta,
        groups: ["Mempool".into(), "Block".into()].into(),
        timeout: Duration::from_secs(5),
        ..config()
    };
    rosetta.submissions.requests = 1;
    let listeners = running
        .listen_http_group(
            vec![
                Config {
                    groups: ["dry-run".into()].into(),
                    timeout: Duration::from_secs(5),
                    ..config()
                },
                rosetta,
            ],
            Some(replay),
        )
        .await
        .unwrap();
    let address = listeners[1].status().address;
    let before = db.view().unwrap().source().prefix(&[], 100_000).unwrap();
    // Reserve the shared execution worker with an unfinished public dry-run.
    let mut slow = TcpStream::connect(listeners[0].status().address)
        .await
        .unwrap();
    slow.write_all(b"POST /v3/dry-run HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: 10\r\nExpect: 100-continue\r\n\r\n").await.unwrap();
    let mut interim = [0; 25];
    within(slow.read_exact(&mut interim)).await.unwrap();
    assert_eq!(&interim, b"HTTP/1.1 100 Continue\r\n\r\n");
    let submitted = pool.info().submitted;
    assert_eq!(
        post_height(address, "/mempool/transaction", &body(&tx), Some("1"))
            .await
            .0,
        503
    );
    assert_eq!(pool.info().submitted, submitted);
    assert_eq!(pool.account_query_usage(), (0, 0));
    drop(slow);
    within(async {
        loop {
            let result = post_height(address, "/mempool/transaction", &body(&tx), Some("1")).await;
            if result.0 == 200 {
                assert_eq!(result.1, expected(&tx));
                break;
            }
            assert_eq!(result.0, 503);
            tokio::task::yield_now().await;
        }
    })
    .await;
    // Rosetta also reserves bounded parsing/selection memory before body reads.
    let mut slow = TcpStream::connect(address).await.unwrap();
    slow.write_all(b"POST /mempool/transaction HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: 200\r\nExpect: 100-continue\r\n\r\n").await.unwrap();
    within(slow.read_exact(&mut interim)).await.unwrap();
    assert_eq!(&interim, b"HTTP/1.1 100 Continue\r\n\r\n");
    assert_eq!(
        post_height(address, "/mempool/transaction", &body(&tx), Some("1"))
            .await
            .0,
        503
    );
    drop(slow);
    within(async {
        loop {
            let result = post_height(address, "/mempool/transaction", &body(&tx), Some("1")).await;
            if result.0 == 200 {
                assert_eq!(result.1, expected(&tx));
                break;
            }
            assert_eq!(result.0, 503);
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert_eq!(
        db.view().unwrap().source().prefix(&[], 100_000).unwrap(),
        before
    );
    assert_eq!(pool.account_query_usage(), (0, 0));
    assert!(within(running.shutdown()).await.unwrap().status().joined);
}
