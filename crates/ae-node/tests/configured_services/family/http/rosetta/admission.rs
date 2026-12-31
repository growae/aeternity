use super::*;
use ae_node::http::test_support::{ReadHold, ReadProbe, UpdateProbe};

fn listener() -> Config {
    Config {
        target: Target::Rosetta,
        groups: [
            "Account",
            "Network",
            "Block",
            "Mempool",
            "Construction",
            "Events",
            "Search",
            "Call",
        ]
        .into_iter()
        .map(str::to_owned)
        .collect(),
        timeout: Duration::from_secs(10),
        ..config()
    }
}

// Use the original dispatch inputs, including both transaction endpoints.
// Failure injection here is through a real listener and its shared queues.
fn requests() -> Vec<(&'static str, Value)> {
    let mut cases = Vec::new();
    for (fixture, routes) in [
        (
            include_str!("../../../../fixtures/erlang_rosetta_core.json"),
            &[
                ("networkList", "/network/list"),
                ("networkOptions", "/network/options"),
                ("accountCoins", "/account/coins"),
                ("call", "/call"),
                ("eventsBlocks", "/events/blocks"),
                ("searchTransactions", "/search/transactions"),
                ("constructionDerive", "/construction/derive"),
                ("constructionPreprocess", "/construction/preprocess"),
                ("constructionPayloads", "/construction/payloads"),
                ("constructionCombine", "/construction/combine"),
                ("constructionHash", "/construction/hash"),
                ("constructionParse", "/construction/parse"),
            ][..],
        ),
        (
            include_str!("../../../../fixtures/erlang_rosetta_pool.json"),
            &[
                ("mempool", "/mempool"),
                ("constructionMetadata", "/construction/metadata"),
            ],
        ),
        (
            include_str!("../../../../fixtures/erlang_rosetta_chain.json"),
            &[
                ("networkStatus", "/network/status"),
                ("accountBalance", "/account/balance"),
                ("constructionSubmit", "/construction/submit"),
            ],
        ),
        (
            include_str!("../../../../fixtures/erlang_rosetta_transactions.json"),
            &[
                ("mempoolTransaction", "/mempool/transaction"),
                ("blockTransaction", "/block/transaction"),
            ],
        ),
        (
            include_str!("../../../../fixtures/erlang_rosetta_block.json"),
            &[("block", "/block")],
        ),
    ] {
        let corpus: Value = serde_json::from_str(fixture).unwrap();
        let rows = corpus["rows"].as_array().unwrap();
        for &(op, path) in routes {
            let row = rows
                .iter()
                .find(|r| {
                    r["operation"] == op
                        && r["failure"] == "none"
                        && matches!(r["label"].as_str(), Some("base" | "valid"))
                })
                .unwrap();
            cases.push((path, row["input"].clone()));
        }
    }
    assert_eq!(cases.len(), 20);
    cases
}

async fn rejected(address: SocketAddr, path: &str, body: &Value, overload: bool) {
    let body = body.to_string();
    let (code,headers,raw)=request(address,&format!("POST {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",body.len())).await;
    let (reason, delay) = if overload {
        ("Temporary overload", "3")
    } else {
        ("Not yet started", "30")
    };
    assert_eq!(code, 503, "{path}: {}", String::from_utf8_lossy(&raw));
    assert_eq!(headers["retry-after"], delay, "{path}");
    assert_eq!(
        serde_json::from_slice::<Value>(&raw).unwrap(),
        json!({"reason":reason}),
        "{path}"
    );
}

// Arm both observers before any failures. If a rejected request were
// admitted to either real queue, it would consume the corresponding hold
// and recovery would never reach the barrier.
struct FirstAdmissions {
    read: ReadHold,
    update: ReadHold,
}
impl FirstAdmissions {
    fn observe(config: &Config) -> Self {
        Self {
            read: config.read_probe.hold_next(),
            update: config.update_probe.hold_next(),
        }
    }

    async fn release(mut self) {
        within(self.update.entered()).await.unwrap();
        assert!(self.update.release());
        within(self.read.entered()).await.unwrap();
        assert!(self.read.release());
    }
}

// After rejection the same HTTP owner must accept work again, including
// pending and mined replay using the actual isolated worker.
async fn recovered(
    holds: FirstAdmissions,
    cases: &[(&str, Value)],
    address: SocketAddr,
    handle: &node::Handle,
    key: ae_types::Hash256,
    tx: &ae_mempool::pool::Signed,
) {
    let (_, derive) = cases
        .iter()
        .find(|x| x.0 == "/construction/derive")
        .unwrap();
    let pending = transactions::body(tx);
    let expected = transactions::expected(tx);
    let retry = async {
        assert_eq!(
            post_height(address, "/construction/derive", derive, Some("1"))
                .await
                .0,
            200
        );
        assert_eq!(
            post_height(address, "/mempool/transaction", &pending, Some("1")).await,
            (200, expected.clone())
        );
    };
    tokio::join!(retry, holds.release());
    info::mine(handle, 1, Kind::Micro).await;
    let mut mined = pending;
    mined["block_identifier"] =
        json!({"index":1,"hash":api::encode(ApiType::KeyBlockHash,key.as_ref())});
    assert_eq!(
        post_height(address, "/block/transaction", &mined, Some("1")).await,
        (200, expected)
    );
}

#[tokio::test]
async fn rosetta_rejects_overload_before_execution_and_releases_both_queues() {
    let cases = requests();
    let lab = Lab::new();
    let single = json!({"counter":1,"rate":0,"max_size":1,"max_time":0});
    let prepared =
        update_jobs::with_regulators(&lab, json!({"http_read":single,"http_update":single}), None);
    let tx = transfer(prepared.configured());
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
    pool.force_push(tx.clone()).unwrap().await.unwrap();
    let reads = ReadProbe::default();
    let updates = UpdateProbe::default();
    let external = Config {
        groups: ["external".into()].into(),
        read_probe: reads.clone(),
        update_probe: updates.clone(),
        timeout: Duration::from_secs(10),
        ..config()
    };
    let rosetta = listener();
    let holds = FirstAdmissions::observe(&rosetta);
    let servers = running
        .listen_http_group(vec![external, rosetta], Some(transactions::worker()))
        .await
        .unwrap();
    let a = servers[0].status().address;
    let b = servers[1].status().address;
    let before = db.view().unwrap().source().prefix(&[], 100000).unwrap();
    let submitted = pool.info().submitted;
    for update in [false, true] {
        let path = if update {
            "/v3/currency"
        } else {
            "/v3/key-blocks/current/height"
        };
        let status = || {
            if update {
                updates.status().unwrap()
            } else {
                reads.status().unwrap()
            }
        };
        let mut held = if update {
            updates.hold_next()
        } else {
            reads.hold_next()
        };
        let first = tokio::spawn(async move { get(a, path).await });
        within(held.entered()).await.unwrap();
        let second = tokio::spawn(async move { get(a, path).await });
        within(async {
            while status().waiting != 1 {
                tokio::task::yield_now().await
            }
        })
        .await;
        let mut count = 0;
        for (route, body) in &cases {
            if route.starts_with("/construction/") != update {
                continue;
            }
            rejected(b, route, body, true).await;
            assert_eq!((status().active, status().waiting), (1, 1));
            count += 1;
        }
        assert_eq!(count, if update { 8 } else { 12 });
        // Validation precedes admission even for an overloaded read queue.
        if !update {
            for path in ["/block/transaction", "/mempool/transaction"] {
                assert_eq!(post_height(b, path, &json!({}), Some("1")).await.0, 400);
            }
        }
        assert!(held.release());
        assert_eq!(within(first).await.unwrap().0, 200);
        assert_eq!(within(second).await.unwrap().0, 200);
        within(async {
            while status().active != 0 || status().waiting != 0 {
                tokio::task::yield_now().await
            }
        })
        .await;
    }
    assert_eq!(pool.info().submitted, submitted);
    assert_eq!(pool.account_query_usage(), (0, 0));
    assert_eq!(
        db.view().unwrap().source().prefix(&[], 100000).unwrap(),
        before
    );
    recovered(holds, &cases, b, &handle, key, &tx).await;
    running.shutdown().await.unwrap();
    assert!(
        servers
            .iter()
            .all(|s| s.status().joined && s.status().active == 0)
    );
}

#[tokio::test]
async fn rosetta_rejects_unready_before_queueing_and_recovers_transaction_replay() {
    let cases = requests();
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
    let key = db.view().unwrap().canonical_key(1).unwrap().unwrap();
    let workers = handle.pow().unwrap().workers().unwrap();
    let command = handle.commands().unwrap().number;
    let generation = workers.status().admission_generation;
    let pool = workers.bindings().admission.current().unwrap().client;
    let config = listener();
    let holds = FirstAdmissions::observe(&config);
    let reads = config.read_probe.clone();
    let updates = config.update_probe.clone();
    let servers = running
        .listen_http_group(vec![config], Some(transactions::worker()))
        .await
        .unwrap();
    let server = &servers[0];
    let addr = server.status().address;
    let before = db.view().unwrap().status();
    let (gate, waiting, release) = specification::hold_push();
    let binding = db.instrumentation().bind(gate.clone()).unwrap();
    let pushed = pool
        .push(tx.clone(), ae_mempool::pool::Event::Created, false)
        .unwrap();
    within(waiting).await.unwrap();
    let restart = workers
        .restart(workers::Child::Admission, generation)
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while handle.status().ready || workers.status().ready || pool.info().accepting {
            assert!(handle.status().running && handle.status().failure.is_none());
            tokio::task::yield_now().await;
        }
        for (path, input) in &cases {
            specification::held(&handle, &workers, &pool, server, &gate);
            rejected(addr, path, input, false).await;
            for state in [reads.status().unwrap(), updates.status().unwrap()] {
                assert_eq!((state.active, state.waiting), (0, 0));
            }
        }
        specification::held(&handle, &workers, &pool, server, &gate);
        assert_eq!(db.view().unwrap().status(), before);
    })
    .await
    .expect("held worker restart");
    drop(release);
    assert!(matches!(
        within(pushed).await.unwrap().outcome,
        ae_mempool::pool::PushOutcome::Accepted { inserted: true, .. }
    ));
    assert!(within(restart.wait()).await.unwrap() > generation);
    drop(binding);
    within(async {
        while !handle.status().ready || handle.commands().is_none_or(|c| c.number <= command) {
            handle.changed().await.unwrap();
        }
    })
    .await;
    let replacement = workers.bindings().admission.current().unwrap().client;
    assert!(!replacement.same_worker(&pool));
    recovered(holds, &cases, addr, &handle, key, &tx).await;
    assert_eq!(replacement.account_query_usage(), (0, 0));
    running.shutdown().await.unwrap();
    assert!(server.status().joined && server.status().active == 0);
}
