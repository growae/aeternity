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

async fn wait_until(phase: &str, mut condition: impl FnMut() -> bool) {
    // Keep the runtime runnable so the paused clock cannot skip the boundary.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !condition() {
        assert!(
            std::time::Instant::now() < deadline,
            "queue condition timed out at {phase}"
        );
        tokio::task::yield_now().await;
    }
}

#[tokio::test]
async fn rosetta_expires_older_requests_before_releasing_younger_work_on_each_queue() {
    let lab = Lab::new();
    let prepared = update_jobs::with_regulators(
        &lab,
        json!({
            "http_read":{"counter":1,"rate":0,"max_size":13,"max_time":10},
            "http_update":{"counter":1,"rate":0,"max_size":9,"max_time":30}
        }),
        None,
    );
    let db = prepared.configured().chain().database().clone();
    let mut running = prepared
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut handle = running.handle();
    ready(&mut handle).await;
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
    let submitted = pool.info().submitted;
    let before = db.view().unwrap().source().prefix(&[], 100000).unwrap();

    let external = Config {
        groups: ["external".into()].into(),
        timeout: Duration::from_secs(10),
        ..config()
    };
    let reads = external.read_probe.clone();
    let updates = external.update_probe.clone();
    let mut read = reads.hold_next();
    let mut update = updates.hold_next();
    // All 22 validated requests retain a worker and reservation through
    // queue admission. Six operations reserve 96 MiB above the base cost.
    // The test inputs themselves each fit within 32 KiB.
    let rosetta = Config {
        body_bytes: 32 << 10,
        submissions: ae_node::http::SubmissionLimits {
            threads: 22,
            requests: 22,
            work_bytes: (22 * 129 + 6 * 96) << 20,
            ..Default::default()
        },
        ..listener()
    };
    let servers = running
        .listen_http_group(vec![external, rosetta], Some(transactions::worker()))
        .await
        .unwrap();
    let a = servers[0].status().address;
    let b = servers[1].status().address;
    let active_read = tokio::spawn(async move { get(a, "/v3/key-blocks/current/height").await });
    let active_update = tokio::spawn(async move { get(a, "/v3/currency").await });
    within(read.entered()).await.unwrap();
    within(update.entered()).await.unwrap();
    let counts = || {
        let r = reads.status().unwrap();
        let u = updates.status().unwrap();
        assert!(!r.closed && !u.closed);
        (r.active, r.waiting, u.active, u.waiting)
    };
    let cases = requests();
    let body = |route| {
        cases
            .iter()
            .find(|(path, _)| *path == route)
            .unwrap()
            .1
            .clone()
    };
    let list = body("/network/list");
    let derive = body("/construction/derive");
    tokio::time::pause();
    let mut older_reads = Vec::new();
    let mut older_updates = Vec::new();
    for (path, input) in cases {
        let group = if path.starts_with("/construction/") {
            &mut older_updates
        } else {
            &mut older_reads
        };
        group.push(tokio::spawn(async move {
            rejected(b, path, &input, true).await
        }));
    }
    wait_until("all older requests waiting", || counts() == (1, 12, 1, 8)).await;
    tokio::time::advance(Duration::from_millis(4)).await;
    let younger_read = tokio::spawn(async move { post(b, "/network/list", &list).await });
    let younger_update =
        tokio::spawn(async move { post(b, "/construction/derive", &derive).await });
    wait_until("both younger requests waiting", || {
        counts() == (1, 13, 1, 9)
    })
    .await;
    assert!(read.release() && update.release());
    wait_until("counter release", || {
        active_read.is_finished() && active_update.is_finished()
    })
    .await;
    assert_eq!(active_read.await.unwrap().0, 200);
    assert_eq!(active_update.await.unwrap().0, 200);
    assert_eq!(counts(), (0, 13, 0, 9));

    // A released counter leaves the existing timer armed. Check before each
    // deadline, then deliver the timer two milliseconds late. Only
    // the younger request is still eligible at that point.
    tokio::time::advance(Duration::from_millis(5)).await;
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
    assert_eq!(counts(), (0, 13, 0, 9));
    tokio::time::advance(Duration::from_millis(3)).await;
    wait_until("read expiration", || {
        younger_read.is_finished() && older_reads.iter().all(|t| t.is_finished())
    })
    .await;
    for task in older_reads {
        task.await.unwrap();
    }
    assert_eq!(younger_read.await.unwrap().0, 200);
    assert_eq!(counts(), (0, 0, 0, 9));
    assert!(!younger_update.is_finished());
    tokio::time::advance(Duration::from_millis(17)).await;
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
    assert_eq!(counts(), (0, 0, 0, 9));
    tokio::time::advance(Duration::from_millis(3)).await;
    wait_until("update expiration", || {
        younger_update.is_finished() && older_updates.iter().all(|t| t.is_finished())
    })
    .await;
    for task in older_updates {
        task.await.unwrap();
    }
    assert_eq!(younger_update.await.unwrap().0, 200);
    assert_eq!(counts(), (0, 0, 0, 0));
    tokio::time::resume();
    assert_eq!(pool.info().submitted, submitted);
    assert_eq!(pool.account_query_usage(), (0, 0));
    assert_eq!(
        db.view().unwrap().source().prefix(&[], 100000).unwrap(),
        before
    );
    running.shutdown().await.unwrap();
    assert!(reads.status().unwrap().closed && updates.status().unwrap().closed);
    assert!(
        servers
            .iter()
            .all(|s| s.status().joined && s.status().active == 0)
    );
}
