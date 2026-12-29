use super::*;
use ae_node::admin::Server;

async fn start(
    lab: &Lab,
    p: node::Prepared,
    path: &Path,
    enabled: bool,
) -> (node::Running, Server) {
    let mut settings = commands(lab);
    let node::Settings::OnDemand(s) = &mut settings else {
        unreachable!()
    };
    s.config.workers.gc.as_mut().unwrap().policy.enabled = enabled;
    let running = p.launch(settings, || Ok(Default::default())).unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    let gc = h.pow().unwrap().workers().unwrap().bindings().gc.unwrap();
    assert_eq!(gc.current().unwrap().info().unwrap().enabled, enabled);
    (running, Listener::bind(path).unwrap().start(h))
}

async fn stop(running: node::Running, server: Server) {
    server.stop_accepting();
    let exit = within(running.shutdown()).await.unwrap();
    within(server.join()).await.unwrap();
    assert!(exit.status().joined && exit.status().failure.is_none());
}

async fn scan(path: &Path, options: &[&str]) -> Response {
    let args = [
        OsString::from("--socket"),
        path.as_os_str().to_owned(),
        OsString::from("db_safe_access_scan"),
    ]
    .into_iter()
    .chain(options.iter().map(OsString::from));
    within(execute(Arguments::parse(args).unwrap()))
        .await
        .unwrap()
}

fn report(response: Response, expected: &[(&str, u64)]) {
    assert!(response.success, "{}", response.text);
    let mut lines = response.text.split_terminator('\n');
    for (tree, visits) in expected {
        assert_eq!(lines.next().unwrap(), format!("Start scan of {tree}"));
        let dots = lines.next().unwrap();
        assert!(!dots.is_empty() && dots.bytes().all(|b| b == b'.'));
        let result = lines.next().unwrap();
        let seconds = result
            .strip_prefix(&format!("Scan of {tree} SUCCESSFUL took "))
            .and_then(|s| s.strip_suffix(&format!("s - checked {visits} DB nodes")))
            .unwrap_or_else(|| {
                panic!("unexpected report for {tree} with {visits} visits: {result}")
            });
        let (whole, tenths) = seconds.split_once('.').unwrap();
        assert!(!whole.is_empty() && whole.bytes().all(|b| b.is_ascii_digit()));
        assert!(tenths.len() == 1 && tenths.as_bytes()[0].is_ascii_digit());
    }
    assert_eq!(lines.next(), Some(""));
    assert_eq!(lines.next(), Some("Scan COMPLETE"));
    assert_eq!(lines.next(), None);
    assert!(response.text.ends_with('\n'));
}

#[tokio::test]
async fn scan_reports_native_order_and_tree_counts() {
    let lab = Lab::new();
    // 187 first bytes span 12 high nibbles. One root, 12 branches and 187
    // long leaves give exactly 200 visits, even when references repeat.
    let mut allocation = json!({});
    for first in 0..187u8 {
        let mut account = [42; 32];
        account[0] = first;
        allocation[api::encode(ApiType::AccountPubkey, &account)] = json!(1000);
    }
    lab.write("alloc.json", serde_json::to_vec(&allocation).unwrap());
    let p = prepare(lab.services("on_demand", json!({"dev_mode":true}), Default::default()));
    let db = p.configured().chain().database().clone();
    let directory = socket::Directory::new();
    let path = directory.path();
    let (running, server) = start(&lab, p, &path, false).await;
    let initial = db.view().unwrap().status();
    let order = [
        ("accounts", 200),
        ("calls", 0),
        ("contracts", 0),
        ("oracles", 0),
        ("channels", 0),
        ("ns", 0),
    ];
    report(scan(&path, &[]).await, &order);
    report(scan(&path, &["--tree", "all"]).await, &order);
    report(scan(&path, &["-t", "accounts"]).await, &order[..1]);
    report(scan(&path, &["--tree", "ns"]).await, &order[5..]);
    report(scan(&path, &["--tree=all", "-tns"]).await, &order[5..]);
    report(scan(&path, &["-tcalls", "-taccounts"]).await, &order[..1]);
    report(scan(&path, &["-tns", "--tree=all"]).await, &order);
    assert_eq!(db.view().unwrap().status(), initial);
    stop(running, server).await;
}

async fn mine(h: &node::Handle, kind: Kind) {
    let pending = h
        .commands()
        .unwrap()
        .client
        .submit(Command::Blocks { count: 1, kind })
        .unwrap();
    let done = within(pending.wait()).await.unwrap();
    assert!(
        done.result.as_ref().unwrap().command.result.is_ok(),
        "{done:?}"
    );
}

fn accounts(db: &ae_storage::Database, block: Hash256) -> u64 {
    let view = db.view().unwrap();
    let root = view.require_record(block).unwrap().roots.state.accounts;
    let mut cursor = ae_trie::scan::Cursor::new(root, Default::default()).unwrap();
    while !cursor.is_complete() {
        cursor = cursor.page(view.source(), Default::default()).unwrap().next;
    }
    cursor.progress().nodes
}

#[tokio::test]
async fn scan_uses_the_key_state_until_the_next_generation() {
    let lab = Lab::new();
    let p = prepare(lab.services("on_demand", json!({"dev_mode":true}), Default::default()));
    let db = p.configured().chain().database().clone();
    let tx = transfer(p.configured());
    let directory = socket::Directory::new();
    let path = directory.path();
    let (running, server) = start(&lab, p, &path, false).await;
    let h = running.handle();
    mine(&h, Kind::Key).await;
    let key = db.view().unwrap().canonical_key(1).unwrap().unwrap();
    let initial = accounts(&db, key);
    assert!(initial > 0);
    let pool = h
        .pow()
        .unwrap()
        .workers()
        .unwrap()
        .bindings()
        .admission
        .current()
        .unwrap()
        .client;
    within(
        pool.push(tx, ae_mempool::pool::Event::Created, false)
            .unwrap(),
    )
    .await
    .unwrap();
    mine(&h, Kind::Micro).await;
    let status = db.view().unwrap().status();
    let micro = status.tip.unwrap();
    assert_ne!(micro, key);
    assert!(accounts(&db, micro) > initial);
    report(
        scan(&path, &["--tree", "accounts"]).await,
        &[("accounts", initial)],
    );
    assert_eq!(db.view().unwrap().status(), status);

    mine(&h, Kind::Key).await;
    let next = db.view().unwrap().canonical_key(2).unwrap().unwrap();
    let updated = accounts(&db, next);
    assert!(updated > initial);
    report(
        scan(&path, &["-t", "accounts"]).await,
        &[("accounts", updated)],
    );
    stop(running, server).await;
}

#[tokio::test]
async fn scan_aborts_while_gc_is_enabled() {
    let lab = Lab::new();
    let p = prepare(lab.services("on_demand", json!({"dev_mode":true}), Default::default()));
    let db = p.configured().chain().database().clone();
    let directory = socket::Directory::new();
    let path = directory.path();
    let (running, server) = start(&lab, p, &path, true).await;
    let initial = db.view().unwrap().status();
    let aborted = ok("Aborted! Scan is only available when Garbage Collect is OFF!\n");
    assert_eq!(scan(&path, &[]).await, aborted);
    assert_eq!(scan(&path, &["-t", "accounts"]).await, aborted);
    assert_eq!(db.view().unwrap().status(), initial);
    stop(running, server).await;
}

#[tokio::test]
async fn scan_requires_a_live_disabled_gc_worker() {
    let lab = Lab::new();
    let p = prepare(lab.services("on_demand", json!({"dev_mode":true}), Default::default()));
    let db = p.configured().chain().database().clone();
    let mut settings = commands(&lab);
    let node::Settings::OnDemand(s) = &mut settings else {
        unreachable!()
    };
    s.config.workers.gc = None;
    let running = p.launch(settings, || Ok(Default::default())).unwrap();
    let mut handle = running.handle();
    ready(&mut handle).await;
    assert!(handle.importer().is_some());
    assert!(
        handle
            .pow()
            .unwrap()
            .workers()
            .unwrap()
            .bindings()
            .gc
            .is_none()
    );
    let directory = socket::Directory::new();
    let path = directory.path();
    let server = Listener::bind(&path).unwrap().start(handle);
    let initial = db.view().unwrap().status();
    let aborted = ok("Aborted! Scan is only available when Garbage Collect is OFF!\n");
    assert_eq!(scan(&path, &[]).await, aborted);
    assert_eq!(scan(&path, &["--tree", "accounts"]).await, aborted);
    assert_eq!(db.view().unwrap().status(), initial);
    stop(running, server).await;
}
