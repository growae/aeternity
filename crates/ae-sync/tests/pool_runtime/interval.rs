use super::*;
use pool::interval::{ReadError, Reader, Selection};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, AtomicUsize, Ordering},
};

async fn empty_finish(
    remote: &net::Client,
    events: &mut net::Events,
    error: bool,
    phase: &mut &'static str,
) -> Result<(), String> {
    let tree = Snapshot::build([], Default::default()).map_err(|e| format!("{e:?}"))?;
    for step in 0..4 {
        *phase = ["pool Init", "pool Unfold", "pool Get", "pool Finish"][step];
        let received = tokio::time::timeout(Duration::from_secs(15), events.recv())
            .await
            .map_err(|_| "request observation exceeded bound")?
            .ok_or("remote closed before Finish")?;
        let net::Event::Message(message) = received else {
            return Err("unexpected non-message event".into());
        };
        let request =
            wire::Request::from_message(message.message()).map_err(|e| format!("{e:?}"))?;
        let reply = match (step, request) {
            (0, wire::Request::Init) => wire::Reply::Init,
            (1, wire::Request::Unfold(values)) => wire::Reply::Unfold(
                tree.respond_wire(&values, Default::default())
                    .map_err(|e| format!("{e:?}"))?,
            ),
            (2, wire::Request::Get(values)) if values.is_empty() => {
                wire::Reply::Transactions(vec![])
            }
            (3, wire::Request::Finish(true)) => wire::Reply::Finished(false),
            (_, other) => return Err(format!("unexpected pool step {step}: {other:?}")),
        };
        let response = if step == 3 && error {
            message::Message::response_error(
                message::Kind::PoolFinish,
                b"rejected".to_vec(),
                Default::default(),
            )
        } else {
            reply.into_response(Default::default())
        }
        .map_err(|e| format!("{e:?}"))?;
        let ticket = remote.send(&response).map_err(|e| format!("{e:?}"))?;
        let sent = tokio::time::timeout(Duration::from_secs(15), ticket)
            .await
            .map_err(|_| "response write exceeded bound")?
            .map_err(|e| format!("{e:?}"))?;
        if !matches!(sent, net::Reply::Sent) {
            return Err("unexpected response ticket".into());
        }
    }
    Ok(())
}
async fn interval_status(
    handle: &mut Handle,
    predicate: impl Fn(&pool::Status) -> bool,
) -> Result<pool::Status, String> {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let status = handle.status();
            if predicate(&status) {
                return Ok(status);
            }
            if !status.running {
                return Err(format!("pool stopped before condition: {status:?}"));
            }
            handle.changed().await.map_err(|e| format!("{e:?}"))?;
        }
    })
    .await
    .map_err(|_| "pool status exceeded bound")?
}
async fn interval_join<T>(mut task: JoinHandle<T>) -> Result<T, String> {
    match tokio::time::timeout(Duration::from_secs(15), &mut task).await {
        Ok(result) => result.map_err(|e| format!("{e:?}")),
        Err(_) => {
            task.abort();
            let _ = task.await;
            Err("owned task exceeded joined shutdown bound".into())
        }
    }
}
#[tokio::test]
async fn successful_wire_finish_selects_once_and_cooldown_keeps_its_selected_deadline() {
    let node = Node::new();
    let reads = Arc::new(AtomicUsize::new(0));
    let selected_at = Arc::new(Mutex::new(None));
    // All sockets and blocking workers use the same real clock. Advancing only
    // Tokio time would put subsequent worker-created wire deadlines in the past.
    let interval_ms = 250;
    let millis = Arc::new(AtomicU64::new(interval_ms));
    let count = reads.clone();
    let value = millis.clone();
    let timestamp = selected_at.clone();
    let (mut handle, _events, service) = pool::create_with_interval(
        node.db.clone(),
        node.client(),
        Config::default(),
        Reader::new(move || {
            if count.fetch_add(1, Ordering::SeqCst) == 0 {
                *timestamp.lock().unwrap() = Some(std::time::Instant::now());
            }
            Ok(Selection::legacy(value.load(Ordering::SeqCst)))
        }),
    )
    .unwrap();
    let task = tokio::spawn(service.run());
    let (local, (remote, mut events, driver)) = pair(201, 202).await;
    let peer = local.0.peer();
    let driver = tokio::spawn(driver.run());
    let mut phase = "attach";
    let mut round = 1;
    let result = async {
        tokio::time::timeout(
            Duration::from_secs(15),
            handle
                .attach(connection(local), true)
                .map_err(|e| format!("{e:?}"))?
                .wait(),
        )
        .await
        .map_err(|_| "attach exceeded bound")?
        .map_err(|e| format!("{e:?}"))?;
        empty_finish(&remote, &mut events, false, &mut phase).await?;
        phase = "first completed callback";
        let status = interval_status(&mut handle, |s| s.counts.completed == 1).await?;
        if status.local != Local::Cooldown || reads.load(Ordering::SeqCst) != 1 {
            return Err(format!("expected one selection and cooldown: {status:?}"));
        }
        phase = "first cooldown trigger";
        if tokio::time::timeout(
            Duration::from_secs(15),
            handle
                .synchronize(peer)
                .map_err(|e| format!("{e:?}"))?
                .wait(),
        )
        .await
        .map_err(|_| "cooldown trigger exceeded bound")?
        .map_err(|e| format!("{e:?}"))?
        {
            return Err("cooldown accepted premature synchronization".into());
        }
        millis.store(0, Ordering::SeqCst);
        // The already-selected timer remains installed after its source changes.
        phase = "selected cooldown expiry";
        let status = interval_status(&mut handle, |s| s.local == Local::Idle).await?;
        let elapsed = selected_at
            .lock()
            .unwrap()
            .ok_or("missing selection time")?
            .elapsed();
        if elapsed < Duration::from_millis(interval_ms)
            || reads.load(Ordering::SeqCst) != 1
            || status.operations != 0
        {
            return Err(format!(
                "selected deadline or read count changed: elapsed={elapsed:?}, status={status:?}"
            ));
        }
        round = 2;
        phase = "second synchronization trigger";
        if !tokio::time::timeout(
            Duration::from_secs(15),
            handle
                .synchronize(peer)
                .map_err(|e| format!("{e:?}"))?
                .wait(),
        )
        .await
        .map_err(|_| "second trigger exceeded bound")?
        .map_err(|e| format!("{e:?}"))?
        {
            return Err("eligible peer did not synchronize".into());
        }
        empty_finish(&remote, &mut events, true, &mut phase).await?;
        phase = "second completed callback";
        let status = interval_status(&mut handle, |s| {
            s.counts.completed == 2 && s.local == Local::Idle
        })
        .await?;
        if status.counts.interval_reads != 2 || reads.load(Ordering::SeqCst) != 2 {
            return Err(format!("expected exactly two selections: {status:?}"));
        }
        Ok::<(), String>(())
    }
    .await;
    let observed = handle.status();
    let remote_before_stop = remote.monitor().exit();
    handle.shutdown();
    remote.shutdown();
    let ended = interval_join(task).await;
    let remote_join = interval_join(driver).await;
    // The Events receiver remains owned until both tasks have been joined.
    drop(events);
    assert_eq!(
        result,
        Ok(()),
        "round={round}, phase={phase}, pool={observed:?}, remote={remote_before_stop:?}, joined={ended:?}"
    );
    assert!(remote_join.is_ok(), "remote owner: {remote_join:?}");
    let ended = ended.unwrap();
    assert!(!ended.running);
    assert_eq!((ended.peers, ended.operations, ended.incoming), (0, 0, 0));
}

#[tokio::test]
async fn late_interval_failure_keeps_admission_receipts_and_joins_all_pool_owners() {
    let source = Node::new();
    let destination = Node::new();
    let good = transaction();
    source
        .client()
        .push(good.clone(), Event::Created, false)
        .unwrap()
        .await
        .unwrap();
    let (a, _ae, at) = source.service(Config::default());
    let (b, _be, service) = pool::create_with_interval(
        destination.db.clone(),
        destination.client(),
        Config::default(),
        Reader::new(|| Err(ReadError::Expansion)),
    )
    .unwrap();
    let bt = tokio::spawn(service.run());
    let (ac, bc) = pair(203, 204).await;
    within(a.attach(connection(ac), false).unwrap().wait())
        .await
        .unwrap();
    within(b.attach(connection(bc), true).unwrap().wait())
        .await
        .unwrap();
    let status = within(bt).await.unwrap();
    stop(a, at).await;
    assert!(!status.running);
    assert_eq!(status.interval_failure, Some(ReadError::Expansion));
    assert_eq!(
        (status.peers, status.operations, status.incoming),
        (0, 0, 0)
    );
    assert_eq!(
        (
            status.counts.fetched,
            status.counts.admitted,
            status.counts.rejected
        ),
        (1, 1, 0)
    );
    assert_eq!(
        (status.counts.completed, status.counts.interval_reads),
        (0, 1)
    );
    assert_eq!(
        destination.db.pool_view().unwrap().members(10).unwrap(),
        vec![good.hash()]
    );
    assert!(matches!(
        b.synchronize(PeerPublicKey([0; 32])),
        Err(pool::Error::Closed)
    ));
}
