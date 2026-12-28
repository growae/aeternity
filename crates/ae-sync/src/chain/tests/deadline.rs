use super::*;

fn generation(importer: &Importer, data: &[Block]) -> Ticket {
    importer
        .import(
            packet(&data[2], &data[1..2], Direction::Backward),
            data[2].hash().unwrap(),
            Direction::Backward,
            NOW,
        )
        .unwrap()
}

async fn prepared(timeout: Duration) -> (Temporary, Importer, Vec<Block>) {
    let (temp, mut importer) = setup(Config::default());
    let data = fixtures::blocks(&NetworkProfile::mainnet());
    importer
        .import_block(data[0].encode().unwrap(), NOW)
        .unwrap()
        .wait()
        .await
        .unwrap();
    within(importer.jobs.drain()).await;
    Arc::get_mut(&mut importer.context).unwrap().config.timeout = timeout;
    (temp, importer, data)
}

#[tokio::test]
async fn acknowledged_micro_block_renews_the_next_block_deadline() {
    let period = Duration::from_secs(1);
    let (_temp, mut importer, data) = prepared(period).await;
    Arc::get_mut(&mut importer.context).unwrap().commit_hook = Some(Arc::new(move |db, update| {
        std::thread::sleep(Duration::from_millis(610));
        db.commit(update)
    }));
    let start = std::time::Instant::now();
    let report = within(generation(&importer, &data).wait()).await.unwrap();
    assert!(start.elapsed() > period);
    assert_eq!(report.accepted.len(), 2);
    for (accepted, block) in report.accepted.iter().zip(&data[1..3]) {
        assert_eq!(accepted.hash, block.hash().unwrap());
        assert!(matches!(accepted.outcome, Outcome::Committed { .. }));
    }
    assert_eq!(
        importer.context.db.view().unwrap().status().tip,
        Some(data[2].hash().unwrap())
    );
    importer.stop();
    within(importer.join()).await;
}

#[tokio::test]
async fn later_rejection_after_slow_acknowledgement_preserves_exact_prefix() {
    let (_temp, mut importer, data) = prepared(Duration::from_secs(1)).await;
    let count = AtomicU64::new(0);
    Arc::get_mut(&mut importer.context).unwrap().commit_hook = Some(Arc::new(move |db, update| {
        std::thread::sleep(Duration::from_millis(610));
        if count.fetch_add(1, Ordering::SeqCst) == 0 {
            db.commit(update)
        } else {
            Err(repository::Error::ResourceLimit)
        }
    }));
    let failure = within(generation(&importer, &data).wait())
        .await
        .unwrap_err();
    assert_eq!(
        failure.error,
        Error::Storage(repository::Error::ResourceLimit)
    );
    let accepted = failure.progress.unwrap().accepted;
    assert_eq!(accepted.len(), 1);
    assert_eq!(accepted[0].hash, data[1].hash().unwrap());
    assert_eq!(
        importer.context.db.view().unwrap().status().tip,
        Some(accepted[0].hash)
    );
    importer.stop();
    within(importer.join()).await;
}

#[tokio::test]
async fn stalled_second_commit_still_times_out_without_claiming_a_prefix() {
    let (_temp, mut importer, data) = prepared(Duration::from_millis(500)).await;
    let count = AtomicU64::new(0);
    let (release, gate) = std::sync::mpsc::channel();
    let gate = Mutex::new(gate);
    Arc::get_mut(&mut importer.context).unwrap().commit_hook = Some(Arc::new(move |db, update| {
        let written = db.commit(update)?;
        if count.fetch_add(1, Ordering::SeqCst) == 1 {
            gate.lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(5))
                .unwrap();
        }
        Ok(written)
    }));
    let failure = within(generation(&importer, &data).wait())
        .await
        .unwrap_err();
    assert_eq!(failure.error, Error::Timeout);
    assert!(failure.progress.is_none());
    assert_eq!(
        importer.context.db.view().unwrap().status().tip,
        Some(data[2].hash().unwrap())
    );
    release.send(()).unwrap();
    importer.stop();
    within(importer.join()).await;
}

#[tokio::test]
async fn queued_generation_timeout_cancels_only_its_own_ticket() {
    let (_temp, importer, data) = prepared(Duration::from_millis(200)).await;
    let (release, gate) = std::sync::mpsc::channel();
    let blocker = importer
        .jobs
        .submit(1, move |_| gate.recv_timeout(Duration::from_secs(5)))
        .unwrap();
    let queued = generation(&importer, &data);
    let failure = within(queued.wait()).await.unwrap_err();
    assert_eq!(failure.error, Error::Timeout);
    assert!(failure.progress.is_none());
    release.send(()).unwrap();
    within(blocker).await.unwrap().unwrap();
    within(importer.drain_intake()).await;
    assert_eq!(
        importer.context.db.view().unwrap().status().tip,
        Some(data[0].hash().unwrap())
    );
    importer.stop();
    within(importer.join()).await;
}
