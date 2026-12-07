use super::*;
use ae_sync::chain::on_demand::control::Kind;
use monitor::{PublicationState, test_support::PublicationPoint};

fn candidate(lab: &Lab) -> application::Plan {
    let mut config = lab.config();
    config["monitoring"]["publisher"]["pubkey"] = json!(public(B));
    config["monitoring"]["publisher"]["privkey"] = json!(private(B));
    config["monitoring"]["publisher"]["autostart"] = json!(true);
    lab.write("node.json", &config);
    stage(lab).unwrap()
}
async fn gated(running: &application::Running, state: PublicationState, existing: usize) {
    let monitor = running.handle().monitoring().unwrap();
    assert_eq!(monitor.status().publication, state);
    assert_eq!(monitor.start_publishing(), Err(monitor::Error::Unavailable));
    assert_eq!(
        within(monitor.single_transaction()).await,
        Err(monitor::Error::Unavailable)
    );
    assert_eq!(monitor.status().outstanding_commands, 0);
    assert_eq!(monitor.status().publication_attempts, 0);
    assert!(!monitor.status().publication_in_flight);
    assert_eq!(
        within(pool(running).peek(16, None, None).unwrap())
            .await
            .unwrap()
            .len(),
        existing
    );
}
#[tokio::test]
async fn candidate_observes_but_cannot_publish_until_owning_commit() {
    for persist in [false, true] {
        let lab = lab(persist, true);
        let original = stage(&lab).unwrap();
        let running = launch(&lab).await;
        let storage = running.storage().clone();
        let mut guard = storage.configuration().begin_transition().unwrap();
        let candidate = candidate(&lab);
        let bound = candidate.clone().bind_reload(&storage, &guard).unwrap();
        stop(running).await;
        let mut current = bound.activate().unwrap().launch().unwrap();
        let monitor = current.handle().monitoring().unwrap();
        until(|| monitor.status().revision.is_some()).await;
        gated(&current, PublicationState::Pending, 0).await;
        within(current.start_http()).await.unwrap();
        // Pending publication must not prevent real observation/readiness.
        blocks(&current, 1, Kind::Key).await;
        until(|| {
            monitor.status().revision == Some(storage.database().view().unwrap().status().revision)
        })
        .await;
        assert_eq!(monitor.status().generations, 1);
        assert!(current.handle().status().ready);
        gated(&current, PublicationState::Pending, 0).await;
        within(current.apply_reload(&original, &candidate, &mut guard))
            .await
            .unwrap();
        gated(&current, PublicationState::Ready, 0).await;
        // Establish a real post-commit receipt barrier before enabling autostart.
        let mut held = monitor
            .publication_probe()
            .hold_next(PublicationPoint::BeforeReceipt);
        guard.commit().unwrap();
        within(held.entered()).await.unwrap();
        assert_eq!(monitor.status().publication, PublicationState::Active);
        let txs = within(pool(&current).peek(16, None, None).unwrap())
            .await
            .unwrap();
        assert_eq!(txs.len(), 1);
        let hash = txs[0].hash();
        let bytes = transaction(&current, hash, B, 1).await.encode();
        drop(txs);
        // A live post-commit update cannot change the owned B receipt.
        rotate(&current, A);
        monitor.stop_publishing().unwrap();
        until(|| !monitor.status().publishing).await;
        held.release().unwrap();
        until(|| monitor.status().submitted == 1).await;
        assert_eq!(transaction(&current, hash, B, 1).await.encode(), bytes);
        let a = publish(&current, A, 1).await;
        blocks(&current, 1, Kind::Micro).await;
        blocks(&current, 1, Kind::Key).await;
        until(|| {
            monitor.status().revision == Some(storage.database().view().unwrap().status().revision)
        })
        .await;
        assert!(
            storage
                .database()
                .view()
                .unwrap()
                .location(hash)
                .unwrap()
                .is_some()
        );
        assert!(
            storage
                .database()
                .view()
                .unwrap()
                .location(a)
                .unwrap()
                .is_some()
        );
        assert_eq!(monitor.status().confirmed, 1); // launch observer B, despite live publisher A
        assert_eq!(monitor.status().queued, 1);
        assert_eq!(metric_max(&current, "gen_stats.tx.total"), 2.into());
        assert_eq!(metric_max(&current, "gen_stats.tx.monitoring"), 1.into());
        stop(current).await;
    }
}
#[tokio::test]
async fn uncommitted_ready_candidate_is_discarded_and_only_recovery_commit_opens() {
    let lab = lab(false, true);
    let original = stage(&lab).unwrap();
    let running = launch(&lab).await;
    let storage = running.storage().clone();
    let mut guard = storage.configuration().begin_transition().unwrap();
    let candidate = candidate(&lab);
    let bound = candidate.clone().bind_reload(&storage, &guard).unwrap();
    stop(running).await;
    let mut current = bound.activate().unwrap().launch().unwrap();
    within(current.start_http()).await.unwrap();
    within(current.apply_reload(&original, &candidate, &mut guard))
        .await
        .unwrap();
    gated(&current, PublicationState::Ready, 0).await;
    let failed = current.handle().monitoring().unwrap();
    // This is the exact source rollback boundary reached after announce fails;
    // the separate binary test exercises the actual announcement error itself.
    stop(current).await;
    guard.prepare_rollback().unwrap();
    assert_eq!(failed.status().publication, PublicationState::Discarded);
    assert_eq!(
        within(failed.single_transaction()).await,
        Err(monitor::Error::Closed)
    );
    let bound = original.bind_reload(&storage, &guard).unwrap();
    let mut recovered = bound.activate().unwrap().launch().unwrap();
    within(recovered.start_http()).await.unwrap();
    gated(&recovered, PublicationState::Pending, 0).await;
    within(recovered.recover_reload(&mut guard)).await.unwrap();
    gated(&recovered, PublicationState::Ready, 0).await;
    guard.commit().unwrap();
    publish(&recovered, A, 1).await;
    assert_eq!(failed.status().publication_attempts, 0);
    assert_eq!(failed.status().publication, PublicationState::Discarded);
    stop(recovered).await;
}
#[tokio::test]
async fn outgoing_accepted_receipt_survives_new_pending_epoch_and_join() {
    let lab = lab(true, true);
    let original = stage(&lab).unwrap();
    let running = launch(&lab).await;
    let monitor = running.handle().monitoring().unwrap();
    let storage = running.storage().clone();
    let mut held = monitor
        .publication_probe()
        .hold_next(PublicationPoint::BeforeReceipt);
    let caller = monitor.clone();
    let submitted = tokio::spawn(async move { caller.single_transaction().await });
    within(held.entered()).await.unwrap();
    let txs = within(pool(&running).peek(16, None, None).unwrap())
        .await
        .unwrap();
    assert_eq!(txs.len(), 1);
    let hash = txs[0].hash();
    let bytes = txs[0].encode();
    drop(txs);
    let mut guard = storage.configuration().begin_transition().unwrap();
    let candidate = candidate(&lab);
    let bound = candidate.clone().bind_reload(&storage, &guard).unwrap();
    assert_eq!(monitor.status().publication, PublicationState::Active);
    running.handle().request_shutdown();
    let closing = tokio::spawn(running.shutdown());
    held.release().unwrap();
    assert_eq!(within(submitted).await.unwrap().unwrap(), hash);
    assert!(within(closing).await.unwrap().unwrap().status().joined);
    assert_eq!(monitor.status().submitted, 1);
    assert_eq!(monitor.status().publication_attempts, 1);
    let mut current = bound.activate().unwrap().launch().unwrap();
    within(current.start_http()).await.unwrap();
    gated(&current, PublicationState::Pending, 1).await;
    assert_eq!(transaction(&current, hash, A, 1).await.encode(), bytes);
    within(current.apply_reload(&original, &candidate, &mut guard))
        .await
        .unwrap();
    gated(&current, PublicationState::Ready, 1).await;
    guard.commit().unwrap();
    let next = current.handle().monitoring().unwrap();
    until(|| next.status().submitted == 1).await;
    next.stop_publishing().unwrap();
    until(|| !next.status().publishing).await;
    transaction(&current, next.status().last_transaction.unwrap(), B, 1).await;
    assert_eq!(next.status().publication_attempts, 1);
    stop(current).await;
}
#[tokio::test]
async fn direct_commit_without_readiness_discards_and_service_input_bind_waits_for_install() {
    let lab = lab(false, true);
    let original = stage(&lab).unwrap();
    let running = launch(&lab).await;
    let storage = running.storage().clone();
    let guard = storage.configuration().begin_transition().unwrap();
    let candidate = candidate(&lab);
    let stale = candidate.clone().bind_reload(&storage, &guard).unwrap();
    let bound = candidate.bind_reload(&storage, &guard).unwrap();
    stop(running).await;
    assert_eq!(
        stale.activate().err().unwrap().phase,
        "monitor publication binding"
    );
    let mut current = bound.activate().unwrap().launch().unwrap();
    within(current.start_http()).await.unwrap();
    guard.commit().unwrap();
    let monitor = current.handle().monitoring().unwrap();
    assert_eq!(monitor.status().publication, PublicationState::Discarded);
    assert_eq!(
        within(monitor.single_transaction()).await,
        Err(monitor::Error::Closed)
    );
    assert_eq!(monitor.status().publication_attempts, 0);
    stop(current).await;
    // Ordinary embedding replacement uses its existing service-input install
    // acceptance point; it does not require a coordinated transition commit.
    let mut current = original
        .bind(&storage)
        .unwrap()
        .activate()
        .unwrap()
        .launch()
        .unwrap();
    let monitor = current.handle().monitoring().unwrap();
    until(|| monitor.status().revision.is_some()).await;
    gated(&current, PublicationState::Pending, 0).await;
    within(current.start_http()).await.unwrap();
    assert_eq!(monitor.status().publication, PublicationState::Active);
    publish(&current, A, 1).await;
    stop(current).await;
}

#[tokio::test]
async fn failed_candidate_http_binding_never_admits_or_replays_publication() {
    let lab = lab(false, true);
    let running = launch(&lab).await;
    let storage = running.storage().clone();
    let guard = storage.configuration().begin_transition().unwrap();
    let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
    let _ = candidate(&lab);
    let mut config = lab.config();
    config["http"]["external"]["port"] = json!(occupied.local_addr().unwrap().port());
    lab.write("node.json", &config);
    let bound = stage(&lab).unwrap().bind_reload(&storage, &guard).unwrap();
    stop(running).await;
    let mut current = bound.activate().unwrap().launch().unwrap();
    let monitor = current.handle().monitoring().unwrap();
    until(|| monitor.status().revision.is_some()).await;
    gated(&current, PublicationState::Pending, 0).await;
    assert_eq!(
        within(current.start_http()).await.err().unwrap().phase,
        "HTTP bind"
    );
    gated(&current, PublicationState::Pending, 0).await;
    guard.rollback().unwrap();
    assert_eq!(monitor.status().publication, PublicationState::Discarded);
    assert_eq!(monitor.start_publishing(), Err(monitor::Error::Closed));
    assert_eq!(
        within(monitor.single_transaction()).await,
        Err(monitor::Error::Closed)
    );
    assert_eq!(monitor.status().outstanding_commands, 0);
    assert_eq!(monitor.status().publication_attempts, 0);
    assert!(
        within(pool(&current).peek(16, None, None).unwrap())
            .await
            .unwrap()
            .is_empty()
    );
    stop(current).await;
    drop(occupied);
}
