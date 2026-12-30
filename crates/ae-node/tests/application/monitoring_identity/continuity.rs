use super::*;
use ae_sync::chain::on_demand::control::Kind;
use monitor::{
    Continuity, ObservationStage, PublicationState,
    test_support::{ObservationQuery, PublicationPoint},
};

// Preserve the refused peer callback while real child completion crosses later
// coordinator ticks. Every extra tick re-arms the same fault before release;
// the returned acknowledged hold keeps all original prefix/effect assertions
// parked. This adds bounded controlled refusals, not synthetic statistics.
async fn statistics_complete_while_refused(
    monitor: &monitor::Handle,
    mut held: monitor::test_support::ObservationHold,
    query: ObservationQuery,
) -> monitor::test_support::ObservationHold {
    let probe = monitor.observation_probe();
    within(async {
        for ticks in 0..32 {
            let state = monitor.status();
            let progress = state.observation.expect("retained partial observation");
            if progress.statistics_stage == ObservationStage::Complete {
                return held;
            }
            assert!(
                !state.joining,
                "unexpected close at statistics barrier tick {ticks}"
            );
            let mut next = probe.hold_next();
            probe.fail_next_query(query);
            held.release().unwrap();
            next.entered().await.unwrap();
            held = next;
        }
        let state = monitor.status();
        panic!(
            "statistics completion exceeded 32 controlled ticks: progress={:?}, child={:?}",
            state.observation, state.statistics
        );
    })
    .await
}

fn metric_value(running: &application::Running, suffix: &str) -> num_bigint::BigInt {
    use ae_sync::{
        observe::{
            registry::{Reading, Value},
            reporter::Points,
        },
        routing::Part,
    };
    let name = ["ae", "epoch", "aemon"]
        .into_iter()
        .chain(suffix.split('.'))
        .map(Part::atom)
        .collect();
    let Reading::Values(values) = running
        .handle()
        .metrics()
        .unwrap()
        .registry()
        .unwrap()
        .get_value(&name, &Points::One(Part::atom("value")))
        .unwrap()
    else {
        panic!("gauge")
    };
    assert_eq!(values.len(), 1);
    assert_eq!(values[0].0, Part::atom("value"));
    let Value::Integer(value) = &values[0].1 else {
        panic!("integer gauge")
    };
    value.clone()
}

async fn observed(running: &application::Running) {
    let revision = running
        .storage()
        .database()
        .view()
        .unwrap()
        .status()
        .revision;
    let monitor = running.handle().monitoring().unwrap();
    until(|| monitor.status().revision == Some(revision)).await;
}
async fn replace(
    original: &application::Plan,
    candidate: &application::Plan,
    running: application::Running,
) -> application::Running {
    let storage = running.storage().clone();
    let mut transition = storage.configuration().begin_transition().unwrap();
    let bound = candidate
        .clone()
        .bind_reload(&storage, &transition)
        .unwrap();
    stop(running).await;
    let mut current = bound.activate().unwrap().launch().unwrap();
    within(current.start_http()).await.unwrap();
    within(current.apply_reload(original, candidate, &mut transition))
        .await
        .unwrap();
    transition.commit().unwrap();
    observed(&current).await;
    current
}

#[tokio::test]
async fn joined_reload_retains_real_pending_hash_and_confirms_once_in_both_backends() {
    for persist in [false, true] {
        let lab = lab(persist, true);
        let original = stage(&lab).unwrap();
        let running = launch(&lab).await;
        let storage = running.storage().clone();
        let hash = publish(&running, A, 1).await;
        let bytes = transaction(&running, hash, A, 1).await.encode();
        assert_eq!(running.handle().monitoring().unwrap().status().queued, 1);
        let mut config = lab.config();
        config["monitoring"]["publisher"]["interval"] = json!(7_200_000);
        lab.write("node.json", &config);
        let candidate = stage(&lab).unwrap();
        let current = replace(&original, &candidate, running).await;
        assert!(std::sync::Arc::ptr_eq(
            storage.database(),
            current.storage().database()
        ));
        let monitor = current.handle().monitoring().unwrap();
        assert_eq!(monitor.status().continuity, Continuity::Resumed);
        assert_eq!(monitor.status().queued, 1);
        assert_eq!(monitor.status().submitted, 0); // status belongs to this owner
        assert_eq!(transaction(&current, hash, A, 1).await.encode(), bytes);
        blocks(&current, 1, Kind::Key).await;
        blocks(&current, 1, Kind::Micro).await;
        blocks(&current, 1, Kind::Key).await;
        observed(&current).await;
        assert!(
            storage
                .database()
                .view()
                .unwrap()
                .location(hash)
                .unwrap()
                .is_some()
        );
        assert_eq!(monitor.status().confirmed, 1);
        assert_eq!(monitor.status().expired, 0);
        assert_eq!(monitor.status().queued, 0);
        blocks(&current, 1, Kind::Key).await;
        observed(&current).await;
        assert_eq!(monitor.status().confirmed, 1);
        stop(current).await;
    }
}

#[tokio::test]
async fn reload_preserves_accepted_ttl_and_strict_expiry_despite_new_policy() {
    let lab = lab(false, true);
    let original = stage(&lab).unwrap();
    let running = launch(&lab).await;
    let hash = publish(&running, A, 1).await;
    let accepted = transaction(&running, hash, A, 1).await;
    assert_eq!(spend(&accepted).ttl(), &2.into());
    let mut config = lab.config();
    config["monitoring"]["publisher"]["ttl"] = json!(100);
    lab.write("node.json", &config);
    let current = replace(&original, &stage(&lab).unwrap(), running).await;
    let monitor = current.handle().monitoring().unwrap();
    assert_eq!(
        transaction(&current, hash, A, 1).await.encode(),
        accepted.encode()
    );
    // Only key blocks: the actual pool transaction is never included.
    blocks(&current, 3, Kind::Key).await;
    observed(&current).await; // completed generation2 equals accepted TTL2
    assert_eq!(monitor.status().queued, 1);
    assert_eq!(monitor.status().expired, 0);
    blocks(&current, 1, Kind::Key).await;
    observed(&current).await;
    assert_eq!(monitor.status().queued, 0);
    assert_eq!(monitor.status().expired, 1);
    assert_eq!(monitor.status().confirmed, 0);
    assert_eq!(
        metric_max(&current, "publisher.queue.ttl_expired"),
        1.into()
    );
    blocks(&current, 1, Kind::Key).await;
    observed(&current).await;
    assert_eq!(monitor.status().expired, 1);
    stop(current).await;
}

#[tokio::test]
async fn reload_consumes_real_commits_that_preceded_close_but_were_not_observed() {
    let lab = lab(false, true);
    let original = stage(&lab).unwrap();
    let running = launch(&lab).await;
    let storage = running.storage().clone();
    let hash = publish(&running, A, 1).await;
    let monitor = running.handle().monitoring().unwrap();
    let before = monitor.status().revision.unwrap();
    let mut held = monitor.observation_probe().hold_next();
    within(held.entered()).await.unwrap();
    blocks(&running, 1, Kind::Key).await;
    blocks(&running, 1, Kind::Micro).await;
    blocks(&running, 1, Kind::Key).await;
    let committed = storage.database().view().unwrap().status().revision;
    assert!(committed > before);
    assert_eq!(monitor.status().revision, Some(before));
    running.handle().request_shutdown();
    held.release().unwrap();
    let current = replace(&original, &original, running).await;
    let resumed = current.handle().monitoring().unwrap();
    assert_eq!(resumed.status().continuity, Continuity::Resumed);
    assert_eq!(resumed.status().revision, Some(committed));
    assert_eq!(resumed.status().confirmed, 1);
    assert_eq!(resumed.status().queued, 0);
    assert!(
        storage
            .database()
            .view()
            .unwrap()
            .location(hash)
            .unwrap()
            .is_some()
    );
    stop(current).await;
}

#[tokio::test]
async fn pending_query_phase_crosses_reload_without_reemitting_completed_prefix() {
    let lab = lab(false, true);
    let original = stage(&lab).unwrap();
    let running = launch(&lab).await;
    let monitor = running.handle().monitoring().unwrap();
    publish(&running, A, 1).await;
    let before = monitor.status().revision.unwrap();
    let probe = monitor.observation_probe();
    let mut held = probe.hold_next();
    within(held.entered()).await.unwrap();
    let mut query = probe.hold_query(ObservationQuery::PreviousTime);
    blocks(&running, 1, Kind::Key).await;
    held.release().unwrap();
    within(query.entered()).await.unwrap();
    assert!(metric_max(&running, "block.propagation_time.key") > 0.into());
    let mut retry = probe.hold_next();
    probe.fail_next_query(ObservationQuery::PreviousTime);
    query.release().unwrap();
    within(retry.entered()).await.unwrap();
    // Keep the time query pending while the independent statistics worker
    // finishes this generation in the original owner.
    retry =
        statistics_complete_while_refused(&monitor, retry, ObservationQuery::PreviousTime).await;
    assert_eq!(monitor.status().revision, Some(before));
    assert_eq!(
        monitor.status().observation.unwrap().stage,
        ObservationStage::PreviousTime
    );
    assert_eq!(
        monitor.status().observation.unwrap().on_chain_stage,
        ObservationStage::Complete
    );
    assert_eq!(monitor.status().generations, 1);
    running.handle().request_shutdown();
    retry.release().unwrap();
    let current = replace(&original, &original, running).await;
    let resumed = current.handle().monitoring().unwrap();
    assert_eq!(resumed.status().continuity, Continuity::Resumed);
    assert_eq!(resumed.status().observation, None);
    assert_eq!(resumed.status().generations, 0);
    assert_eq!(resumed.status().queued, 1);
    // The new registry is empty for an already completed callback, rather than
    // replaying the previous owner's sample. No slot-count interpretation.
    assert_eq!(metric_max(&current, "block.propagation_time.key"), 0.into());
    assert_eq!(metric_value(&current, "chain.top.difficulty"), 0.into());
    assert_eq!(resumed.status().expired, 0);
    // The generation lane also completed in the old owner. No duplicate TTL
    // or generation samples appear in the replacement's fresh registry.
    assert_eq!(
        metric_max(&current, "publisher.queue.ttl_expired"),
        0.into()
    );
    assert_eq!(
        metric_max(&current, "gen_stats.microblocks.total"),
        0.into()
    );
    stop(current).await;
}

#[tokio::test]
async fn retained_gap_and_partial_callback_resume_after_real_rollback_and_reload() {
    use ae_chain::repository::rollback;
    let lab = lab(false, true);
    let original = stage(&lab).unwrap();
    let running = launch(&lab).await;
    let database = running.storage().database().clone();
    let monitor = running.handle().monitoring().unwrap();
    let hash = publish(&running, A, 1).await;
    assert_eq!(
        spend(&transaction(&running, hash, A, 1).await).ttl(),
        &2.into()
    );
    let before = monitor.status().revision.unwrap();
    let probe = monitor.observation_probe();
    let mut held = probe.hold_next();
    within(held.entered()).await.unwrap();
    let mut query = probe.hold_query(ObservationQuery::PreviousTime);
    blocks(&running, 1, Kind::Key).await;
    let first = database.view().unwrap().status().revision;
    let removed = database
        .view()
        .unwrap()
        .event(first)
        .unwrap()
        .unwrap()
        .new_tip;
    held.release().unwrap();
    within(query.entered()).await.unwrap();
    let mut retry = probe.hold_next();
    probe.fail_next_query(ObservationQuery::PreviousTime);
    query.release().unwrap();
    within(retry.entered()).await.unwrap();
    retry =
        statistics_complete_while_refused(&monitor, retry, ObservationQuery::PreviousTime).await;
    assert_eq!(
        monitor.status().observation.unwrap().stage,
        ObservationStage::PreviousTime
    );
    assert!(metric_max(&running, "block.propagation_time.key") > 0.into());
    assert_eq!(
        monitor.status().observation.unwrap().on_chain_stage,
        ObservationStage::Complete
    );
    assert_eq!(monitor.status().generations, 1);
    // Place the real removed-witness event beyond a single64-event recovery
    // poll. The queue remains observer-owned while ordinary commits advance.
    blocks(&running, 65, Kind::Key).await;
    database
        .rollback(rollback::Target::Height(0), Default::default())
        .unwrap();
    let view = database.view().unwrap();
    let rolled = view.status().revision;
    assert!(rolled - first > 64);
    assert!(view.block(removed).unwrap().is_none());
    assert!(
        view.event(rolled)
            .unwrap()
            .unwrap()
            .removed
            .contains(&removed)
    );
    drop(view);
    let mut gap = probe.hold_next();
    retry.release().unwrap();
    within(gap.entered()).await.unwrap();
    let pending = monitor.status();
    assert!(pending.recovery_pending);
    assert_eq!(pending.revision, Some(before));
    assert_eq!(
        pending.observation.unwrap().stage,
        ObservationStage::PreviousTime
    );
    assert_eq!(pending.rollback_recoveries, 0);
    assert_eq!(pending.generations, 1);
    assert_eq!(
        pending.observation.unwrap().on_chain_stage,
        ObservationStage::Complete
    );
    assert_eq!(
        (pending.queued, pending.confirmed, pending.expired),
        (1, 0, 0)
    );
    running.handle().request_shutdown();
    gap.release().unwrap();
    let current = replace(&original, &original, running).await;
    let resumed = current.handle().monitoring().unwrap();
    let status = resumed.status();
    assert_eq!(status.continuity, Continuity::Resumed);
    assert_eq!(status.revision, Some(rolled));
    assert!(!status.recovery_pending && status.observation.is_none());
    assert_eq!(status.rollback_recoveries, 1);
    assert_eq!(status.partially_observed_rollbacks, 1);
    assert_eq!(status.last_rollback_witness, Some(rolled));
    assert_eq!(status.removed_observations, 1);
    assert_eq!(status.last_removed_observation.unwrap().block, removed);
    assert_eq!(status.skipped_observations, rolled - first); // only undispatched entries
    assert_eq!(
        (
            status.queued,
            status.confirmed,
            status.expired,
            status.generations
        ),
        (1, 0, 0, 0)
    );
    assert_eq!(metric_max(&current, "block.propagation_time.key"), 0.into());
    // The retained accepted TTL2 is independent of any pool pruning while the
    // observer was held. Real replacement generations resume strict expiry.
    blocks(&current, 3, Kind::Key).await;
    observed(&current).await;
    assert_eq!(resumed.status().queued, 1);
    assert_eq!(resumed.status().expired, 0);
    blocks(&current, 1, Kind::Key).await;
    observed(&current).await;
    assert_eq!(resumed.status().queued, 0);
    assert_eq!(resumed.status().expired, 1);
    assert_eq!(resumed.status().confirmed, 0);
    assert_eq!(resumed.status().rollback_recoveries, 1);
    stop(current).await;
}

#[tokio::test]
async fn failed_http_candidate_returns_latest_observed_state_to_joined_recovery() {
    let lab = lab(false, true);
    let original = stage(&lab).unwrap();
    let running = launch(&lab).await;
    let storage = running.storage().clone();
    let hash = publish(&running, A, 1).await;
    let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut config = lab.config();
    config["http"]["external"]["port"] = json!(occupied.local_addr().unwrap().port());
    config["monitoring"]["publisher"]["autostart"] = json!(true);
    lab.write("node.json", &config);
    let candidate = stage(&lab).unwrap();
    let mut guard = storage.configuration().begin_transition().unwrap();
    let bound = candidate.bind_reload(&storage, &guard).unwrap();
    stop(running).await;
    let mut current = bound.activate().unwrap().launch().unwrap();
    // A resumed cursor can already equal the database revision before the new
    // consensus owner publishes its actual command service. HTTP deliberately
    // starts later, after these real committed observations.
    until(|| {
        let handle = current.handle();
        let status = handle.status();
        assert!(status.running && status.failure.is_none(), "{status:?}");
        status.ready && handle.commands().is_some()
    })
    .await;
    observed(&current).await;
    let monitor = current.handle().monitoring().unwrap();
    assert_eq!(monitor.status().publication, PublicationState::Pending);
    assert_eq!(monitor.status().queued, 1);
    blocks(&current, 1, Kind::Key).await;
    blocks(&current, 1, Kind::Micro).await;
    blocks(&current, 1, Kind::Key).await;
    observed(&current).await;
    assert_eq!(monitor.status().confirmed, 1);
    assert_eq!(monitor.status().queued, 0);
    let revision = monitor.status().revision;
    assert_eq!(
        within(current.start_http()).await.err().unwrap().phase,
        "HTTP bind"
    );
    assert_eq!(monitor.status().publication_attempts, 0);
    assert_eq!(monitor.status().failure, None);
    stop(current).await;
    guard.prepare_rollback().unwrap();
    let mut recovered = original
        .bind_reload(&storage, &guard)
        .unwrap()
        .activate()
        .unwrap()
        .launch()
        .unwrap();
    within(recovered.start_http()).await.unwrap();
    within(recovered.recover_reload(&mut guard)).await.unwrap();
    let resumed = recovered.handle().monitoring().unwrap();
    observed(&recovered).await;
    assert_eq!(resumed.status().continuity, Continuity::Resumed);
    assert_eq!(resumed.status().revision, revision);
    assert_eq!(resumed.status().queued, 0);
    assert_eq!(resumed.status().confirmed, 0); // no replay in the replacement
    assert!(
        storage
            .database()
            .view()
            .unwrap()
            .location(hash)
            .unwrap()
            .is_some()
    );
    guard.commit().unwrap();
    publish(&recovered, A, 2).await;
    blocks(&recovered, 1, Kind::Micro).await;
    blocks(&recovered, 1, Kind::Key).await;
    observed(&recovered).await;
    assert_eq!(resumed.status().confirmed, 1);
    assert_eq!(resumed.status().queued, 0);
    stop(recovered).await;
}

#[tokio::test]
async fn cancelled_started_join_still_returns_real_receipt_and_retained_queue() {
    let lab = lab(false, true);
    let original = stage(&lab).unwrap();
    let running = launch(&lab).await;
    let storage = running.storage().clone();
    let monitor = running.handle().monitoring().unwrap();
    let mut held = monitor
        .publication_probe()
        .hold_next(PublicationPoint::BeforeCompletion);
    let client = monitor.clone();
    let caller = tokio::spawn(async move { client.single_transaction().await });
    within(held.entered()).await.unwrap();
    let waiting = tokio::spawn(running.shutdown());
    until(|| monitor.status().joining).await;
    assert!(!monitor.status().joined);
    waiting.abort();
    assert!(matches!(waiting.await, Err(error) if error.is_cancelled()));
    held.release().unwrap();
    let hash = within(caller).await.unwrap().unwrap();
    until(|| monitor.status().joined).await;
    assert_eq!(monitor.status().queued, 1);
    assert_eq!(monitor.status().submitted, 1);
    let mut current = original
        .bind(&storage)
        .unwrap()
        .activate()
        .unwrap()
        .launch()
        .unwrap();
    within(current.start_http()).await.unwrap();
    observed(&current).await;
    let resumed = current.handle().monitoring().unwrap();
    assert_eq!(resumed.status().continuity, Continuity::Resumed);
    assert_eq!(resumed.status().queued, 1);
    assert_eq!(resumed.status().submitted, 0);
    transaction(&current, hash, A, 1).await;
    assert_eq!(
        within(pool(&current).peek(16, None, None).unwrap())
            .await
            .unwrap()
            .len(),
        1
    );
    stop(current).await;
}

#[tokio::test]
async fn dropping_unpolled_shutdown_never_makes_bound_state_reusable() {
    let lab = lab(false, true);
    let original = stage(&lab).unwrap();
    let running = launch(&lab).await;
    let storage = running.storage().clone();
    let family = running.handle().pow().unwrap();
    let monitor = running.handle().monitoring().unwrap();
    publish(&running, A, 1).await;
    // The async function body has never run: Owner::finish has not transferred
    // its JoinHandle to a blocking task, so dropping it cannot claim a join.
    drop(running.shutdown());
    until(|| !monitor.status().running && family.status().joined).await;
    assert!(!monitor.status().joined);
    assert_eq!(monitor.status().queued, 1);
    // The retained family handle owns its terminal Services/Prepared receipt,
    // including the old snapshot authority, even after all family work joins.
    // Release that separate resource before testing monitor custody refusal.
    let exit = family.take_exit().expect("joined family terminal receipt");
    assert!(exit.status.joined && !exit.status.running);
    drop(exit);
    drop(family);
    until(
        || match ae_storage::snapshots::Owner::current(storage.database()) {
            Err(ae_storage::snapshots::Error::NotRunning) => true,
            Ok(_) => false,
            Err(error) => panic!("snapshot ownership: {error:?}"),
        },
    )
    .await;
    assert!(!monitor.status().joined);
    let error = original
        .bind(&storage)
        .unwrap()
        .activate()
        .unwrap()
        .launch()
        .err()
        .expect("unjoined monitor custody");
    assert_eq!(error.phase, "runtime launch");
    assert!(error.detail().contains("UnjoinedState"));
}

#[tokio::test]
async fn dropped_prepared_and_spawned_unbound_failure_restore_same_capsule() {
    let lab = lab(false, true);
    let original = stage(&lab).unwrap();
    let running = launch(&lab).await;
    let storage = running.storage().clone();
    let hash = publish(&running, A, 1).await;
    stop(running).await;
    // Cancelling preparation does not even acquire monitor custody.
    drop(original.clone().bind(&storage).unwrap().activate().unwrap());
    // Match the channel listener's actual wildcard address. A loopback-only
    // reservation does not reliably exclude a reuse-address wildcard socket.
    let occupied = TcpListener::bind("0.0.0.0:0").unwrap();
    let mut config = lab.config();
    config["channels"] = json!({"listeners":[{"port":occupied.local_addr().unwrap().port()}]});
    lab.write("node.json", &config);
    let candidate = stage(&lab).unwrap();
    let listeners =
        ae_node::configuration::channels::Plan::resolve(&candidate.configuration().resolved())
            .unwrap();
    assert_eq!(
        listeners.listeners,
        vec![(occupied.local_addr().unwrap(), 1)]
    );
    let failed = candidate
        .bind(&storage)
        .unwrap()
        .activate()
        .unwrap()
        .launch();
    let error = failed.err().expect("occupied channel listener");
    assert_eq!(error.phase, "runtime launch");
    assert!(error.detail().contains("Channels"));
    // Runtime prepares the monitor before this actual channel bind error. Its
    // never-bound thread must be joined before the reservation is restored.
    let mut current = original
        .bind(&storage)
        .unwrap()
        .activate()
        .unwrap()
        .launch()
        .unwrap();
    within(current.start_http()).await.unwrap();
    observed(&current).await;
    assert_eq!(
        current.handle().monitoring().unwrap().status().continuity,
        Continuity::Resumed
    );
    assert_eq!(current.handle().monitoring().unwrap().status().queued, 1);
    transaction(&current, hash, A, 1).await;
    stop(current).await;
}

#[tokio::test]
async fn changed_observer_and_disabled_owner_reset_tracking_explicitly() {
    for disabled in [false, true] {
        let lab = lab(false, true);
        let original = stage(&lab).unwrap();
        let running = launch(&lab).await;
        let storage = running.storage().clone();
        let hash = publish(&running, A, 1).await;
        let mut config = lab.config();
        if disabled {
            config["monitoring"]["active"] = json!(false);
        } else {
            config["monitoring"]["publisher"]["pubkey"] = json!(public(B));
            config["monitoring"]["publisher"]["privkey"] = json!(private(B));
        }
        lab.write("node.json", &config);
        let candidate = stage(&lab).unwrap().bind(&storage).unwrap();
        stop(running).await;
        let mut current = candidate.activate().unwrap().launch().unwrap();
        within(current.start_http()).await.unwrap();
        if disabled {
            assert!(current.handle().monitoring().is_none());
            stop(current).await;
            current = original
                .bind(&storage)
                .unwrap()
                .activate()
                .unwrap()
                .launch()
                .unwrap();
            within(current.start_http()).await.unwrap();
            observed(&current).await;
            assert_eq!(
                current.handle().monitoring().unwrap().status().continuity,
                Continuity::ResetDisabled { discarded: 1 }
            );
        } else {
            observed(&current).await;
            assert_eq!(
                current.handle().monitoring().unwrap().status().continuity,
                Continuity::ResetIdentity { discarded: 1 }
            );
        }
        assert_eq!(current.handle().monitoring().unwrap().status().queued, 0);
        transaction(&current, hash, A, 1).await; // tracking reset never deletes tx
        stop(current).await;
    }
}

#[tokio::test]
async fn completed_statistics_prefix_survives_joined_reload_or_witnessed_rollback() {
    use ae_chain::repository::rollback;
    for roll_back in [false, true] {
        let lab = lab(false, true);
        let original = stage(&lab).unwrap();
        let running = launch(&lab).await;
        let database = running.storage().database().clone();
        let hash = publish(&running, A, 1).await;
        blocks(&running, 1, Kind::Key).await;
        blocks(&running, 1, Kind::Micro).await;
        observed(&running).await;
        let monitor = running.handle().monitoring().unwrap();
        let before = monitor.status().revision.unwrap();
        let generations = monitor.status().generations;
        let probe = monitor.observation_probe();
        let mut held = probe.hold_next();
        within(held.entered()).await.unwrap();
        blocks(&running, 1, Kind::Key).await;
        let committed = database.view().unwrap().status().revision;
        let removed = database.view().unwrap().status().tip.unwrap();
        let mut query = probe.hold_query(ObservationQuery::Generation(1));
        held.release().unwrap();
        within(query.entered()).await.unwrap();
        let mut retry = probe.hold_next();
        probe.fail_next_query(ObservationQuery::Generation(1));
        query.release().unwrap();
        within(retry.entered()).await.unwrap();
        retry = statistics_complete_while_refused(&monitor, retry, ObservationQuery::Generation(1))
            .await;
        let state = monitor.status();
        let progress = state.observation.unwrap();
        assert_eq!(state.revision, Some(before));
        assert_eq!(state.generations, generations);
        assert_eq!(progress.on_chain_stage, ObservationStage::Generation(1));
        assert_eq!(progress.statistics_stage, ObservationStage::Complete);
        assert_eq!((state.confirmed, state.queued), (0, 1));
        assert_eq!(metric_max(&running, "gen_stats.tx.total"), 1.into());
        let rolled = if roll_back {
            database
                .rollback(rollback::Target::Height(0), Default::default())
                .unwrap();
            let view = database.view().unwrap();
            let revision = view.status().revision;
            assert!(view.block(removed).unwrap().is_none());
            assert!(
                view.event(revision)
                    .unwrap()
                    .unwrap()
                    .removed
                    .contains(&removed)
            );
            Some(revision)
        } else {
            None
        };
        running.handle().request_shutdown();
        retry.release().unwrap();
        let current = replace(&original, &original, running).await;
        let resumed = current.handle().monitoring().unwrap();
        let state = resumed.status();
        assert_eq!(state.continuity, Continuity::Resumed);
        assert!(state.observation.is_none());
        // Statistics already emitted in the old owner must never reappear in
        // the replacement registry, whether confirmation resumes or is abandoned.
        assert_eq!(metric_max(&current, "gen_stats.tx.total"), 0.into());
        if let Some(rolled) = rolled {
            assert_eq!(state.revision, Some(rolled));
            assert_eq!(
                (
                    state.confirmed,
                    state.expired,
                    state.queued,
                    state.generations
                ),
                (0, 0, 1, 0)
            );
            assert_eq!(state.rollback_recoveries, 0);
            assert_eq!(state.removed_observations, 1);
            assert_eq!(state.skipped_observations, 0);
            assert_eq!(state.partially_observed_rollbacks, 1);
            assert_eq!(state.last_rollback_witness, Some(rolled));
            // Keep the original accepted TTL rather than inventing confirmation
            // for a removed micro. Real replacement generations expire it once.
            blocks(&current, 3, Kind::Key).await;
            observed(&current).await;
            assert_eq!((resumed.status().expired, resumed.status().queued), (0, 1));
            blocks(&current, 1, Kind::Key).await;
            observed(&current).await;
            assert_eq!((resumed.status().expired, resumed.status().queued), (1, 0));
        } else {
            assert_eq!(state.revision, Some(committed));
            assert_eq!(
                (
                    state.confirmed,
                    state.expired,
                    state.queued,
                    state.generations
                ),
                (1, 0, 0, 1)
            );
            assert!(database.view().unwrap().location(hash).unwrap().is_some());
            blocks(&current, 1, Kind::Key).await;
            observed(&current).await;
            assert_eq!(
                (resumed.status().confirmed, resumed.status().generations),
                (1, 2)
            );
        }
        stop(current).await;
    }
}

#[tokio::test]
async fn joined_reload_transfers_distinct_window_frontiers_and_joint_acknowledgements() {
    for persist in [false, true] {
        let lab = lab(persist, true);
        let original = stage(&lab).unwrap();
        let running = launch(&lab).await;
        let database = running.storage().database().clone();
        let first = publish(&running, A, 1).await;
        blocks(&running, 1, Kind::Key).await;
        blocks(&running, 1, Kind::Micro).await;
        observed(&running).await;
        let second = publish(&running, A, 2).await;
        assert_eq!(
            spend(&transaction(&running, second, A, 2).await).ttl(),
            &3.into()
        );
        let monitor = running.handle().monitoring().unwrap();
        let before = monitor.status().revision.unwrap();
        assert_eq!(monitor.status().generations, 1);
        let probe = monitor.observation_probe();
        let mut held = probe.hold_next();
        within(held.entered()).await.unwrap();
        blocks(&running, 1, Kind::Key).await;
        let failed = database.view().unwrap().status().revision;
        let mut query = probe.hold_query(ObservationQuery::StatisticsGeneration(1));
        held.release().unwrap();
        within(query.entered()).await.unwrap();
        let mut retry = probe.hold_next();
        probe.fail_next_query(ObservationQuery::StatisticsGeneration(1));
        query.release().unwrap();
        within(retry.entered()).await.unwrap();
        blocks(&running, 2, Kind::Key).await;
        let committed = database.view().unwrap().status().revision;
        let mut pending = probe.hold_next();
        probe.fail_next_query(ObservationQuery::StatisticsGeneration(1));
        retry.release().unwrap();
        within(pending.entered()).await.unwrap();
        let old = monitor.status();
        assert_eq!(old.revision, Some(before));
        assert_eq!(old.observation_window.dispatched_revision, Some(committed));
        assert_eq!(old.observation_window.occupancy, 3);
        assert_eq!(
            old.observation_window.frontiers[2]
                .pending
                .unwrap()
                .revision,
            failed
        );
        assert_eq!(
            old.observation_window.frontiers[0].completed_revision,
            Some(committed)
        );
        assert_eq!(
            old.observation_window.frontiers[1].completed_revision,
            Some(committed)
        );
        assert_eq!(
            (old.confirmed, old.expired, old.queued, old.generations),
            (1, 0, 1, 1)
        );
        assert!(database.view().unwrap().location(first).unwrap().is_some());
        assert!(database.view().unwrap().location(second).unwrap().is_none());
        running.handle().request_shutdown();
        pending.release().unwrap();
        let current = replace(&original, &original, running).await;
        let resumed = current.handle().monitoring().unwrap();
        let now = resumed.status();
        assert_eq!(now.continuity, Continuity::Resumed);
        assert_eq!(now.revision, Some(committed));
        assert_eq!(now.observation_window.occupancy, 0);
        // The first generation was jointly acknowledged by the prior owner.
        // Three carried on_chain completions pair only with new statistics.
        assert_eq!(
            (now.confirmed, now.expired, now.queued, now.generations),
            (0, 0, 1, 3)
        );
        assert_eq!(metric_max(&current, "block.propagation_time.key"), 0.into());
        assert_eq!(metric_max(&current, "block.tx.total.micro"), 0.into());
        assert_eq!(metric_max(&current, "gen_stats.tx.total"), 1.into());
        blocks(&current, 1, Kind::Key).await;
        observed(&current).await;
        assert_eq!(
            (
                resumed.status().confirmed,
                resumed.status().expired,
                resumed.status().queued,
                resumed.status().generations
            ),
            (0, 1, 0, 4)
        );
        stop(current).await;
    }
}

#[tokio::test]
async fn held_statistics_acquisition_joins_before_warm_resume_without_replaying_on_chain_prefix() {
    use monitor::test_support::StatisticsPoint;
    for persist in [false, true] {
        let lab = lab(persist, true);
        let original = stage(&lab).unwrap();
        let running = launch(&lab).await;
        let storage = running.storage().clone();
        let database = storage.database().clone();
        let hash = publish(&running, A, 1).await;
        blocks(&running, 1, Kind::Key).await;
        blocks(&running, 1, Kind::Micro).await;
        observed(&running).await;
        let monitor = running.handle().monitoring().unwrap();
        let before = monitor.status().revision.unwrap();
        let probe = monitor.observation_probe();
        let mut poll = probe.hold_next();
        within(poll.entered()).await.unwrap();
        blocks(&running, 1, Kind::Key).await;
        let committed = database.view().unwrap().status().revision;
        let mut held = monitor
            .statistics_probe()
            .hold_next(StatisticsPoint::BeforeAcquisition);
        poll.release().unwrap();
        within(held.entered()).await.unwrap();
        until(|| monitor.status().statistics.in_flight).await;
        let snapshots = ae_storage::snapshots::Owner::current(&database).unwrap();
        assert!(snapshots.live_snapshots() >= 1);
        running.handle().request_shutdown();
        assert!(!monitor.status().joined);
        held.release().unwrap();
        stop(running).await;
        let stopped = monitor.status();
        assert!(stopped.joined && stopped.statistics.joined && !stopped.statistics.running);
        assert_eq!(stopped.revision, Some(before));
        assert_eq!(
            stopped.observation.unwrap().statistics_stage,
            ObservationStage::Generation(1)
        );
        assert_eq!(
            stopped.observation.unwrap().on_chain_stage,
            ObservationStage::Complete
        );
        assert_eq!((stopped.confirmed, stopped.queued), (1, 0));
        assert_eq!(stopped.statistics.restarts, 0);
        assert_eq!(snapshots.live_snapshots(), 0);
        drop(snapshots);
        let mut current = original
            .bind(&storage)
            .unwrap()
            .activate()
            .unwrap()
            .launch()
            .unwrap();
        within(current.start_http()).await.unwrap();
        observed(&current).await;
        let resumed = current.handle().monitoring().unwrap();
        let state = resumed.status();
        assert_eq!(state.continuity, Continuity::Resumed);
        assert_eq!(state.revision, Some(committed));
        assert_eq!(
            (state.confirmed, state.queued, state.generations),
            (0, 0, 1)
        );
        assert_eq!(
            (
                state.statistics.generation,
                state.statistics.completed,
                state.statistics.restarts
            ),
            (1, 1, 0)
        );
        assert_eq!(metric_max(&current, "gen_stats.tx.total"), 1.into());
        assert_eq!(metric_max(&current, "confirmation.delay"), 0.into());
        assert!(database.view().unwrap().location(hash).unwrap().is_some());
        blocks(&current, 1, Kind::Key).await;
        observed(&current).await;
        assert_eq!(
            (resumed.status().confirmed, resumed.status().generations),
            (0, 2)
        );
        stop(current).await;
        assert!(resumed.status().statistics.joined);
    }
}

#[tokio::test]
async fn cancelled_join_drains_publication_while_statistics_read_retains_warm_custody() {
    use monitor::test_support::StatisticsPoint;
    let lab = lab(false, true);
    let original = stage(&lab).unwrap();
    let running = launch(&lab).await;
    let storage = running.storage().clone();
    let database = storage.database().clone();
    let first = publish(&running, A, 1).await;
    blocks(&running, 1, Kind::Key).await;
    blocks(&running, 1, Kind::Micro).await;
    observed(&running).await;
    let monitor = running.handle().monitoring().unwrap();
    let before = monitor.status().revision.unwrap();
    let probe = monitor.observation_probe();
    let mut poll = probe.hold_next();
    within(poll.entered()).await.unwrap();
    blocks(&running, 1, Kind::Key).await;
    let committed = database.view().unwrap().status().revision;
    let mut read = monitor
        .statistics_probe()
        .hold_next(StatisticsPoint::BeforeAcquisition);
    poll.release().unwrap();
    within(read.entered()).await.unwrap();
    until(|| monitor.status().confirmed == 1 && monitor.status().statistics.in_flight).await;
    let mut receipt = monitor
        .publication_probe()
        .hold_next(PublicationPoint::BeforeCompletion);
    let client = monitor.clone();
    let caller = tokio::spawn(async move { client.single_transaction().await });
    within(receipt.entered()).await.unwrap();
    let snapshots = ae_storage::snapshots::Owner::current(&database).unwrap();
    assert!(snapshots.live_snapshots() >= 1);
    let waiting = tokio::spawn(running.shutdown());
    until(|| monitor.status().joining).await;
    assert_eq!(monitor.stop_publishing(), Err(monitor::Error::Closed));
    assert_eq!(
        within(monitor.single_transaction()).await,
        Err(monitor::Error::Closed)
    );
    assert!(!monitor.status().joined && !monitor.status().statistics.joined);
    waiting.abort();
    assert!(matches!(waiting.await,Err(error) if error.is_cancelled()));
    receipt.release().unwrap();
    let second = within(caller).await.unwrap().unwrap();
    until(|| monitor.status().publisher_joined && monitor.status().submitted == 2).await;
    assert!(!monitor.status().joined && !monitor.status().statistics.joined);
    assert_eq!(monitor.status().revision, Some(before));
    assert_eq!(
        (monitor.status().confirmed, monitor.status().queued),
        (1, 1)
    );
    // A cancelled waiter cannot manufacture joined custody while this actual
    // read still owns a snapshot. Its result is discarded during closing.
    read.release().unwrap();
    until(|| monitor.status().joined).await;
    assert!(monitor.status().statistics.joined);
    assert_eq!(monitor.status().statistics.restarts, 0);
    assert_eq!(snapshots.live_snapshots(), 0);
    drop(snapshots);
    let mut current = original
        .bind(&storage)
        .unwrap()
        .activate()
        .unwrap()
        .launch()
        .unwrap();
    within(current.start_http()).await.unwrap();
    observed(&current).await;
    let resumed = current.handle().monitoring().unwrap();
    assert_eq!(resumed.status().continuity, Continuity::Resumed);
    assert_eq!(resumed.status().revision, Some(committed));
    assert_eq!(
        (
            resumed.status().submitted,
            resumed.status().confirmed,
            resumed.status().queued,
            resumed.status().generations
        ),
        (0, 0, 1, 1)
    );
    assert_eq!(metric_max(&current, "gen_stats.tx.total"), 1.into());
    assert!(database.view().unwrap().location(first).unwrap().is_some());
    transaction(&current, second, A, 2).await;
    let view = database.view().unwrap();
    let previous = view.status();
    let previous_tip = previous.tip.unwrap();
    let previous_height = view
        .require_block(previous_tip)
        .unwrap()
        .header()
        .common()
        .height;
    drop(view);
    // The newly reconstructed producer has no leadership. The ordinary Micro
    // command first commits a leadership key, then the requested microblock.
    blocks(&current, 1, Kind::Micro).await;
    let view = database.view().unwrap();
    assert_eq!(view.status().revision, previous.revision + 2);
    let leadership = view.event(previous.revision + 1).unwrap().unwrap().new_tip;
    let micro = view.event(previous.revision + 2).unwrap().unwrap().new_tip;
    assert_eq!(view.status().tip, Some(micro));
    let leadership_block = view.require_block(leadership).unwrap();
    assert!(matches!(leadership_block, ae_chain::block::Block::Key(_)));
    let leadership_header = leadership_block.header();
    assert_eq!(leadership_header.common().height, previous_height + 1);
    assert_eq!(leadership_header.common().previous_hash, previous_tip.0);
    let micro_block = view.require_block(micro).unwrap();
    assert!(matches!(micro_block, ae_chain::block::Block::Micro(_)));
    let micro_header = micro_block.header();
    assert_eq!(micro_header.common().height, previous_height + 1);
    assert_eq!(micro_header.common().previous_hash, leadership.0);
    assert_eq!(micro_header.common().previous_key_hash, leadership.0);
    drop(view);
    blocks(&current, 1, Kind::Key).await;
    let view = database.view().unwrap();
    assert_eq!(view.status().revision, previous.revision + 3);
    let closing = view.status().tip.unwrap();
    assert_eq!(
        view.event(previous.revision + 3).unwrap().unwrap().new_tip,
        closing
    );
    let closing_block = view.require_block(closing).unwrap();
    assert!(matches!(closing_block, ae_chain::block::Block::Key(_)));
    let closing_header = closing_block.header();
    assert_eq!(closing_header.common().height, previous_height + 2);
    assert_eq!(closing_header.common().previous_hash, micro.0);
    assert_eq!(closing_header.common().previous_key_hash, leadership.0);
    drop(view);
    observed(&current).await;
    assert_eq!(
        (
            resumed.status().confirmed,
            resumed.status().queued,
            resumed.status().generations
        ),
        (1, 0, 3) // resumed generation plus leadership and closing-key generations
    );
    stop(current).await;
    assert!(resumed.status().statistics.joined);
}
