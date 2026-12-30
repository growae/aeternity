use super::*;
use monitor::{
    ObservationStage,
    test_support::{ObservationQuery, PublicationPoint},
};

// Only one query refusal may be armed. Park at each actual query before
// arming it, then wait for the next query or the end of this observation.
// A dispatch can yield before another lane gets its turn.
async fn retry_refusing(
    monitor: &monitor::Handle,
    mut held: monitor::test_support::ObservationHold,
    queries: &[ObservationQuery],
) -> monitor::test_support::ObservationHold {
    let probe = monitor.observation_probe();
    let mut previous = None;
    for &query in queries {
        let mut next = probe.hold_query(query);
        if let Some(previous) = previous {
            probe.fail_next_query(previous);
        }
        held.release().unwrap();
        within(next.entered()).await.unwrap();
        held = next;
        previous = Some(query);
    }
    let mut next = probe.hold_next();
    probe.fail_next_query(previous.expect("at least one refused query"));
    held.release().unwrap();
    within(next.entered()).await.unwrap();
    next
}

// Preserve the refused peer callback while real child completion crosses later
// coordinator ticks. Every extra tick re-arms the same fault before release;
// the returned acknowledged hold keeps all original prefix/effect assertions
// parked. This adds bounded controlled refusals, not synthetic statistics.
async fn statistics_complete_while_refused(
    monitor: &monitor::Handle,
    mut held: monitor::test_support::ObservationHold,
    query: ObservationQuery,
) -> monitor::test_support::ObservationHold {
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
            held = retry_refusing(monitor, held, &[query]).await;
        }
        let state = monitor.status();
        panic!(
            "statistics completion exceeded 32 controlled ticks: progress={:?}, child={:?}",
            state.observation, state.statistics
        );
    })
    .await
}

// The native Slots histogram's n is a summary-vector length, so it cannot
// count repeated callbacks in one slot. These tests replace only their empty
// observed histograms while the coordinator is held before its first event.
// A nonzero calibration sample also avoids the native Plain [0,0] empty case:
// n minus one counts every real update, including two zero-valued TTL updates.
async fn count_observation_metrics(h: &node::Handle) {
    count_observation_metric_names(
        h,
        &[
            "block.propagation_time.key",
            "block.time_since_prev.key",
            "publisher.queue.ttl_expired",
        ],
    )
    .await;
}
async fn count_observation_metric_names(h: &node::Handle, suffixes: &[&str]) {
    use ae_sync::observe::registry::histogram::Module;
    let registry = h.metrics().unwrap().registry().unwrap();
    for &suffix in suffixes {
        let name = observation_metric_name(suffix);
        let mut options = registry.histogram_options(&name).unwrap();
        assert_eq!(options.config.module, Module::Slots);
        assert!(options.enabled);
        assert_eq!(observation_metric_point(h, suffix, "n"), 0.into());
        options.config.module = Module::Plain;
        options.config.time_span_ms = 3_600_000;
        options.config.max_n = None;
        options.cache_ms = 0;
        within(registry.delete(&name).unwrap()).await.unwrap();
        within(registry.create_histogram(&name, &options).unwrap())
            .await
            .unwrap();
        assert_eq!(registry.histogram_options(&name).unwrap(), options);
        registry
            .update(&name, &ae_sync::observe::registry::Value::Integer(1.into()))
            .unwrap();
        // Reading the same probe queues behind the calibration update and
        // waits for it. No held observation is released before this barrier.
        assert_eq!(observation_metric_point(h, suffix, "n"), 1.into());
        assert_eq!(observation_metric_point(h, suffix, "total"), 1.into());
    }
}

fn observation_metric_name(suffix: &str) -> ae_sync::routing::Name {
    ["ae", "epoch", "aemon"]
        .into_iter()
        .chain(suffix.split('.'))
        .map(ae_sync::routing::Part::atom)
        .collect()
}

fn observation_metric_point(h: &node::Handle, suffix: &str, point: &str) -> num_bigint::BigInt {
    use ae_sync::{
        observe::{registry::Reading, reporter::Points},
        routing::Part,
    };
    let point = Part::atom(point);
    let Reading::Values(values) = h
        .metrics()
        .unwrap()
        .registry()
        .unwrap()
        .get_value(
            &observation_metric_name(suffix),
            &Points::One(point.clone()),
        )
        .unwrap()
    else {
        panic!("enabled observation histogram expected")
    };
    assert_eq!(values.len(), 1);
    assert_eq!(values[0].0, point);
    let ae_sync::observe::registry::Value::Integer(value) = &values[0].1 else {
        panic!("integer observation datapoint expected")
    };
    value.clone()
}

fn observation_metric_samples(h: &node::Handle, suffix: &str) -> num_bigint::BigInt {
    observation_metric_point(h, suffix, "n") - 1
}

fn assert_zero_ttl_samples(h: &node::Handle, samples: u64) {
    assert_eq!(
        observation_metric_samples(h, "publisher.queue.ttl_expired"),
        samples.into()
    );
    assert_eq!(
        observation_metric_point(h, "publisher.queue.ttl_expired", "total") - 1,
        0.into()
    );
}

#[tokio::test]
async fn committed_key_read_retries_emit_metric_prefix_once_and_retain_publisher_receipt() {
    for persist in [false, true] {
        let lab = Lab::new();
        let mut configuration = config(false, true);
        configuration["publisher"]["fee"] = json!(100_000_000_000_000u64);
        let (p, settings) = prepared_with_metrics(&lab, persist, configuration, true);
        let db = p.configured().chain().database().clone();
        let running = p.launch(settings, || Ok(Default::default())).unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        let monitor = h.monitoring().unwrap();
        observed(&monitor, "observation initialized", |s| {
            s.revision.is_some()
        })
        .await;
        let before = monitor.status().revision.unwrap();
        let mut receipt = monitor
            .publication_probe()
            .hold_next(PublicationPoint::BeforeReceipt);
        let client = monitor.clone();
        let caller = tokio::spawn(async move { client.single_transaction().await });
        within(receipt.entered()).await.unwrap();

        let probe = monitor.observation_probe();
        let mut poll = probe.hold_next();
        within(poll.entered()).await.unwrap();
        count_observation_metrics(&h).await;
        blocks(&h, 1, Kind::Key).await;
        let committed = db.view().unwrap().status().revision;
        assert_eq!(committed, before + 1);
        let change = db.view().unwrap().event(committed).unwrap().unwrap();
        assert!(matches!(
            db.view().unwrap().require_block(change.new_tip).unwrap(),
            ae_chain::block::Block::Key(_)
        ));
        let mut query = probe.hold_query(ObservationQuery::PreviousTime);
        poll.release().unwrap();
        within(query.entered()).await.unwrap();
        // The original path has emitted this genuine key's propagation
        // callback once; the test-only Plain oracle counts actual updates.
        assert_eq!(
            observation_metric_samples(&h, "block.propagation_time.key"),
            1.into()
        );
        assert_eq!(
            observation_metric_samples(&h, "block.time_since_prev.key"),
            0.into()
        );
        assert_zero_ttl_samples(&h, 0);
        let mut retry = probe.hold_next();
        probe.fail_next_query(ObservationQuery::PreviousTime);
        query.release().unwrap();
        within(retry.entered()).await.unwrap();
        retry = statistics_complete_while_refused(&monitor, retry, ObservationQuery::PreviousTime)
            .await;
        let status = monitor.status();
        assert_eq!(status.revision, Some(before));
        assert_eq!(
            status.observation.unwrap().stage,
            ObservationStage::PreviousTime
        );
        assert_eq!(status.observation.unwrap().revision, committed);
        assert_eq!(
            status.observation.unwrap().watcher_stage,
            ObservationStage::PreviousTime
        );
        assert_eq!(
            status.observation.unwrap().on_chain_stage,
            ObservationStage::Complete
        );
        assert_eq!(status.generations, 1);
        assert_eq!(
            status.last_error,
            Some(monitor::Error::Data("monitor chain query"))
        );
        assert_eq!(
            observation_metric_samples(&h, "block.propagation_time.key"),
            1.into()
        );
        assert_zero_ttl_samples(&h, 1);

        // A second actual retry fails at the same query boundary. No elapsed
        // sleep or fabricated completion determines which callback has run.
        let mut next = probe.hold_next();
        probe.fail_next_query(ObservationQuery::PreviousTime);
        retry.release().unwrap();
        within(next.entered()).await.unwrap();
        assert_eq!(
            observation_metric_samples(&h, "block.propagation_time.key"),
            1.into()
        );
        assert_eq!(monitor.status().generations, 1);
        assert_zero_ttl_samples(&h, 1);
        assert!(!caller.is_finished());
        assert_eq!(monitor.status().publication_attempts, 1);

        next.release().unwrap();
        observed(
            &monitor,
            "same journal event completed after read recovery",
            |s| s.revision == Some(committed),
        )
        .await;
        assert!(monitor.status().observation.is_none());
        assert_eq!(
            observation_metric_samples(&h, "block.propagation_time.key"),
            1.into()
        );
        assert_eq!(
            observation_metric_samples(&h, "block.time_since_prev.key"),
            1.into()
        );
        assert_eq!(monitor.status().generations, 1);
        assert_zero_ttl_samples(&h, 1);
        assert!(!caller.is_finished());
        receipt.release().unwrap();
        let hash = within(caller).await.unwrap().unwrap();
        assert_eq!(monitor.status().last_transaction, Some(hash));
        assert_eq!(monitor.status().publication_attempts, 1);
        assert_eq!(monitor.status().submitted, 1);
        assert_eq!(monitor.status().queued, 1);
        blocks(&h, 1, Kind::Key).await;
        let following = db.view().unwrap().status().revision;
        observed(&monitor, "new event follows recovered callback", |s| {
            s.revision == Some(following)
        })
        .await;
        assert_eq!(
            observation_metric_samples(&h, "block.propagation_time.key"),
            2.into()
        );
        assert_eq!(
            observation_metric_samples(&h, "block.time_since_prev.key"),
            2.into()
        );
        assert_eq!(monitor.status().generations, 2);
        assert_zero_ttl_samples(&h, 2);
        assert_eq!(monitor.status().expired, 0);
        assert!(within(running.shutdown()).await.unwrap().status().joined);
        assert!(monitor.status().publisher_joined && monitor.status().joined);
    }
}

#[tokio::test]
async fn pending_metric_prefix_is_abandoned_only_after_real_rollback_witness() {
    use ae_chain::repository::rollback;
    let lab = Lab::new();
    let (p, settings) = prepared_with_metrics(&lab, false, config(false, false), true);
    let db = p.configured().chain().database().clone();
    let running = p.launch(settings, || Ok(Default::default())).unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    let monitor = h.monitoring().unwrap();
    observed(&monitor, "observation initialized", |s| {
        s.revision.is_some()
    })
    .await;
    let before = monitor.status().revision.unwrap();
    let probe = monitor.observation_probe();
    let mut poll = probe.hold_next();
    within(poll.entered()).await.unwrap();
    count_observation_metrics(&h).await;
    blocks(&h, 1, Kind::Key).await;
    let committed = db.view().unwrap().status().revision;
    let hash = db
        .view()
        .unwrap()
        .event(committed)
        .unwrap()
        .unwrap()
        .new_tip;
    let mut query = probe.hold_query(ObservationQuery::PreviousTime);
    poll.release().unwrap();
    within(query.entered()).await.unwrap();
    let mut retry = probe.hold_next();
    probe.fail_next_query(ObservationQuery::PreviousTime);
    query.release().unwrap();
    within(retry.entered()).await.unwrap();
    retry =
        statistics_complete_while_refused(&monitor, retry, ObservationQuery::PreviousTime).await;
    assert_eq!(monitor.status().revision, Some(before));
    assert_eq!(
        monitor.status().observation.unwrap().stage,
        ObservationStage::PreviousTime
    );
    assert_eq!(
        observation_metric_samples(&h, "block.propagation_time.key"),
        1.into()
    );
    assert_zero_ttl_samples(&h, 1);

    assert_eq!(
        monitor.status().observation.unwrap().on_chain_stage,
        ObservationStage::Complete
    );
    assert_eq!(monitor.status().generations, 1);

    db.rollback(rollback::Target::Height(0), Default::default())
        .unwrap();
    let view = db.view().unwrap();
    let rolled = view.status().revision;
    assert!(view.block(hash).unwrap().is_none());
    assert!(view.event(rolled).unwrap().unwrap().removed.contains(&hash));
    drop(view);
    retry.release().unwrap();
    observed(
        &monitor,
        "witnessed rollback abandons partial observation",
        |s| s.revision == Some(rolled),
    )
    .await;
    let status = monitor.status();
    assert!(status.observation.is_none() && !status.recovery_pending);
    assert_eq!(status.partially_observed_rollbacks, 1);
    assert_eq!(status.rollback_recoveries, 0);
    assert_eq!(status.removed_observations, 1);
    assert_eq!(status.skipped_observations, 0);
    assert_eq!(status.last_removed_observation.unwrap().block, hash);
    assert_eq!(status.last_rollback_witness, Some(rolled));
    assert_eq!(
        (status.confirmed, status.expired, status.generations),
        (0, 0, 1)
    );
    assert_eq!(
        observation_metric_samples(&h, "block.propagation_time.key"),
        2.into()
    );
    assert_zero_ttl_samples(&h, 1);

    blocks(&h, 1, Kind::Key).await;
    let replacement = db.view().unwrap().status().revision;
    observed(&monitor, "ordinary replacement event resumes", |s| {
        s.revision == Some(replacement)
    })
    .await;
    // A new real journal event emits a new sample even if a block hash is reused
    // after rollback; delivery identity is not a global hash-deduplication cache.
    assert_eq!(
        observation_metric_samples(&h, "block.propagation_time.key"),
        3.into()
    );
    assert_eq!(monitor.status().generations, 2);
    assert_zero_ttl_samples(&h, 2);
    assert!(within(running.shutdown()).await.unwrap().status().joined);
}

#[tokio::test]
async fn retained_event_resumes_pending_callbacks_on_new_view_after_real_reorg() {
    use ae_chain::{block::Block, repository::pow::key};
    let lab = Lab::new();
    let (p, settings) = prepared_with_metrics(&lab, false, config(false, false), true);
    let db = p.configured().chain().database().clone();
    let identity = db.view().unwrap().identity().clone();
    let execution = p.configured().execution().execution().clone();
    let rules = p.pow().unwrap().rules().clone();
    let running = p.launch(settings, || Ok(Default::default())).unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    let monitor = h.monitoring().unwrap();
    observed(&monitor, "observation initialized", |s| {
        s.revision.is_some()
    })
    .await;
    let before = monitor.status().revision.unwrap();
    let probe = monitor.observation_probe();
    let mut poll = probe.hold_next();
    within(poll.entered()).await.unwrap();
    count_observation_metrics(&h).await;
    count_observation_metric_names(&h, &["gen_stats.tx.total"]).await;
    blocks(&h, 1, Kind::Key).await;
    let committed = db.view().unwrap().status().revision;
    let old = db.view().unwrap().status().tip.unwrap();
    let ae_codec::headers::Header::Key(old_key) = db.view().unwrap().require_header(old).unwrap()
    else {
        unreachable!()
    };
    let mut query = probe.hold_query(ObservationQuery::PreviousTime);
    poll.release().unwrap();
    within(query.entered()).await.unwrap();
    let mut retry = probe.hold_next();
    let mut generation = probe.hold_query(ObservationQuery::Generation(0));
    probe.fail_next_query(ObservationQuery::PreviousTime);
    query.release().unwrap();
    within(generation.entered()).await.unwrap();
    probe.fail_next_query(ObservationQuery::Generation(0));
    generation.release().unwrap();
    within(retry.entered()).await.unwrap();
    // Dispatch yielded at the statistics turn. The next pass reaches the
    // pending on-chain generation before the watcher. Refuse both again
    // until the old snapshot's statistics have actually been applied.
    for _ in 0..32 {
        if monitor.status().observation.unwrap().statistics_stage == ObservationStage::Complete {
            break;
        }
        retry = retry_refusing(
            &monitor,
            retry,
            &[
                ObservationQuery::Generation(0),
                ObservationQuery::PreviousTime,
            ],
        )
        .await;
    }
    assert_eq!(
        monitor.status().observation.unwrap().watcher_stage,
        ObservationStage::PreviousTime
    );
    assert_eq!(
        monitor.status().observation.unwrap().on_chain_stage,
        ObservationStage::Generation(0)
    );
    assert_eq!(
        monitor.status().observation.unwrap().statistics_stage,
        ObservationStage::Complete
    );
    assert_eq!(
        observation_metric_samples(&h, "gen_stats.tx.total"),
        1.into()
    );
    assert_eq!(monitor.status().revision, Some(before));
    assert_eq!(
        observation_metric_samples(&h, "block.propagation_time.key"),
        1.into()
    );
    assert_zero_ttl_samples(&h, 0);

    // Construct and admit a real alternate on-demand branch. Equal-work key1
    // stays off-tip; key2 selects the fork. The pending old block is retained.
    let mut parent = identity.genesis;
    for height in 1..=2u64 {
        let time = height * 20_000;
        let block = {
            let view = db.view().unwrap();
            let candidate = execution
                .with_config(|execution| {
                    key::prepare(
                        &view,
                        &identity,
                        execution,
                        &rules,
                        key::Input {
                            parent,
                            production: ae_chain::key::candidate::Input {
                                miner: AccountPublicKey(old_key.miner),
                                beneficiary: AccountPublicKey([84; 32]),
                                calculation_time: time,
                                release_info: 0,
                            },
                        },
                        Default::default(),
                    )
                })
                .unwrap();
            let mut header = candidate.finish(time).unwrap();
            ae_consensus::on_demand::seal(&mut header);
            Block::Key(header)
        };
        parent = block.hash().unwrap();
        within(
            h.importer()
                .unwrap()
                .import_block(block.encode().unwrap(), u64::MAX - 600_000)
                .unwrap()
                .wait(),
        )
        .await
        .unwrap();
        if height == 1 {
            assert_eq!(db.view().unwrap().status().tip, Some(old));
        }
    }
    let view = db.view().unwrap();
    let reorganized = view.status().revision;
    assert_eq!(view.status().tip, Some(parent));
    assert!(view.block(old).unwrap().is_some());
    assert!(
        view.event(reorganized)
            .unwrap()
            .unwrap()
            .detached
            .contains(&old)
    );
    drop(view);

    let mut next = retry_refusing(&monitor, retry, &[ObservationQuery::Generation(0)]).await;
    // Keep the original generation pending through any later worker
    // replies for the reorganized view, including its new tip.
    for _ in 0..32 {
        if monitor.status().observation_window.frontiers[2].completed_revision == Some(reorganized)
        {
            break;
        }
        next = retry_refusing(&monitor, next, &[ObservationQuery::Generation(0)]).await;
    }
    let status = monitor.status();
    let progress = status.observation.unwrap();
    assert_eq!((progress.revision, progress.block), (committed, old));
    assert_eq!(progress.stage, ObservationStage::Generation(0));
    assert_eq!(progress.watcher_stage, ObservationStage::Complete);
    assert_eq!(progress.on_chain_stage, ObservationStage::Generation(0));
    assert_eq!(progress.statistics_stage, ObservationStage::Complete);
    assert_eq!(
        observation_metric_samples(&h, "gen_stats.tx.total"),
        2.into()
    );
    assert_eq!(progress.last_snapshot_revision, Some(reorganized));
    assert_eq!(progress.resumed_snapshots, 1);
    assert_eq!(status.revision, Some(before));
    assert_eq!(status.rollback_recoveries, 0);
    assert_eq!(
        observation_metric_samples(&h, "block.propagation_time.key"),
        2.into()
    );
    assert_zero_ttl_samples(&h, 0);
    assert_eq!(
        observation_metric_samples(&h, "block.time_since_prev.key"),
        2.into()
    );
    // Faster subscribers consume the later real reorg notification; on_chain
    // retains the original event at its ordered frontier.
    assert_eq!(
        status.observation_window.frontiers[0]
            .pending
            .unwrap()
            .revision,
        committed
    );
    assert_eq!(
        status.observation_window.frontiers[1].completed_revision,
        Some(reorganized)
    );
    assert_eq!(
        status.observation_window.frontiers[2].completed_revision,
        Some(reorganized)
    );
    assert_eq!(status.removed_observations, 0);
    next.release().unwrap();
    observed(
        &monitor,
        "retained event and following reorg journal completed",
        |s| s.revision == Some(reorganized),
    )
    .await;
    assert!(monitor.status().observation.is_none());
    assert_eq!(monitor.status().rollback_recoveries, 0);
    assert_eq!(monitor.status().generations, 2);
    assert_eq!(
        observation_metric_samples(&h, "gen_stats.tx.total"),
        2.into()
    );
    assert_eq!(
        observation_metric_samples(&h, "block.propagation_time.key"),
        2.into()
    );
    assert_eq!(
        observation_metric_samples(&h, "block.time_since_prev.key"),
        2.into()
    );
    assert_zero_ttl_samples(&h, 2);
    assert!(within(running.shutdown()).await.unwrap().status().joined);
}

#[tokio::test]
async fn timing_read_refusal_keeps_real_confirmation_expiry_and_owned_receipt_live() {
    for confirm in [true, false] {
        let lab = Lab::new();
        let mut configuration = config(false, true);
        configuration["publisher"]["fee"] = json!(100_000_000_000_000u64);
        let (p, settings) = prepared_with_metrics(&lab, false, configuration, true);
        let db = p.configured().chain().database().clone();
        let running = p.launch(settings, || Ok(Default::default())).unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        let monitor = h.monitoring().unwrap();
        observed(&monitor, "initial baseline", |s| s.revision.is_some()).await;
        let first = within(monitor.single_transaction()).await.unwrap();
        let mut receipt = monitor
            .publication_probe()
            .hold_next(PublicationPoint::BeforeReceipt);
        let client = monitor.clone();
        let second = tokio::spawn(async move { client.single_transaction().await });
        within(receipt.entered()).await.unwrap();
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
        let accepted = within(pool.peek(10, None, None).unwrap()).await.unwrap();
        assert_eq!(accepted.len(), 2);
        let second_hash = accepted
            .iter()
            .find(|tx| tx.hash() != first)
            .unwrap()
            .hash();
        if confirm {
            // Actual key1 and a micro containing both accepted spends. Closing
            // key2 below is the event that can confirm this generation.
            blocks(&h, 2, Kind::Any).await;
        } else {
            // At key3, the last completed generation is2, exactly TTL2. No
            // spend entered a micro; closing key4 below must expire the first.
            blocks(&h, 3, Kind::Key).await;
        }
        let before = db.view().unwrap().status().revision;
        observed(&monitor, "precondition events observed", |s| {
            s.revision == Some(before)
        })
        .await;
        assert_eq!(
            (
                monitor.status().confirmed,
                monitor.status().expired,
                monitor.status().queued
            ),
            (0, 0, 1)
        );
        let generations = monitor.status().generations;
        let probe = monitor.observation_probe();
        let mut poll = probe.hold_next();
        within(poll.entered()).await.unwrap();
        blocks(&h, 1, Kind::Key).await;
        let committed = db.view().unwrap().status().revision;
        assert_eq!(committed, before + 1);
        let mut query = probe.hold_query(ObservationQuery::PreviousTime);
        poll.release().unwrap();
        within(query.entered()).await.unwrap();
        let mut retry = probe.hold_next();
        probe.fail_next_query(ObservationQuery::PreviousTime);
        query.release().unwrap();
        within(retry.entered()).await.unwrap();
        retry = statistics_complete_while_refused(&monitor, retry, ObservationQuery::PreviousTime)
            .await;
        let status = monitor.status();
        let progress = status.observation.unwrap();
        assert_eq!(status.revision, Some(before));
        assert_eq!(progress.revision, committed);
        assert_eq!(progress.watcher_stage, ObservationStage::PreviousTime);
        assert_eq!(progress.on_chain_stage, ObservationStage::Complete);
        assert_eq!(
            status.last_error,
            Some(monitor::Error::Data("monitor chain query"))
        );
        assert_eq!(status.generations, generations + 1);
        assert_eq!(
            (status.submitted, status.queued, status.publication_attempts),
            (1, 0, 2)
        );
        assert_eq!(
            (status.confirmed, status.expired),
            if confirm { (1, 0) } else { (0, 1) }
        );
        assert_eq!(
            db.view().unwrap().location(first).unwrap().is_some(),
            confirm
        );
        assert_eq!(
            db.view().unwrap().location(second_hash).unwrap().is_some(),
            confirm
        );
        assert_eq!(
            observation_metric_point(&h, "gen_stats.tx.total", "max"),
            if confirm { 2.into() } else { 0.into() }
        );
        assert_eq!(
            observation_metric_point(&h, "publisher.queue.ttl_expired", "max"),
            if confirm { 0.into() } else { 1.into() }
        );
        assert!(!second.is_finished());
        let mut next = probe.hold_next();
        probe.fail_next_query(ObservationQuery::PreviousTime);
        retry.release().unwrap();
        within(next.entered()).await.unwrap();
        let status = monitor.status();
        assert_eq!(status.generations, generations + 1);
        assert_eq!(
            (status.confirmed, status.expired),
            if confirm { (1, 0) } else { (0, 1) }
        );
        assert!(!second.is_finished());
        next.release().unwrap();
        observed(&monitor, "timing callback recovered", |s| {
            s.revision == Some(committed)
        })
        .await;
        assert_eq!(monitor.status().generations, generations + 1);
        receipt.release().unwrap();
        assert_eq!(within(second).await.unwrap().unwrap(), second_hash);
        assert_eq!(monitor.status().submitted, 2);
        if confirm {
            assert_eq!(
                (monitor.status().confirmed, monitor.status().queued),
                (2, 0)
            );
        } else {
            // A completion first observed after expiry is still inserted with
            // its original TTL; the next actual generation expires it once.
            assert_eq!((monitor.status().expired, monitor.status().queued), (1, 1));
        }
        blocks(&h, 1, Kind::Key).await;
        let following = db.view().unwrap().status().revision;
        observed(&monitor, "following actual event", |s| {
            s.revision == Some(following)
        })
        .await;
        assert_eq!(monitor.status().generations, generations + 2);
        assert_eq!(
            (
                monitor.status().confirmed,
                monitor.status().expired,
                monitor.status().queued
            ),
            if confirm { (2, 0, 0) } else { (0, 2, 0) }
        );
        assert_eq!(monitor.status().publication_attempts, 2);
        assert!(within(running.shutdown()).await.unwrap().status().joined);
        assert!(monitor.status().publisher_joined && monitor.status().joined);
    }
}

#[tokio::test]
async fn independent_statistics_and_confirmation_queries_preserve_real_held_receipt() {
    for refuse_statistics in [false, true] {
        let lab = Lab::new();
        let mut configuration = config(false, true);
        configuration["publisher"]["fee"] = json!(100_000_000_000_000u64);
        let (p, settings) = prepared_with_metrics(&lab, false, configuration, true);
        let db = p.configured().chain().database().clone();
        let running = p.launch(settings, || Ok(Default::default())).unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        let monitor = h.monitoring().unwrap();
        observed(&monitor, "initial independent statistics baseline", |s| {
            s.revision.is_some()
        })
        .await;
        let probe = monitor.observation_probe();
        let mut initial = probe.hold_next();
        within(initial.entered()).await.unwrap();
        let statistics = [
            "gen_stats.tx.total",
            "gen_stats.tx.monitoring",
            "gen_stats.microblocks.total",
        ];
        count_observation_metric_names(&h, &statistics).await;
        count_observation_metric_names(&h, &["publisher.queue.ttl_expired"]).await;
        initial.release().unwrap();
        let first = within(monitor.single_transaction()).await.unwrap();
        let mut receipt = monitor
            .publication_probe()
            .hold_next(PublicationPoint::BeforeReceipt);
        let client = monitor.clone();
        let second = tokio::spawn(async move { client.single_transaction().await });
        within(receipt.entered()).await.unwrap();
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
        let accepted = within(pool.peek(10, None, None).unwrap()).await.unwrap();
        assert_eq!(accepted.len(), 2);
        let second_hash = accepted
            .iter()
            .find(|tx| tx.hash() != first)
            .unwrap()
            .hash();
        blocks(&h, 2, Kind::Any).await;
        let before = db.view().unwrap().status().revision;
        observed(&monitor, "key and included micro observed", |s| {
            s.revision == Some(before)
        })
        .await;
        assert!(db.view().unwrap().location(first).unwrap().is_some());
        assert!(db.view().unwrap().location(second_hash).unwrap().is_some());
        let generations = monitor.status().generations;
        let samples = observation_metric_samples(&h, statistics[0]);
        let ttl_samples = observation_metric_samples(&h, "publisher.queue.ttl_expired");
        assert_eq!(
            (monitor.status().confirmed, monitor.status().queued),
            (0, 1)
        );
        let mut poll = probe.hold_next();
        within(poll.entered()).await.unwrap();
        blocks(&h, 1, Kind::Key).await;
        let committed = db.view().unwrap().status().revision;
        let target = if refuse_statistics {
            ObservationQuery::StatisticsGeneration(1)
        } else {
            ObservationQuery::Generation(1)
        };
        let mut query = probe.hold_query(target);
        poll.release().unwrap();
        within(query.entered()).await.unwrap();
        let mut retry = probe.hold_next();
        probe.fail_next_query(target);
        query.release().unwrap();
        within(retry.entered()).await.unwrap();
        if !refuse_statistics {
            retry = statistics_complete_while_refused(&monitor, retry, target).await;
        }
        let state = monitor.status();
        let progress = state.observation.unwrap();
        assert_eq!(state.revision, Some(before));
        assert_eq!(state.generations, generations); // joint prefix still incomplete
        assert_eq!(progress.watcher_stage, ObservationStage::Complete);
        assert_eq!(
            progress.on_chain_stage,
            if refuse_statistics {
                ObservationStage::Complete
            } else {
                ObservationStage::Generation(1)
            }
        );
        assert_eq!(
            progress.statistics_stage,
            if refuse_statistics {
                ObservationStage::Generation(1)
            } else {
                ObservationStage::Complete
            }
        );
        assert_eq!(
            (state.confirmed, state.queued),
            if refuse_statistics { (1, 0) } else { (0, 1) }
        );
        for metric in statistics {
            assert_eq!(
                observation_metric_samples(&h, metric),
                &samples + if refuse_statistics { 0 } else { 1 }
            );
        }
        assert_eq!(
            observation_metric_samples(&h, "publisher.queue.ttl_expired"),
            &ttl_samples + if refuse_statistics { 1 } else { 0 }
        );
        assert!(!second.is_finished());
        // This is a controlled callback refusal in the actual runtime. The
        // direct test separately proves a genuine diverged backend read error.
        let mut again = probe.hold_next();
        probe.fail_next_query(target);
        retry.release().unwrap();
        within(again.entered()).await.unwrap();
        assert_eq!(monitor.status().generations, generations);
        for metric in statistics {
            assert_eq!(
                observation_metric_samples(&h, metric),
                &samples + if refuse_statistics { 0 } else { 1 }
            );
        }
        // The actual accepted receipt remains owned throughout both failed
        // observation passes. Finish both callbacks before releasing its gate;
        // this is not a timing assumption about a publisher thread finishing.
        assert!(!second.is_finished());
        again.release().unwrap();
        observed(
            &monitor,
            "independent generation callbacks recovered",
            |s| s.revision == Some(committed),
        )
        .await;
        assert_eq!(
            (
                monitor.status().confirmed,
                monitor.status().expired,
                monitor.status().queued
            ),
            (1, 0, 0)
        );
        assert_eq!(monitor.status().submitted, 1);
        assert_eq!(monitor.status().generations, generations + 1);
        for metric in statistics {
            assert_eq!(observation_metric_samples(&h, metric), &samples + 1);
        }
        assert_eq!(
            observation_metric_samples(&h, "publisher.queue.ttl_expired"),
            &ttl_samples + 1
        );
        receipt.release().unwrap();
        assert_eq!(within(second).await.unwrap().unwrap(), second_hash);
        assert_eq!(
            (
                monitor.status().submitted,
                monitor.status().publication_attempts
            ),
            (2, 2)
        );
        assert_eq!(
            (
                monitor.status().confirmed,
                monitor.status().expired,
                monitor.status().queued
            ),
            (2, 0, 0)
        );
        blocks(&h, 1, Kind::Key).await;
        let following = db.view().unwrap().status().revision;
        observed(
            &monitor,
            "following generation after independent callbacks",
            |s| s.revision == Some(following),
        )
        .await;
        assert_eq!(
            (
                monitor.status().confirmed,
                monitor.status().expired,
                monitor.status().queued
            ),
            (2, 0, 0)
        );
        assert_eq!(monitor.status().generations, generations + 2);
        assert!(within(running.shutdown()).await.unwrap().status().joined);
        assert!(monitor.status().publisher_joined && monitor.status().joined);
    }
}

#[tokio::test]
async fn later_committed_events_progress_per_subscriber_with_a_real_owned_receipt() {
    use monitor::ObservationSubscriber as Lane;
    for (persist, lane, refused) in [
        (false, Lane::Watcher, ObservationQuery::PreviousTime),
        (
            true,
            Lane::Statistics,
            ObservationQuery::StatisticsGeneration(0),
        ),
        (false, Lane::OnChain, ObservationQuery::Generation(0)),
    ] {
        let lab = Lab::new();
        let mut configuration = config(false, true);
        configuration["publisher"]["fee"] = json!(100_000_000_000_000u64);
        let (p, settings) = prepared_with_metrics(&lab, persist, configuration, true);
        let db = p.configured().chain().database().clone();
        let running = p.launch(settings, || Ok(Default::default())).unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        let monitor = h.monitoring().unwrap();
        observed(&monitor, "initial observation", |s| s.revision.is_some()).await;
        let before = monitor.status().revision.unwrap();
        let first = within(monitor.single_transaction()).await.unwrap();
        let mut receipt = monitor
            .publication_probe()
            .hold_next(PublicationPoint::BeforeReceipt);
        let client = monitor.clone();
        let caller = tokio::spawn(async move { client.single_transaction().await });
        within(receipt.entered()).await.unwrap();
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
        let accepted = within(pool.peek(10, None, None).unwrap()).await.unwrap();
        assert_eq!(accepted.len(), 2);
        let second = accepted
            .iter()
            .find(|tx| tx.hash() != first)
            .unwrap()
            .hash();
        drop(accepted);
        let probe = monitor.observation_probe();
        let mut held = probe.hold_next();
        within(held.entered()).await.unwrap();
        count_observation_metric_names(
            &h,
            &[
                "gen_stats.tx.total",
                "block.propagation_time.key",
                "block.tx.total.micro",
            ],
        )
        .await;
        blocks(&h, 1, Kind::Key).await;
        let first_event = db.view().unwrap().status().revision;
        let mut query = probe.hold_query(refused);
        held.release().unwrap();
        within(query.entered()).await.unwrap();
        let mut retry = probe.hold_next();
        probe.fail_next_query(refused);
        query.release().unwrap();
        within(retry.entered()).await.unwrap();
        assert_eq!(monitor.status().revision, Some(before));
        // Both transactions enter a real micro after the failed key callback;
        // closing key2 is a different later journal event, not the held event.
        blocks(&h, 1, Kind::Micro).await;
        blocks(&h, 1, Kind::Key).await;
        let later = db.view().unwrap().status().revision;
        assert_eq!(later, first_event + 2);
        assert!(db.view().unwrap().location(first).unwrap().is_some());
        assert!(db.view().unwrap().location(second).unwrap().is_some());
        let mut pending = retry_refusing(&monitor, retry, &[refused]).await;
        // The old event may already have statistics while the later key
        // still awaits its own worker reply. Observe both other frontiers.
        for _ in 0..32 {
            let state = monitor.status();
            let window = &state.observation_window;
            assert_eq!(window.retired_revision, Some(before));
            assert!(window.last_work_units <= 64);
            if window
                .frontiers
                .iter()
                .all(|f| f.subscriber == lane || f.completed_revision == Some(later))
            {
                break;
            }
            pending = retry_refusing(&monitor, pending, &[refused]).await;
        }
        let state = monitor.status();
        let window = &state.observation_window;
        assert_eq!(window.snapshot_revision, Some(later));
        assert_eq!(window.dispatched_revision, Some(later));
        assert_eq!(window.retired_revision, Some(before));
        assert_eq!(window.occupancy, 3);
        assert_eq!(window.work, monitor::ObservationWork::Pending);
        assert!(window.last_work_units <= 64);
        for frontier in &window.frontiers {
            if frontier.subscriber == lane {
                assert_eq!(frontier.pending.unwrap().revision, first_event);
                assert_eq!(frontier.completed_revision, Some(before));
            } else {
                assert_eq!(frontier.completed_revision, Some(later));
                assert!(frontier.pending.is_none());
            }
        }
        assert_eq!(
            observation_metric_samples(&h, "gen_stats.tx.total"),
            if lane == Lane::Statistics {
                0.into()
            } else {
                2.into()
            }
        );
        assert_eq!(
            observation_metric_samples(&h, "block.tx.total.micro"),
            if lane == Lane::OnChain {
                0.into()
            } else {
                1.into()
            }
        );
        assert_eq!(
            observation_metric_samples(&h, "block.propagation_time.key"),
            if lane == Lane::Watcher {
                1.into()
            } else {
                2.into()
            }
        );
        assert_eq!(
            (state.confirmed, state.expired, state.queued),
            if lane == Lane::OnChain {
                (0, 0, 1)
            } else {
                (1, 0, 0)
            }
        );
        assert_eq!(state.generations, if lane == Lane::Watcher { 2 } else { 0 });
        assert_eq!((state.submitted, state.publication_attempts), (1, 2));
        assert!(!caller.is_finished());
        let again = retry_refusing(&monitor, pending, &[refused]).await;
        let after = monitor.status();
        assert_eq!(
            (after.confirmed, after.expired, after.generations),
            (state.confirmed, state.expired, state.generations)
        );
        assert_eq!(
            after
                .observation_window
                .frontiers
                .iter()
                .map(|f| f.completed_revision)
                .collect::<Vec<_>>(),
            window
                .frontiers
                .iter()
                .map(|f| f.completed_revision)
                .collect::<Vec<_>>()
        );
        again.release().unwrap();
        observed(&monitor, "every ordered subscriber recovered", |s| {
            s.revision == Some(later)
        })
        .await;
        assert_eq!(monitor.status().generations, 2);
        assert_eq!(
            observation_metric_samples(&h, "gen_stats.tx.total"),
            2.into()
        );
        assert_eq!(
            observation_metric_samples(&h, "block.tx.total.micro"),
            1.into()
        );
        assert_eq!(
            observation_metric_samples(&h, "block.propagation_time.key"),
            2.into()
        );
        receipt.release().unwrap();
        assert_eq!(within(caller).await.unwrap().unwrap(), second);
        assert_eq!(
            (
                monitor.status().confirmed,
                monitor.status().expired,
                monitor.status().queued
            ),
            (2, 0, 0)
        );
        assert_eq!(monitor.status().publication_attempts, 2);
        assert!(within(running.shutdown()).await.unwrap().status().joined);
        assert!(monitor.status().publisher_joined && monitor.status().joined);
    }
}

#[tokio::test]
async fn real_journal_quantum_and_full_window_keep_receipt_and_controls_owned() {
    let lab = Lab::new();
    let mut configuration = config(false, true);
    configuration["publisher"]["fee"] = json!(100_000_000_000_000u64);
    let (p, settings) = prepared_with_metrics(&lab, false, configuration, true);
    let db = p.configured().chain().database().clone();
    let running = p.launch(settings, || Ok(Default::default())).unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    let monitor = h.monitoring().unwrap();
    observed(&monitor, "baseline", |s| s.revision.is_some()).await;
    let initial = monitor.status();
    let mut receipt = monitor
        .publication_probe()
        .hold_next(PublicationPoint::BeforeReceipt);
    let client = monitor.clone();
    let caller = tokio::spawn(async move { client.single_transaction().await });
    within(receipt.entered()).await.unwrap();
    let probe = monitor.observation_probe();
    let mut held = probe.hold_next();
    within(held.entered()).await.unwrap();
    // Leave room for a complete 64-unit poll, then a full 64-entry
    // window beyond the watcher prefix, plus undispatched events.
    const KEYS: u64 = 96;
    blocks(&h, KEYS as i64, Kind::Key).await;
    let tip = db.view().unwrap().status().revision;
    assert_eq!(tip, initial.revision.unwrap() + KEYS);
    let mut child = monitor
        .statistics_probe()
        .hold_next(monitor::test_support::StatisticsPoint::BeforeAcquisition);
    let mut dispatched = probe.hold_next();
    held.release().unwrap();
    within(child.entered()).await.unwrap();
    within(dispatched.entered()).await.unwrap();
    let first = monitor.status();
    assert_eq!(first.observation_window.last_units_by_kind, [1, 2, 1, 1, 0]);
    assert_eq!(first.observation_window.last_work_units, 5);
    assert_eq!(
        first.observation_window.work,
        monitor::ObservationWork::Pending
    );
    assert_eq!(first.revision, initial.revision);
    assert_eq!(first.last_error, initial.last_error);
    assert_eq!(first.metric_errors, initial.metric_errors);
    assert!(first.statistics.in_flight);
    // The next tick can use its entire budget on a fresh view while
    // the worker holds its original acquisition.
    let mut quantum = probe.hold_next();
    dispatched.release().unwrap();
    within(quantum.entered()).await.unwrap();
    let yielded = monitor.status();
    assert_eq!(yielded.observation_window.last_work_units, 64);
    assert_eq!(
        yielded.observation_window.work,
        monitor::ObservationWork::Pending
    );
    assert_eq!(yielded.last_error, initial.last_error);
    assert_eq!(yielded.metric_errors, initial.metric_errors);
    assert!(yielded.revision.unwrap() < tip);
    assert_eq!(yielded.revision, initial.revision);
    assert!(yielded.statistics.in_flight);
    // Retirement trails the watcher while the first worker is held.
    // A refused watcher read will fence retirement at this exact prefix.
    let stalled = yielded.observation_window.frontiers[1]
        .completed_revision
        .unwrap();
    assert!(stalled > initial.revision.unwrap() && stalled + 64 < tip);
    child.release().unwrap();
    let mut query = probe.hold_query(ObservationQuery::PreviousTime);
    quantum.release().unwrap();
    within(query.entered()).await.unwrap();
    let mut pending = probe.hold_next();
    probe.fail_next_query(ObservationQuery::PreviousTime);
    query.release().unwrap();
    within(pending.entered()).await.unwrap();
    // A successful generation acquisition yields its poll. Allow at
    // least one tick per key plus bounded extra time for worker replies.
    for _ in 0..KEYS * 2 {
        let state = monitor.status();
        let window = &state.observation_window;
        assert!(window.occupancy <= 64 && window.last_work_units <= 64);
        assert_eq!(window.frontiers[1].completed_revision, Some(stalled));
        assert!(state.revision.unwrap() <= stalled);
        assert!(!caller.is_finished());
        if window.backpressured
            && window.frontiers[0].completed_revision == window.dispatched_revision
            && window.frontiers[2].completed_revision == window.dispatched_revision
        {
            break;
        }
        pending = retry_refusing(&monitor, pending, &[ObservationQuery::PreviousTime]).await;
    }
    let full = monitor.status();
    let dispatched = full.observation_window.dispatched_revision.unwrap();
    assert_eq!(full.revision, Some(stalled));
    assert_eq!(dispatched, stalled + 64);
    assert_eq!(full.observation_window.occupancy, 64);
    assert!(full.observation_window.backpressured);
    assert!(dispatched < tip);
    assert_eq!(
        full.observation_window.frontiers[1]
            .pending
            .unwrap()
            .revision,
        stalled + 1
    );
    assert_eq!(
        full.observation_window.frontiers[0].completed_revision,
        Some(dispatched)
    );
    assert_eq!(
        full.observation_window.frontiers[2].completed_revision,
        Some(dispatched)
    );
    assert!(!caller.is_finished());
    // Completing an already accepted publisher receipt and draining Stop do
    // not wait for the failed observer/window to become empty.
    monitor.stop_publishing().unwrap();
    receipt.release().unwrap();
    for _ in 0..16 {
        pending = retry_refusing(&monitor, pending, &[ObservationQuery::PreviousTime]).await;
        if caller.is_finished() {
            break;
        }
    }
    assert!(caller.is_finished());
    let hash = within(caller).await.unwrap().unwrap();
    let completed = monitor.status();
    assert_eq!(completed.revision, Some(stalled));
    assert!(completed.observation_window.backpressured);
    assert_eq!(
        (
            completed.last_transaction,
            completed.submitted,
            completed.publication_attempts
        ),
        (Some(hash), 1, 1)
    );
    assert_eq!(completed.outstanding_commands, 0);
    assert!(!completed.publishing);
    assert_eq!(completed.queued, 1);
    pending.release().unwrap();
    observed(
        &monitor,
        "backpressure drained into retained journal",
        |s| s.revision == Some(tip),
    )
    .await;
    assert_eq!(monitor.status().generations, KEYS);
    assert_eq!(
        (
            monitor.status().confirmed,
            monitor.status().expired,
            monitor.status().queued
        ),
        (0, 1, 0)
    );
    assert_eq!(
        monitor.status().observation_window.work,
        monitor::ObservationWork::Idle
    );
    assert!(within(running.shutdown()).await.unwrap().status().joined);
}

#[tokio::test]
async fn clean_statistics_child_retirement_preserves_real_confirmation_and_held_publication_receipt()
 {
    use monitor::test_support::StatisticsPoint;
    for persist in [false, true] {
        let lab = Lab::new();
        let mut configuration = config(false, true);
        configuration["publisher"]["fee"] = json!(100_000_000_000_000u64);
        let (p, settings) = prepared_with_metrics(&lab, persist, configuration, true);
        let db = p.configured().chain().database().clone();
        let running = p.launch(settings, || Ok(Default::default())).unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        let monitor = h.monitoring().unwrap();
        observed(&monitor, "statistics baseline", |s| s.revision.is_some()).await;
        let probe = monitor.observation_probe();
        let mut initial = probe.hold_next();
        within(initial.entered()).await.unwrap();
        let metrics = [
            "gen_stats.tx.total",
            "gen_stats.tx.monitoring",
            "gen_stats.microblocks.total",
        ];
        count_observation_metric_names(&h, &metrics).await;
        count_observation_metric_names(&h, &["publisher.queue.ttl_expired"]).await;
        initial.release().unwrap();
        let first = within(monitor.single_transaction()).await.unwrap();
        let mut receipt = monitor
            .publication_probe()
            .hold_next(PublicationPoint::BeforeReceipt);
        let client = monitor.clone();
        let caller = tokio::spawn(async move { client.single_transaction().await });
        within(receipt.entered()).await.unwrap();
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
        let accepted = within(pool.peek(10, None, None).unwrap()).await.unwrap();
        assert_eq!(accepted.len(), 2);
        let second = accepted
            .iter()
            .find(|tx| tx.hash() != first)
            .unwrap()
            .hash();
        drop(accepted);
        blocks(&h, 2, Kind::Any).await;
        let before = db.view().unwrap().status().revision;
        observed(&monitor, "actual included micro", |s| {
            s.revision == Some(before)
        })
        .await;
        assert!(db.view().unwrap().location(first).unwrap().is_some());
        assert!(db.view().unwrap().location(second).unwrap().is_some());
        let generations = monitor.status().generations;
        let child_generation = monitor.status().statistics.generation;
        let samples = observation_metric_samples(&h, metrics[0]);
        let ttl_samples = observation_metric_samples(&h, "publisher.queue.ttl_expired");
        let mut poll = probe.hold_next();
        within(poll.entered()).await.unwrap();
        blocks(&h, 1, Kind::Key).await;
        let committed = db.view().unwrap().status().revision;
        let statistics = monitor.statistics_probe();
        let mut acquisition = statistics.hold_next(StatisticsPoint::BeforeAcquisition);
        statistics.retire_next(StatisticsPoint::BeforeAcquisition);
        poll.release().unwrap();
        within(acquisition.entered()).await.unwrap();
        observed(&monitor, "parent owns held acquisition", |s| {
            s.statistics.in_flight
        })
        .await;
        assert!(!caller.is_finished());
        // Gate only the next fresh acquisition; an ordinary coordinator tick
        // may now occur while the old read is still retiring.
        let mut retry = probe.hold_query(ObservationQuery::StatisticsGeneration(1));
        acquisition.release().unwrap();
        within(retry.entered()).await.unwrap();
        let state = monitor.status();
        let progress = state.observation.unwrap();
        assert_eq!(state.revision, Some(before));
        assert_eq!(state.generations, generations);
        assert_eq!(progress.on_chain_stage, ObservationStage::Complete);
        assert_eq!(progress.watcher_stage, ObservationStage::Complete);
        assert_eq!(progress.statistics_stage, ObservationStage::Generation(1));
        assert_eq!((state.confirmed, state.expired, state.queued), (1, 0, 0));
        assert_eq!(
            state.last_error,
            Some(monitor::Error::StatisticsChildExited)
        );
        assert!(state.failure.is_none());
        assert!(state.statistics.joined && !state.statistics.running);
        assert_eq!(state.statistics.restarts, 1);
        for metric in metrics {
            assert_eq!(observation_metric_samples(&h, metric), samples);
        }
        assert_eq!(
            observation_metric_samples(&h, "publisher.queue.ttl_expired"),
            &ttl_samples + 1
        );
        assert!(!caller.is_finished());
        retry.release().unwrap();
        observed(&monitor, "fresh acquisition after actual join", |s| {
            s.revision == Some(committed)
        })
        .await;
        let state = monitor.status();
        assert_eq!(state.generations, generations + 1);
        assert_eq!(state.statistics.generation, child_generation + 1);
        assert_eq!(state.statistics.restarts, 1);
        for metric in metrics {
            assert_eq!(observation_metric_samples(&h, metric), &samples + 1);
        }
        assert_eq!(
            observation_metric_samples(&h, "publisher.queue.ttl_expired"),
            &ttl_samples + 1
        );
        assert!(!caller.is_finished());
        receipt.release().unwrap();
        assert_eq!(within(caller).await.unwrap().unwrap(), second);
        assert_eq!(
            (
                monitor.status().submitted,
                monitor.status().publication_attempts,
                monitor.status().confirmed,
                monitor.status().queued
            ),
            (2, 2, 2, 0)
        );
        blocks(&h, 1, Kind::Key).await;
        let following = db.view().unwrap().status().revision;
        observed(&monitor, "following generation", |s| {
            s.revision == Some(following)
        })
        .await;
        assert_eq!(monitor.status().generations, generations + 2);
        assert_eq!(
            (
                monitor.status().confirmed,
                monitor.status().expired,
                monitor.status().queued
            ),
            (2, 0, 0)
        );
        assert!(within(running.shutdown()).await.unwrap().status().joined);
        assert!(
            monitor.status().joined
                && monitor.status().publisher_joined
                && monitor.status().statistics.joined
        );
        assert!(!monitor.status().statistics.running);
    }
}

#[tokio::test]
async fn held_statistics_read_allows_real_publication_confirmation_expiry_and_removed_work() {
    use monitor::test_support::StatisticsPoint;
    let lab = Lab::new();
    let mut configuration = config(false, true);
    configuration["publisher"]["fee"] = json!(100_000_000_000_000u64);
    let (p, settings) = prepared_with_metrics(&lab, false, configuration, true);
    let db = p.configured().chain().database().clone();
    let running = p.launch(settings, || Ok(Default::default())).unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    let monitor = h.monitoring().unwrap();
    observed(&monitor, "initial cursor", |s| s.revision.is_some()).await;
    let probe = monitor.observation_probe();
    let mut initial = probe.hold_next();
    within(initial.entered()).await.unwrap();
    let names = [
        "gen_stats.tx.total",
        "gen_stats.tx.monitoring",
        "gen_stats.microblocks.total",
    ];
    count_observation_metric_names(&h, &names).await;
    initial.release().unwrap();
    let first = within(monitor.single_transaction()).await.unwrap();
    blocks(&h, 2, Kind::Any).await;
    let before = db.view().unwrap().status().revision;
    observed(&monitor, "included first transaction", |s| {
        s.revision == Some(before)
    })
    .await;
    assert!(db.view().unwrap().location(first).unwrap().is_some());
    let generations = monitor.status().generations;
    let samples = observation_metric_samples(&h, names[0]);
    let view = db.view().unwrap();
    let before_height = view
        .require_header(view.status().tip.unwrap())
        .unwrap()
        .common()
        .height;
    drop(view);
    let mut poll = probe.hold_next();
    within(poll.entered()).await.unwrap();
    blocks(&h, 1, Kind::Key).await;
    let mut held = monitor
        .statistics_probe()
        .hold_next(StatisticsPoint::BeforeAcquisition);
    poll.release().unwrap();
    within(held.entered()).await.unwrap();
    observed(
        &monitor,
        "first confirmed without statistics completion",
        |s| s.confirmed == 1,
    )
    .await;
    monitor.stop_publishing().unwrap();
    observed(&monitor, "control admitted during read", |s| {
        s.outstanding_commands == 0 && !s.publishing
    })
    .await;
    // This is an actual signed publication while the statistics child still
    // owns its read. The coordinator must deliver the real receipt.
    let second = within(monitor.single_transaction()).await.unwrap();
    blocks(&h, 1, Kind::Micro).await;
    blocks(&h, 1, Kind::Key).await;
    observed(&monitor, "later confirmation progresses", |s| {
        s.confirmed == 2
    })
    .await;
    assert!(db.view().unwrap().location(second).unwrap().is_some());
    let third = within(monitor.single_transaction()).await.unwrap();
    blocks(&h, 3, Kind::Key).await;
    let equality = db.view().unwrap().status().revision;
    observed(&monitor, "on-chain frontier at TTL equality", |s| {
        s.observation_window.frontiers[0].completed_revision == Some(equality)
    })
    .await;
    assert_eq!((monitor.status().expired, monitor.status().queued), (0, 1));
    blocks(&h, 1, Kind::Key).await;
    let committed = db.view().unwrap().status().revision;
    observed(&monitor, "later strict expiry progresses", |s| {
        s.expired == 1
            && s.observation_window.frontiers[0].completed_revision == Some(committed)
            && s.observation_window.frontiers[1].completed_revision == Some(committed)
    })
    .await;
    assert!(db.view().unwrap().location(third).unwrap().is_none());
    assert_eq!(monitor.status().revision, Some(before));
    assert_eq!(monitor.status().generations, generations);
    assert_eq!(
        (
            monitor.status().submitted,
            monitor.status().confirmed,
            monitor.status().expired,
            monitor.status().queued
        ),
        (3, 2, 1, 0)
    );
    assert!(monitor.status().statistics.in_flight);
    for name in names {
        assert_eq!(observation_metric_samples(&h, name), samples);
    }
    held.release().unwrap();
    observed(
        &monitor,
        "statistics catches actual committed history",
        |s| s.revision == Some(committed),
    )
    .await;
    let view = db.view().unwrap();
    let height = view
        .require_header(view.status().tip.unwrap())
        .unwrap()
        .common()
        .height;
    drop(view);
    let added = height - before_height;
    assert_eq!(monitor.status().generations, generations + added);
    for name in names {
        assert_eq!(observation_metric_samples(&h, name), &samples + added);
    }
    assert_eq!(
        (
            monitor.status().confirmed,
            monitor.status().expired,
            monitor.status().queued
        ),
        (2, 1, 0)
    );
    assert!(within(running.shutdown()).await.unwrap().status().joined);
    assert!(monitor.status().joined && monitor.status().statistics.joined);
    actual_rollback_discards_a_late_ready_statistics_result().await;
}

async fn actual_rollback_discards_a_late_ready_statistics_result() {
    use ae_chain::repository::rollback;
    use monitor::test_support::StatisticsPoint;
    let lab = Lab::new();
    let (p, settings) = prepared_with_metrics(&lab, false, config(false, false), true);
    let db = p.configured().chain().database().clone();
    let running = p.launch(settings, || Ok(Default::default())).unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    let monitor = h.monitoring().unwrap();
    observed(&monitor, "rollback baseline", |s| s.revision.is_some()).await;
    let probe = monitor.observation_probe();
    let mut initial = probe.hold_next();
    within(initial.entered()).await.unwrap();
    count_observation_metric_names(&h, &["gen_stats.tx.total"]).await;
    blocks(&h, 1, Kind::Key).await;
    let committed = db.view().unwrap().status().revision;
    let hash = db
        .view()
        .unwrap()
        .event(committed)
        .unwrap()
        .unwrap()
        .new_tip;
    let mut child = monitor
        .statistics_probe()
        .hold_next(StatisticsPoint::AfterReply);
    let mut next = probe.hold_next();
    initial.release().unwrap();
    within(child.entered()).await.unwrap();
    within(next.entered()).await.unwrap();
    assert_eq!(
        observation_metric_samples(&h, "gen_stats.tx.total"),
        0.into()
    );
    db.rollback(rollback::Target::Height(0), Default::default())
        .unwrap();
    let view = db.view().unwrap();
    let rolled = view.status().revision;
    assert!(view.block(hash).unwrap().is_none());
    assert!(view.event(rolled).unwrap().unwrap().removed.contains(&hash));
    drop(view);
    next.release().unwrap();
    observed(&monitor, "actual Removed abandons pending ordinal", |s| {
        s.revision == Some(rolled)
    })
    .await;
    assert_eq!(monitor.status().removed_observations, 1);
    assert_eq!(
        monitor.status().last_removed_observation.unwrap().block,
        hash
    );
    assert_eq!(monitor.status().generations, 0);
    assert_eq!(
        observation_metric_samples(&h, "gen_stats.tx.total"),
        0.into()
    );
    child.release().unwrap();
    blocks(&h, 1, Kind::Key).await;
    let replacement = db.view().unwrap().status().revision;
    observed(&monitor, "new event admits fresh result", |s| {
        s.revision == Some(replacement)
    })
    .await;
    assert_eq!(monitor.status().generations, 1);
    assert_eq!(
        observation_metric_samples(&h, "gen_stats.tx.total"),
        1.into()
    );
    assert!(within(running.shutdown()).await.unwrap().status().joined);
}

#[tokio::test]
async fn statistics_restart_recreates_missing_histograms_before_retrying_a_read() {
    statistics_metric_recovery(monitor::test_support::StatisticsPoint::BeforeAcquisition).await
}

#[tokio::test]
async fn statistics_restart_after_reply_repairs_the_group_without_recounting() {
    statistics_metric_recovery(monitor::test_support::StatisticsPoint::AfterReply).await
}

async fn statistics_metric_recovery(point: monitor::test_support::StatisticsPoint) {
    use ae_sync::observe::registry;
    use monitor::test_support::StatisticsPoint;
    let after_reply = point == StatisticsPoint::AfterReply;
    let lab = Lab::new();
    let (p, settings) = prepared(&lab, after_reply, config(false, false));
    let db = p.configured().chain().database().clone();
    let running = p.launch(settings, || Ok(Default::default())).unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    let monitor = h.monitoring().unwrap();
    observed(&monitor, "initial monitor revision", |s| {
        s.revision.is_some()
    })
    .await;
    let registry = h.metrics().unwrap().registry().unwrap();
    let total = "gen_stats.tx.total";
    let ttl = "publisher.queue.ttl_expired";
    let retained = if after_reply {
        vec![ttl]
    } else {
        vec![total, ttl]
    };
    count_observation_metric_names(&h, &retained).await;
    let retained_options = registry
        .histogram_options(&observation_metric_name(ttl))
        .unwrap();
    let statistics = monitor.statistics_probe();
    let mut old = statistics.hold_next(point);
    statistics.retire_next(point);
    blocks(&h, 1, Kind::Key).await;
    let revision = db.view().unwrap().status().revision;
    within(old.entered()).await.unwrap();
    if after_reply {
        observed(&monitor, "completed reply before child retirement", |s| {
            s.revision == Some(revision)
        })
        .await;
        assert_eq!(monitor.status().generations, 1);
        assert_zero_ttl_samples(&h, 1);
    }
    let mut missing = vec!["gen_stats.tx.monitoring", "gen_stats.microblocks.total"];
    if after_reply {
        missing.push(total);
    }
    let mut originals = Vec::new();
    for suffix in missing {
        let name = observation_metric_name(suffix);
        let options = registry.histogram_options(&name).unwrap();
        assert_eq!(options.config.time_span_ms, 3_600_000);
        within(registry.delete(&name).unwrap()).await.unwrap();
        assert_eq!(
            registry.histogram_options(&name),
            Err(registry::Error::NotFound)
        );
        originals.push((name, options));
    }
    // These two histograms belong to different, still-running observers.
    let untouched = ["forks.micro.height", "publisher.queue.size"].map(observation_metric_name);
    for name in &untouched {
        within(registry.delete(name).unwrap()).await.unwrap();
    }
    let mut barrier = if after_reply {
        // No new key is needed for the supervisor to restart the group.
        old.release().unwrap();
        observed(&monitor, "joined completed statistics child", |s| {
            s.statistics.restarts == 1
        })
        .await;
        monitor.observation_probe().hold_next()
    } else {
        let retry = statistics.hold_next(StatisticsPoint::BeforeAcquisition);
        old.release().unwrap();
        retry
    };
    within(barrier.entered()).await.unwrap();
    for (name, options) in originals {
        assert_eq!(
            registry.histogram_options(&name),
            Ok(options),
            "statistics restart must register {name:?}"
        );
    }
    for name in &untouched {
        assert_eq!(
            registry.histogram_options(name),
            Err(registry::Error::NotFound)
        );
    }
    for suffix in retained {
        assert_eq!(
            registry
                .histogram_options(&observation_metric_name(suffix))
                .unwrap(),
            retained_options
        );
    }
    let status = monitor.status();
    assert_eq!(status.statistics.restarts, 1);
    assert_eq!(status.statistics.completed, u64::from(after_reply));
    assert!(status.failure.is_none());
    if after_reply {
        assert_eq!(status.generations, 1);
        assert_zero_ttl_samples(&h, 1);
    } else {
        assert_eq!(observation_metric_samples(&h, total), 0.into());
    }
    barrier.release().unwrap();
    observed(
        &monitor,
        "first generation accounted for exactly once",
        |s| s.revision == Some(revision),
    )
    .await;
    assert_eq!(monitor.status().generations, 1);
    assert_zero_ttl_samples(&h, 1);
    blocks(&h, 1, Kind::Key).await;
    let revision = db.view().unwrap().status().revision;
    observed(
        &monitor,
        "following generation on the replacement child",
        |s| s.revision == Some(revision),
    )
    .await;
    let status = monitor.status();
    assert_eq!(status.generations, 2);
    assert_eq!(
        (
            status.statistics.generation,
            status.statistics.restarts,
            status.statistics.completed
        ),
        (2, 1, 2)
    );
    assert_eq!(status.metric_errors, 0);
    assert_zero_ttl_samples(&h, 2);
    if !after_reply {
        assert_eq!(observation_metric_samples(&h, total), 2.into());
    }
    assert!(within(running.shutdown()).await.unwrap().status().joined);
    assert!(monitor.status().statistics.joined && monitor.status().joined);
}
