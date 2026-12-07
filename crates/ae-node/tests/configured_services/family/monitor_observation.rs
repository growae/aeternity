use super::*;
use monitor::{
    ObservationStage,
    test_support::{ObservationQuery, PublicationPoint},
};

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
    assert_eq!(status.rollback_recoveries, 1);
    assert_eq!(status.last_rollback_witness, Some(rolled));
    assert_eq!(
        (status.confirmed, status.expired, status.generations),
        (0, 0, 1)
    );
    assert_eq!(
        observation_metric_samples(&h, "block.propagation_time.key"),
        1.into()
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
        2.into()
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

    let mut next = probe.hold_next();
    probe.fail_next_query(ObservationQuery::Generation(0));
    retry.release().unwrap();
    within(next.entered()).await.unwrap();
    let status = monitor.status();
    let progress = status.observation.unwrap();
    assert_eq!((progress.revision, progress.block), (committed, old));
    assert_eq!(progress.stage, ObservationStage::Generation(0));
    assert_eq!(progress.watcher_stage, ObservationStage::Complete);
    assert_eq!(progress.on_chain_stage, ObservationStage::Generation(0));
    assert_eq!(progress.statistics_stage, ObservationStage::Complete);
    assert_eq!(
        observation_metric_samples(&h, "gen_stats.tx.total"),
        1.into()
    );
    assert_eq!(progress.last_snapshot_revision, Some(reorganized));
    assert_eq!(progress.resumed_snapshots, 1);
    assert_eq!(status.revision, Some(before));
    assert_eq!(status.rollback_recoveries, 0);
    assert_eq!(
        observation_metric_samples(&h, "block.propagation_time.key"),
        1.into()
    );
    assert_zero_ttl_samples(&h, 0);
    assert_eq!(
        observation_metric_samples(&h, "block.time_since_prev.key"),
        1.into()
    );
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
