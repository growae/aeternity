use super::*;
use monitor::test_support::PublicationPoint;

fn ownership_config() -> Value {
    let mut value = config(false, true);
    // Accepted-receipt cases do not rely on fee-size convergence.
    value["publisher"]["fee"] = json!(100_000_000_000_000u64);
    value
}

#[derive(Default)]
struct Pushes(AtomicU64, AtomicU64, AtomicU64);
impl ae_chain::instrumentation::Sink for Pushes {
    fn event(&self, event: ae_chain::instrumentation::Event) {
        use ae_chain::instrumentation::{Counter, Event};
        let counter = match event {
            Event::Counter(Counter::PoolPush, 1) => &self.0,
            Event::Counter(Counter::PoolPushError, 1) => &self.1,
            Event::Counter(Counter::PoolPushIgnore, 1) => &self.2,
            _ => return,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }
    fn start(
        &self,
        _: ae_chain::instrumentation::Stage,
    ) -> Option<Box<dyn ae_chain::instrumentation::Span>> {
        None
    }
}

#[tokio::test]
async fn observation_confirms_and_expires_existing_entries_while_publisher_is_held() {
    for confirm in [true, false] {
        let lab = Lab::new();
        let (p, settings) = prepared_with_metrics(&lab, false, ownership_config(), false);
        let db = p.configured().chain().database().clone();
        let running = p.launch(settings, || Ok(Default::default())).unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        let monitor = h.monitoring().unwrap();
        observed(&monitor, "initialized", |s| s.revision.is_some()).await;
        let first = monitor.single_transaction().await.unwrap();
        let mut held = monitor
            .publication_probe()
            .hold_next(PublicationPoint::BeforeReceipt);
        let client = monitor.clone();
        let second = tokio::spawn(async move { client.single_transaction().await });
        within(held.entered()).await.unwrap();
        let accepted = receipt_transactions(&h).await;
        assert_eq!(accepted.len(), 2);
        let second_hash = accepted
            .iter()
            .find(|tx| tx.hash() != first)
            .unwrap()
            .hash();
        let revision = monitor.status().revision.unwrap();
        if confirm {
            blocks(&h, 2, Kind::Any).await;
            blocks(&h, 1, Kind::Key).await;
            observed(
                &monitor,
                "existing confirmation during publisher hold",
                |s| s.confirmed == 1,
            )
            .await;
            assert_eq!(monitor.status().expired, 0);
        } else {
            blocks(&h, 3, Kind::Key).await;
            observed(&monitor, "generation at TTL equality", |s| {
                s.generations >= 3
            })
            .await;
            assert_eq!(monitor.status().expired, 0);
            blocks(&h, 1, Kind::Key).await;
            observed(&monitor, "existing expiry during publisher hold", |s| {
                s.expired == 1
            })
            .await;
            assert_eq!(monitor.status().confirmed, 0);
        }
        assert!(monitor.status().revision.unwrap() > revision);
        assert!(!second.is_finished());
        assert_eq!(monitor.status().submitted, 1);
        assert_eq!(monitor.status().queued, 0);
        assert_eq!(monitor.status().last_transaction, Some(first));
        held.release().unwrap();
        assert_eq!(within(second).await.unwrap().unwrap(), second_hash);
        assert_eq!(monitor.status().submitted, 2);
        if confirm {
            // Explicit Rust robustness: retain the matching observation across
            // its owned receipt delay, instead of the native cross-sender loss.
            assert!(db.view().unwrap().location(first).unwrap().is_some());
            assert!(db.view().unwrap().location(second_hash).unwrap().is_some());
            assert_eq!(monitor.status().confirmed, 2);
            assert_eq!(monitor.status().queued, 0);
        } else {
            assert_eq!(monitor.status().confirmed, 0);
            assert_eq!(monitor.status().expired, 1);
            assert_eq!(monitor.status().queued, 1);
        }
        assert!(within(running.shutdown()).await.unwrap().status().joined);
        assert!(monitor.status().publisher_joined && monitor.status().joined);
    }
}

#[tokio::test]
async fn stable_publication_child_exits_preserve_real_receipts_without_duplicate_pushes() {
    for point in [
        PublicationPoint::BeforePreparation,
        PublicationPoint::BeforeAdmission,
        PublicationPoint::BeforeReceipt,
        PublicationPoint::AfterReceipt,
        PublicationPoint::BeforeCompletion,
    ] {
        let lab = Lab::new();
        let (p, settings) = prepared_with_metrics(&lab, false, ownership_config(), false);
        let db = p.configured().chain().database().clone();
        let pushes = Arc::new(Pushes::default());
        let _binding = db.instrumentation().bind(pushes.clone()).unwrap();
        let running = p.launch(settings, || Ok(Default::default())).unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        let monitor = h.monitoring().unwrap();
        observed(&monitor, "initialized", |s| s.revision.is_some()).await;
        monitor.publication_probe().exit_next(point);
        let first = within(monitor.single_transaction()).await;
        let hash = if matches!(
            point,
            PublicationPoint::BeforePreparation | PublicationPoint::BeforeAdmission
        ) {
            assert_eq!(first, Err(monitor::Error::WorkerPanicked));
            assert_eq!(pushes.0.load(Ordering::Relaxed), 0);
            within(monitor.single_transaction()).await.unwrap()
        } else {
            first.unwrap()
        };
        assert_eq!(monitor.status().publication_attempts, 1, "{point:?}");
        assert_eq!(pushes.0.load(Ordering::Relaxed), 1, "{point:?}");
        assert_eq!(pushes.1.load(Ordering::Relaxed), 0);
        assert_eq!(pushes.2.load(Ordering::Relaxed), 0);
        let status = monitor.status();
        assert_eq!(
            (status.publisher_restarts, status.submitted, status.queued),
            (1, 1, 1)
        );
        assert_eq!(status.last_transaction, Some(hash));
        assert_eq!(status.failure, None);
        assert!(h.status().ready);
        assert!(within(running.shutdown()).await.unwrap().status().joined);
        assert!(monitor.status().publisher_joined && monitor.status().joined);
    }
}

#[tokio::test]
async fn periodic_publisher_reports_real_admission_expiry_only_to_its_named_counter() {
    use ae_node::operational_log::{Limits, Owner, Settings, Sink};
    use ae_storage::pool::{Failure, worker};
    use ae_sync::{
        observe::registry,
        routing::{Name, Part},
    };

    let lab = Lab::new();
    let (mut p, settings) = prepared(&lab, false, ownership_config());
    let db = p.configured().chain().database().clone();
    let logger = Owner::open(
        Settings {
            root: lab.0.join("publisher-expiry-log"),
            level: None,
            hwm: None,
            history_layout: None,
        },
        Limits {
            console: false,
            ..Default::default()
        },
    )
    .unwrap();
    let log = logger.handle();
    p.configure_monitor_logging(Some(log.clone()));
    let running = p.launch(settings, || Ok(Default::default())).unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    let monitor = h.monitoring().unwrap();
    receipt_observed(&monitor, &db).await;
    let registry = h.metrics().unwrap().registry().unwrap();
    let counter = |reason| -> Name {
        ["ae", "epoch", "aemon", "publisher", "post_tx", reason]
            .into_iter()
            .map(Part::atom)
            .collect()
    };
    let generic = counter("error");
    let expired = counter("ttl_expired");
    for name in [&generic, &expired] {
        assert!(matches!(
            registry.metric_info(name),
            Err(registry::Error::NotFound)
        ));
    }
    within(
        registry
            .ensure(&generic, registry::Kind::Counter, true)
            .unwrap(),
    )
    .await
    .unwrap();
    registry
        .update(&generic, &registry::Value::Integer(7.into()))
        .unwrap();

    // Preparation fixes TTL at height + 2. Admission reads the new tip.
    // The first two jobs miss the deadline by one key. The third meets it.
    for (attempt, advance, height) in [(1u64, 3, 3), (2, 3, 6), (3, 2, 8)] {
        if attempt == 2 {
            within(
                registry
                    .ensure(&expired, registry::Kind::Counter, true)
                    .unwrap(),
            )
            .await
            .unwrap();
        }
        let mut held = monitor
            .publication_probe()
            .hold_next(PublicationPoint::BeforeAdmission);
        monitor.start_publishing().unwrap();
        within(held.entered()).await.unwrap();
        blocks(&h, advance, Kind::Key).await;
        receipt_observed(&monitor, &db).await;
        {
            let view = db.view().unwrap();
            assert_eq!(view.canonical_key(height).unwrap(), view.status().tip);
        }
        let waiting = monitor.status();
        assert!(waiting.publishing && waiting.publication_in_flight && waiting.publisher_running);
        assert_eq!(waiting.publication_attempts, attempt - 1);
        held.release().unwrap();
        observed(&monitor, "periodic admission receipt joined", |s| {
            s.publication_attempts >= attempt && !s.publication_in_flight
        })
        .await;
        let status = monitor.status();
        assert!(status.running && status.publishing && status.publisher_joined);
        assert!(!status.publisher_running && status.failure.is_none());
        assert_eq!(
            (status.publication_attempts, status.publisher_restarts),
            (attempt, 0)
        );
        assert_eq!(
            (status.metric_errors, status.expired, status.confirmed),
            (1, 0, 0)
        );
        assert_eq!(metric(&h, "publisher.post_tx.error"), 7.into());
        if attempt == 1 {
            assert!(matches!(
                registry.metric_info(&expired),
                Err(registry::Error::NotFound)
            ));
        } else {
            assert_eq!(metric(&h, "publisher.post_tx.ttl_expired"), 1.into());
        }
        if attempt < 3 {
            assert_eq!(
                status.last_error,
                Some(monitor::Error::Pool(worker::Error::Service(
                    Failure::Policy(ae_mempool::pool::Error::TtlExpired)
                )))
            );
            assert_eq!(
                (status.submitted, status.queued, status.last_transaction),
                (0, 0, None)
            );
            assert!(receipt_transactions(&h).await.is_empty());
            assert_eq!(metric(&h, "publisher.post_tx.success"), 0.into());
        } else {
            assert_eq!((status.submitted, status.queued), (1, 1));
            let accepted = receipt_transactions(&h).await;
            assert_eq!(accepted.len(), 1);
            assert_eq!(status.last_transaction, Some(accepted[0].hash()));
            let TransactionLeaf::Spend(spend) = accepted[0].transaction().leaf() else {
                panic!("expected a publisher spend")
            };
            assert_eq!(spend.ttl(), &height.into());
            assert_eq!(metric(&h, "publisher.post_tx.success"), 1.into());
        }
        monitor.stop_publishing().unwrap();
        observed(&monitor, "periodic publisher stopped", |s| !s.publishing).await;
    }
    assert!(h.status().ready);
    assert!(within(running.shutdown()).await.unwrap().status().joined);
    assert!(monitor.status().publisher_joined && monitor.status().joined);
    let done = within(logger.shutdown()).await.unwrap();
    assert_eq!((done.written, done.failed_records), (1, 0));
    let path = log.settings().root.join(Sink::General.filename());
    let record: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    assert_eq!(record["level"], "error");
    assert_eq!(
        record["message"],
        "Monitoring metric update failed: ae.epoch.aemon.publisher.post_tx.ttl_expired; error = NotFound"
    );
}

#[tokio::test]
async fn stop_publishing_keeps_dispatched_single_fee_retry_alive() {
    let lab = Lab::new();
    let (p, settings) = prepared_with_metrics(&lab, false, ownership_config(), false);
    let db = p.configured().chain().database().clone();
    let pushes = Arc::new(Pushes::default());
    let _binding = db.instrumentation().bind(pushes.clone()).unwrap();
    let running = p.launch(settings, || Ok(Default::default())).unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    let monitor = h.monitoring().unwrap();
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
        pool.set_minimum_miner_gas_price(1_000_000_000u64.into())
            .unwrap(),
    )
    .await
    .unwrap();
    let mut held = monitor
        .publication_probe()
        .hold_next(PublicationPoint::BeforeAdmission);
    let client = monitor.clone();
    let result = tokio::spawn(async move { client.single_transaction().await });
    within(held.entered()).await.unwrap();
    // Both the initial floor and adjusted ordinary spend fee fit six bytes:
    // one deliberate miner-price rejection, without fee-size convergence.
    within(
        pool.set_minimum_miner_gas_price(10_000_000_000u64.into())
            .unwrap(),
    )
    .await
    .unwrap();
    monitor.stop_publishing().unwrap();
    observed(&monitor, "stop command processed", |s| {
        s.outstanding_commands == 1 && !s.publishing
    })
    .await;
    held.release().unwrap();
    within(result).await.unwrap().unwrap();
    assert_eq!(monitor.status().publication_attempts, 2);
    assert_eq!(pushes.0.load(Ordering::Relaxed), 1);
    assert_eq!(pushes.1.load(Ordering::Relaxed), 1);
    assert_eq!(pushes.2.load(Ordering::Relaxed), 0);
    assert_eq!(monitor.status().submitted, 1);
    assert_eq!(monitor.status().last_error, None);
    assert!(within(running.shutdown()).await.unwrap().status().joined);
}

#[tokio::test]
async fn outstanding_single_calls_are_bounded_including_parked_replies() {
    let lab = Lab::new();
    // Keep all eight admitted spends unmined without crossing the fixture's
    // ordinary Created-transaction nonce ceiling (the default is five).
    let (p, settings) =
        prepared_with_metrics_and_nonce_offset(&lab, false, ownership_config(), false, Some(16));
    let running = p.launch(settings, || Ok(Default::default())).unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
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
    let policy = within(pool.policy_settings(1024).unwrap()).await.unwrap();
    assert_eq!(policy.value.nonce_offset, 16.into());
    drop(policy);
    let monitor = h.monitoring().unwrap();
    let mut held = monitor
        .publication_probe()
        .hold_next(PublicationPoint::BeforeReceipt);
    let client = monitor.clone();
    let mut calls = vec![tokio::spawn(
        async move { client.single_transaction().await },
    )];
    within(held.entered()).await.unwrap();
    for _ in 1..8 {
        let client = monitor.clone();
        calls.push(tokio::spawn(
            async move { client.single_transaction().await },
        ));
    }
    observed(&monitor, "eight retained commands", |s| {
        s.outstanding_commands == 8
    })
    .await;
    assert_eq!(
        monitor.single_transaction().await,
        Err(monitor::Error::Busy)
    );
    assert_eq!(monitor.status().submitted, 0);
    held.release().unwrap();
    for call in calls {
        within(call).await.unwrap().unwrap();
    }
    observed(&monitor, "all command credits released", |s| {
        s.outstanding_commands == 0
    })
    .await;
    assert_eq!(monitor.status().submitted, 8);
    assert!(within(running.shutdown()).await.unwrap().status().joined);
}

#[tokio::test]
async fn owner_drop_and_cancelled_wait_leave_publisher_owned_until_terminal() {
    for cancel_wait in [false, true] {
        let lab = Lab::new();
        let (p, settings) = prepared_with_metrics(&lab, false, ownership_config(), false);
        let running = p.launch(settings, || Ok(Default::default())).unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        let monitor = h.monitoring().unwrap();
        let mut held = monitor
            .publication_probe()
            .hold_next(PublicationPoint::BeforeReceipt);
        let client = monitor.clone();
        let result = tokio::spawn(async move { client.single_transaction().await });
        within(held.entered()).await.unwrap();
        if cancel_wait {
            let waiting = tokio::spawn(running.wait());
            tokio::task::yield_now().await;
            waiting.abort();
            assert!(matches!(waiting.await, Err(error) if error.is_cancelled()));
        } else {
            drop(running);
        }
        held.release().unwrap();
        within(result).await.unwrap().unwrap();
        observed(&monitor, "eventual unawaited owner cleanup", |s| {
            !s.running && s.publisher_joined
        })
        .await;
        assert!(!monitor.status().publisher_running);
        assert_eq!(monitor.status().submitted, 1);
        assert_eq!(monitor.status().failure, None);
        // Unawaited Drop cannot truthfully claim the coordinator thread was
        // joined; explicit shutdown has the stronger joined contract.
        assert!(!monitor.status().joined);
    }
}

#[tokio::test]
async fn shutdown_joins_a_publisher_with_a_retained_terminal_completion() {
    let lab = Lab::new();
    let (p, settings) = prepared_with_metrics(&lab, false, ownership_config(), false);
    let running = p.launch(settings, || Ok(Default::default())).unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    let monitor = h.monitoring().unwrap();
    let mut held = monitor
        .publication_probe()
        .hold_next(PublicationPoint::BeforeCompletion);
    let client = monitor.clone();
    let result = tokio::spawn(async move { client.single_transaction().await });
    within(held.entered()).await.unwrap();
    let waiting = tokio::spawn(running.shutdown());
    tokio::task::yield_now().await;
    assert!(!monitor.status().joined);
    assert!(!result.is_finished());
    held.release().unwrap();
    within(result).await.unwrap().unwrap();
    assert!(within(waiting).await.unwrap().unwrap().status().joined);
    assert!(monitor.status().publisher_joined && monitor.status().joined);
    assert_eq!(monitor.status().submitted, 1);
}

#[tokio::test]
async fn exhausted_child_restart_budget_drains_an_admitted_job_before_join() {
    let lab = Lab::new();
    let (p, settings) = prepared_with_metrics(&lab, false, ownership_config(), false);
    let db = p.configured().chain().database().clone();
    let pushes = Arc::new(Pushes::default());
    let _binding = db.instrumentation().bind(pushes.clone()).unwrap();
    let running = p.launch(settings, || Ok(Default::default())).unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    let monitor = h.monitoring().unwrap();
    let probe = monitor.publication_probe().clone();
    let mut held = Some(probe.hold_next(PublicationPoint::BeforeReceipt));
    let client = monitor.clone();
    let result = tokio::spawn(async move { client.single_transaction().await });
    for exit in 0..6 {
        let mut current = held.take().unwrap();
        within(current.entered()).await.unwrap();
        probe.exit_next(PublicationPoint::BeforeReceipt);
        if exit < 5 {
            held = Some(probe.hold_next(PublicationPoint::BeforeReceipt));
        }
        current.release().unwrap();
    }
    // Exhausting restart policy cannot turn an already accepted real success
    // into a fabricated non-commit. It does make the service terminal.
    within(result).await.unwrap().unwrap();
    assert_eq!(pushes.0.load(Ordering::Relaxed), 1);
    assert_eq!(monitor.status().publication_attempts, 1);
    assert_eq!(monitor.status().publisher_restarts, 5);
    assert_eq!(
        monitor.status().failure,
        Some(monitor::Error::RestartExhausted)
    );
    assert!(within(running.shutdown()).await.is_err());
    assert!(monitor.status().publisher_joined && monitor.status().joined);
    assert_eq!(monitor.status().submitted, 1);
}

#[tokio::test]
async fn cancelling_shutdown_wait_does_not_lose_the_started_monitor_join() {
    let lab = Lab::new();
    let (p, settings) = prepared_with_metrics(&lab, false, ownership_config(), false);
    let running = p.launch(settings, || Ok(Default::default())).unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    let monitor = h.monitoring().unwrap();
    let mut held = monitor
        .publication_probe()
        .hold_next(PublicationPoint::BeforeCompletion);
    let client = monitor.clone();
    let result = tokio::spawn(async move { client.single_transaction().await });
    within(held.entered()).await.unwrap();
    let waiting = tokio::spawn(running.shutdown());
    // A source-owned join task, rather than elapsed time, establishes whether
    // cancellation happens after monitor.finish transferred its join handle.
    observed(&monitor, "monitor join task started", |s| s.joining).await;
    waiting.abort();
    assert!(matches!(waiting.await, Err(error) if error.is_cancelled()));
    held.release().unwrap();
    within(result).await.unwrap().unwrap();
    observed(
        &monitor,
        "cancelled waiter still finalized actual join",
        |s| s.joined,
    )
    .await;
    assert!(monitor.status().publisher_joined && !monitor.status().running);
    assert_eq!(monitor.status().failure, None);
}

#[tokio::test]
async fn unknown_core_child_panics_remain_terminal_without_replaying_admission() {
    for point in [
        PublicationPoint::SubmittingCore,
        PublicationPoint::ObservingCore,
    ] {
        let lab = Lab::new();
        let (p, settings) = prepared_with_metrics(&lab, false, ownership_config(), false);
        let db = p.configured().chain().database().clone();
        let pushes = Arc::new(Pushes::default());
        let _binding = db.instrumentation().bind(pushes.clone()).unwrap();
        let running = p.launch(settings, || Ok(Default::default())).unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        let monitor = h.monitoring().unwrap();
        monitor.publication_probe().exit_next(point);
        let result = within(monitor.single_transaction()).await;
        if point == PublicationPoint::SubmittingCore {
            assert_eq!(result, Err(monitor::Error::WorkerPanicked));
            assert_eq!(pushes.0.load(Ordering::Relaxed), 0);
            assert_eq!(monitor.status().publication_attempts, 0);
        } else {
            // The injected core unwind occurs before consumption, so the fatal
            // receipt-only drain still discovers this real pool success.
            result.unwrap();
            assert_eq!(pushes.0.load(Ordering::Relaxed), 1);
            assert_eq!(monitor.status().publication_attempts, 1);
        }
        assert_eq!(monitor.status().publisher_restarts, 0);
        assert_eq!(
            monitor.status().failure,
            Some(monitor::Error::WorkerPanicked)
        );
        assert!(within(running.shutdown()).await.is_err());
        assert!(monitor.status().publisher_joined && monitor.status().joined);
    }
}

#[tokio::test]
async fn closing_while_submitting_is_held_prevents_new_pool_admission() {
    let lab = Lab::new();
    let (p, settings) = prepared_with_metrics(&lab, false, ownership_config(), false);
    let db = p.configured().chain().database().clone();
    let pushes = Arc::new(Pushes::default());
    let _binding = db.instrumentation().bind(pushes.clone()).unwrap();
    let running = p.launch(settings, || Ok(Default::default())).unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    let monitor = h.monitoring().unwrap();
    let mut held = monitor
        .publication_probe()
        .hold_next(PublicationPoint::SubmittingCore);
    let client = monitor.clone();
    let result = tokio::spawn(async move { client.single_transaction().await });
    within(held.entered()).await.unwrap();
    h.request_shutdown();
    assert_eq!(
        monitor.single_transaction().await,
        Err(monitor::Error::Closed)
    );
    held.release().unwrap();
    assert_eq!(within(result).await.unwrap(), Err(monitor::Error::Closed));
    assert_eq!(pushes.0.load(Ordering::Relaxed), 0);
    assert_eq!(monitor.status().publication_attempts, 0);
    assert!(within(running.shutdown()).await.unwrap().status().joined);
    assert!(monitor.status().publisher_joined && monitor.status().joined);
    assert_eq!(monitor.status().failure, None);
}

#[tokio::test]
async fn dropping_single_caller_does_not_cancel_receipt_or_leak_command_credit() {
    let lab = Lab::new();
    let (p, settings) = prepared_with_metrics(&lab, false, ownership_config(), false);
    let running = p.launch(settings, || Ok(Default::default())).unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    let monitor = h.monitoring().unwrap();
    let mut held = monitor
        .publication_probe()
        .hold_next(PublicationPoint::BeforeReceipt);
    let client = monitor.clone();
    let caller = tokio::spawn(async move { client.single_transaction().await });
    within(held.entered()).await.unwrap();
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());
    assert_eq!(monitor.status().outstanding_commands, 1);
    held.release().unwrap();
    observed(&monitor, "abandoned caller receipt retained", |s| {
        s.submitted == 1 && s.outstanding_commands == 0
    })
    .await;
    assert_eq!(monitor.status().queued, 1);
    within(monitor.single_transaction()).await.unwrap();
    assert_eq!(monitor.status().submitted, 2);
    assert!(within(running.shutdown()).await.unwrap().status().joined);
}

#[tokio::test]
async fn due_periodic_and_fifo_singles_follow_mailbox_order_without_starvation() {
    use std::{collections::VecDeque, future::Future, pin::Pin, task::Poll};
    // Poll the retained real caller futures directly. Gate-established receipt
    // completion, not task scheduling or elapsed time, determines readiness.
    async fn still_pending<F: Future>(mut future: Pin<&mut F>) {
        std::future::poll_fn(|cx| {
            assert!(
                future.as_mut().poll(cx).is_pending(),
                "single completed out of turn"
            );
            Poll::Ready(())
        })
        .await;
    }
    async fn completed<F: Future>(mut future: Pin<&mut F>) -> F::Output {
        std::future::poll_fn(|cx| match future.as_mut().poll(cx) {
            Poll::Ready(value) => Poll::Ready(value),
            Poll::Pending => panic!("gate-established completed single was not ready"),
        })
        .await
    }

    let lab = Lab::new();
    let mut configuration = ownership_config();
    configuration["publisher"]["interval"] = json!(0);
    // The actual runtime launch resolves this zero interval through Settings;
    // each real periodic completion then resolves it again through Policy.
    // Ten unmined spends need an explicit fixture nonce ceiling above five.
    let (p, settings) =
        prepared_with_metrics_and_nonce_offset(&lab, false, configuration, false, Some(16));
    let running = p.launch(settings, || Ok(Default::default())).unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    let monitor = h.monitoring().unwrap();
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
    let policy = within(pool.policy_settings(1024).unwrap()).await.unwrap();
    assert_eq!(policy.value.nonce_offset, 16.into());
    drop(policy);
    let probe = monitor.publication_probe().clone();
    let mut held = probe.hold_next(PublicationPoint::BeforeAdmission);
    let mut first = Box::pin(monitor.single_transaction());
    still_pending(first.as_mut()).await;
    within(held.entered()).await.unwrap();

    let mut singles = VecDeque::new();
    for _ in 0..3 {
        let mut single = Box::pin(monitor.single_transaction());
        still_pending(single.as_mut()).await;
        singles.push_back(single);
    }
    monitor.start_publishing().unwrap();
    observed(
        &monitor,
        "periodic intent enabled behind held single",
        |s| s.publishing && s.outstanding_commands == 4,
    )
    .await;

    let mut actual_order = Vec::new();
    for nonce in 1..=9u64 {
        // The Single arriving during nonce 2 still precedes the Start's
        // self-post. During nonce 6 queue two Singles before its renewal,
        // then queue another during nonce 7 after that renewal is due.
        let arrivals = match nonce {
            2 | 7 => 1,
            6 => 2,
            _ => 0,
        };
        for _ in 0..arrivals {
            let mut single = Box::pin(monitor.single_transaction());
            still_pending(single.as_mut()).await;
            singles.push_back(single);
        }
        let mut successor = probe.hold_next(PublicationPoint::BeforeAdmission);
        held.release().unwrap();
        within(successor.entered()).await.unwrap();
        held = successor;
        // The sole successor cannot start until this publication's receipt was
        // joined, queued and replied. Exact nonce gaps identify real periodic
        // spends while the FIFO single futures remain unresolved.
        let hash = monitor.status().last_transaction.unwrap();
        assert_eq!(monitor.status().submitted, nonce);
        if nonce == 1 {
            assert_eq!(completed(first.as_mut()).await.unwrap(), hash);
        } else if !matches!(nonce, 6 | 9) {
            let mut single = singles.pop_front().unwrap();
            assert_eq!(completed(single.as_mut()).await.unwrap(), hash);
        }
        assert_eq!(
            monitor.status().outstanding_commands,
            singles.len(),
            "receipts after nonce {nonce}"
        );
        for single in &mut singles {
            still_pending(single.as_mut()).await;
        }
        let signed = within(pool.peek(16, None, None).unwrap()).await.unwrap();
        assert_eq!(signed.len(), nonce as usize);
        let transaction = signed.iter().find(|tx| tx.hash() == hash).unwrap();
        let TransactionLeaf::Spend(spend) = transaction.transaction().leaf() else {
            panic!("actual monitor self-spend");
        };
        assert_eq!(spend.nonce().to_u64().unwrap(), nonce);
        assert!(!actual_order.contains(&hash));
        actual_order.push(hash);
    }
    assert_eq!(singles.len(), 1);
    // Stop is processed while the tenth job is held. It changes future
    // periodic intent, while this already-dispatched FIFO Single still runs.
    monitor.stop_publishing().unwrap();
    observed(&monitor, "Stop fence before last single admission", |s| {
        !s.publishing && s.outstanding_commands == 1
    })
    .await;
    held.release().unwrap();
    let last = within(singles.pop_front().unwrap()).await.unwrap();
    observed(
        &monitor,
        "ten real completions and no future periodic job",
        |s| s.submitted == 10 && s.outstanding_commands == 0 && !s.publication_in_flight,
    )
    .await;
    let signed = within(pool.peek(16, None, None).unwrap()).await.unwrap();
    assert_eq!(signed.len(), 10);
    let transaction = signed.iter().find(|tx| tx.hash() == last).unwrap();
    let TransactionLeaf::Spend(spend) = transaction.transaction().leaf() else {
        panic!("actual final monitor self-spend");
    };
    assert_eq!(spend.nonce().to_u64().unwrap(), 10);
    assert!(!actual_order.contains(&last));
    assert_eq!(monitor.status().publication_attempts, 10);
    assert!(within(running.shutdown()).await.unwrap().status().joined);
    assert!(monitor.status().publisher_joined && monitor.status().joined);
}

async fn receipt_transactions(
    h: &node::Handle,
) -> Vec<Arc<ae_tx::SignedTransaction<ae_tx::Transaction>>> {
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
    within(pool.peek(16, None, None).unwrap()).await.unwrap()
}
async fn receipt_observed(monitor: &monitor::Handle, db: &ae_storage::Database) {
    let revision = db.view().unwrap().status().revision;
    observed(monitor, "real receipt generation observed", |s| {
        s.revision == Some(revision)
    })
    .await;
}

#[tokio::test]
async fn stopped_receipt_cannot_postpone_a_fresh_periodic_start() {
    for persist in [false, true] {
        for restart in [false, true] {
            let lab = Lab::new();
            let (p, settings) = prepared(&lab, persist, ownership_config());
            let db = p.configured().chain().database().clone();
            let running = p.launch(settings, || Ok(Default::default())).unwrap();
            let mut h = running.handle();
            ready(&mut h).await;
            let monitor = h.monitoring().unwrap();
            receipt_observed(&monitor, &db).await;
            let probe = monitor.publication_probe();
            let mut first = probe.hold_next(PublicationPoint::BeforeReceipt);
            monitor.start_publishing().unwrap();
            within(first.entered()).await.unwrap();
            let pending = receipt_transactions(&h).await;
            assert_eq!(pending.len(), 1);
            let old = pending[0].hash();
            monitor.stop_publishing().unwrap();
            observed(&monitor, "old periodic timer stopped", |s| {
                !s.publishing && s.publication_in_flight
            })
            .await;

            // A fresh Start owes one immediate post. It cannot run concurrently
            // with the old publication, whose accepted transaction can still land.
            monitor.start_publishing().unwrap();
            observed(&monitor, "new periodic intent accepted", |s| {
                s.publishing && s.outstanding_commands == 0
            })
            .await;
            blocks(&h, 1, Kind::Key).await;
            blocks(&h, 1, Kind::Micro).await;
            blocks(&h, 1, Kind::Key).await;
            receipt_observed(&monitor, &db).await;
            assert!(db.view().unwrap().location(old).unwrap().is_some());
            assert_eq!(monitor.status().submitted, 0);
            assert_eq!(monitor.status().publication_attempts, 1);

            if restart {
                probe.exit_next(PublicationPoint::BeforeReceipt);
            }
            let mut fresh = probe.hold_next(PublicationPoint::BeforeAdmission);
            first.release().unwrap();
            observed(&monitor, "old publication joined", |s| s.submitted == 1).await;

            // Cross a complete coordinator iteration. This distinguishes a lost
            // Start from a slow child without waiting for the one-hour interval.
            let mut tick = monitor.observation_probe().hold_next();
            within(tick.entered()).await.unwrap();
            let mut after = monitor.observation_probe().hold_next();
            tick.release().unwrap();
            within(after.entered()).await.unwrap();
            after.release().unwrap();
            // Registration can span several coordinator ticks. Keep the next
            // admission held until the publisher has made its dispatch decision.
            observed(&monitor, "fresh registration resolved", |s| {
                !s.publisher_registering
            })
            .await;
            let status = monitor.status();
            assert!(
                status.publishing && status.publication_in_flight,
                "fresh Start lost: {status:?}"
            );
            assert_eq!(status.publisher_restarts, u64::from(restart));
            assert_eq!(status.last_transaction, Some(old));
            assert_eq!((status.confirmed, status.queued), (1, 0));
            within(fresh.entered()).await.unwrap();

            monitor.stop_publishing().unwrap();
            observed(&monitor, "second timer stopped", |s| !s.publishing).await;
            fresh.release().unwrap();
            observed(&monitor, "new publication joined", |s| {
                s.submitted == 2 && !s.publication_in_flight
            })
            .await;
            let pending = receipt_transactions(&h).await;
            assert_eq!(pending.len(), 1);
            let new = pending[0].hash();
            let TransactionLeaf::Spend(spend) = pending[0].transaction().leaf() else {
                panic!("monitor spend")
            };
            assert_ne!(old, new);
            assert_eq!(spend.nonce(), &2.into());
            assert_eq!(spend.ttl(), &4.into());
            assert_eq!(monitor.status().last_transaction, Some(new));
            assert_eq!(monitor.status().queued, 1);
            blocks(&h, 1, Kind::Micro).await;
            blocks(&h, 1, Kind::Key).await;
            receipt_observed(&monitor, &db).await;
            let status = monitor.status();
            assert_eq!(
                (
                    status.submitted,
                    status.publication_attempts,
                    status.confirmed
                ),
                (2, 2, 2)
            );
            assert_eq!(
                (status.queued, status.expired, status.outstanding_commands),
                (0, 0, 0)
            );
            assert!(!status.publishing && status.failure.is_none());
            assert_eq!(metric(&h, "publisher.post_tx.success"), 2.into());
            let tip = db.view().unwrap().status();
            assert!(db.view().unwrap().location(new).unwrap().is_some());
            assert!(within(running.shutdown()).await.unwrap().status().joined);
            assert!(monitor.status().publisher_joined && monitor.status().joined);
            drop((h, db));
            if persist {
                let (reopened, _) = prepared(&lab, true, ownership_config());
                let view = reopened.configured().chain().database().view().unwrap();
                assert_eq!(view.status(), tip);
                for hash in [old, new] {
                    assert!(view.location(hash).unwrap().is_some());
                    assert_eq!(view.transaction(hash).unwrap().unwrap().hash(), hash);
                }
            }
        }
    }
}

#[tokio::test]
async fn held_receipt_confirmation_is_reconciled_once_without_later_false_expiry() {
    for persist in [false, true] {
        for point in [
            PublicationPoint::BeforeReceipt,
            PublicationPoint::AfterReceipt,
            PublicationPoint::BeforeCompletion,
        ] {
            let lab = Lab::new();
            let (p, settings) = prepared_with_metrics(&lab, persist, ownership_config(), false);
            let db = p.configured().chain().database().clone();
            let running = p.launch(settings, || Ok(Default::default())).unwrap();
            let mut h = running.handle();
            ready(&mut h).await;
            let monitor = h.monitoring().unwrap();
            observed(&monitor, "initialized", |s| s.revision.is_some()).await;
            let mut held = monitor.publication_probe().hold_next(point);
            let client = monitor.clone();
            let caller = tokio::spawn(async move { client.single_transaction().await });
            within(held.entered()).await.unwrap();
            // This actual pool read is ordered after push and proves acceptance;
            // the barrier itself never manufactures a successful receipt.
            let transactions = receipt_transactions(&h).await;
            assert_eq!(transactions.len(), 1);
            let hash = transactions[0].hash();
            let encoded = transactions[0].encode();
            let TransactionLeaf::Spend(spend) = transactions[0].transaction().leaf() else {
                panic!("spend")
            };
            assert_eq!(spend.ttl(), &2.into());
            blocks(&h, 1, Kind::Key).await;
            blocks(&h, 1, Kind::Micro).await;
            blocks(&h, 1, Kind::Key).await;
            receipt_observed(&monitor, &db).await;
            let location = db.view().unwrap().location(hash).unwrap().unwrap();
            assert_eq!(
                db.view()
                    .unwrap()
                    .transaction(hash)
                    .unwrap()
                    .unwrap()
                    .encode(),
                encoded
            );
            assert!(db.view().unwrap().block(location).unwrap().is_some());
            assert!(!caller.is_finished());
            assert_eq!(
                (
                    monitor.status().submitted,
                    monitor.status().confirmed,
                    monitor.status().queued,
                    monitor.status().expired
                ),
                (0, 0, 0, 0)
            );
            held.release().unwrap();
            assert_eq!(within(caller).await.unwrap().unwrap(), hash);
            assert_eq!(
                (
                    monitor.status().submitted,
                    monitor.status().confirmed,
                    monitor.status().queued,
                    monitor.status().expired
                ),
                (1, 1, 0, 0)
            );
            assert_eq!(monitor.status().publication_attempts, 1);
            // Completed generation3 is strictly beyond the accepted TTL2. The
            // old late insertion would falsely expire here after a real confirmation.
            blocks(&h, 2, Kind::Key).await;
            receipt_observed(&monitor, &db).await;
            assert_eq!(
                (
                    monitor.status().confirmed,
                    monitor.status().expired,
                    monitor.status().queued
                ),
                (1, 0, 0)
            );
            assert!(within(running.shutdown()).await.unwrap().status().joined);
            assert!(monitor.status().publisher_joined && monitor.status().joined);
        }
    }
}

#[tokio::test]
async fn unrelated_confirmation_does_not_complete_a_signed_unadmitted_candidate() {
    let lab = Lab::new();
    let mut config = ownership_config();
    config["publisher"]["ttl"] = json!(5);
    let (p, settings) = prepared_with_metrics(&lab, false, config, false);
    let db = p.configured().chain().database().clone();
    let running = p.launch(settings, || Ok(Default::default())).unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    let monitor = h.monitoring().unwrap();
    observed(&monitor, "initialized", |s| s.revision.is_some()).await;
    let first = within(monitor.single_transaction()).await.unwrap();
    let mut held = monitor
        .publication_probe()
        .hold_next(PublicationPoint::SubmittingCore);
    let client = monitor.clone();
    let caller = tokio::spawn(async move { client.single_transaction().await });
    within(held.entered()).await.unwrap();
    // A signed second hash exists, but its push has not happened. The first
    // queue entry's confirmation must not be attributed to that candidate.
    let transactions = receipt_transactions(&h).await;
    assert_eq!(transactions.len(), 1);
    assert_eq!(transactions[0].hash(), first);
    blocks(&h, 1, Kind::Key).await;
    blocks(&h, 1, Kind::Micro).await;
    blocks(&h, 1, Kind::Key).await;
    receipt_observed(&monitor, &db).await;
    assert_eq!(
        (monitor.status().confirmed, monitor.status().queued),
        (1, 0)
    );
    assert_eq!(monitor.status().publication_attempts, 1);
    held.release().unwrap();
    let second = within(caller).await.unwrap().unwrap();
    assert_ne!(first, second);
    assert_eq!(
        (
            monitor.status().submitted,
            monitor.status().confirmed,
            monitor.status().queued
        ),
        (2, 1, 1)
    );
    assert_eq!(monitor.status().publication_attempts, 2);
    blocks(&h, 1, Kind::Micro).await;
    blocks(&h, 1, Kind::Key).await;
    receipt_observed(&monitor, &db).await;
    assert!(db.view().unwrap().location(second).unwrap().is_some());
    assert_eq!(
        (
            monitor.status().confirmed,
            monitor.status().expired,
            monitor.status().queued
        ),
        (2, 0, 0)
    );
    assert!(within(running.shutdown()).await.unwrap().status().joined);
}

#[tokio::test]
async fn observed_owned_confirmation_survives_gap_rollback_and_receipt_child_restart() {
    let lab = Lab::new();
    let (p, settings) = prepared_with_metrics(&lab, false, ownership_config(), false);
    let db = p.configured().chain().database().clone();
    let running = p.launch(settings, || Ok(Default::default())).unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    let monitor = h.monitoring().unwrap();
    observed(&monitor, "initialized", |s| s.revision.is_some()).await;
    let mut held = monitor
        .publication_probe()
        .hold_next(PublicationPoint::BeforeReceipt);
    let client = monitor.clone();
    let caller = tokio::spawn(async move { client.single_transaction().await });
    within(held.entered()).await.unwrap();
    let transactions = receipt_transactions(&h).await;
    assert_eq!(transactions.len(), 1);
    let hash = transactions[0].hash();
    blocks(&h, 1, Kind::Key).await;
    blocks(&h, 1, Kind::Micro).await;
    blocks(&h, 1, Kind::Key).await;
    receipt_observed(&monitor, &db).await;
    assert!(db.view().unwrap().location(hash).unwrap().is_some());
    assert_eq!(monitor.status().confirmed, 0); // acceptance completion still owned
    let before = monitor.status().revision.unwrap();
    let mut observing = monitor.observation_probe().hold_next();
    within(observing.entered()).await.unwrap();
    blocks(&h, 65, Kind::Key).await;
    let missing = db
        .view()
        .unwrap()
        .event(before + 1)
        .unwrap()
        .unwrap()
        .new_tip;
    db.rollback(
        ae_chain::repository::rollback::Target::Height(0),
        Default::default(),
    )
    .unwrap();
    let view = db.view().unwrap();
    let rolled = view.status().revision;
    assert!(rolled - before > 64);
    assert!(view.block(missing).unwrap().is_none());
    assert!(
        view.event(rolled)
            .unwrap()
            .unwrap()
            .removed
            .contains(&missing)
    );
    drop(view);
    let mut recovery = monitor.observation_probe().hold_next();
    observing.release().unwrap();
    within(recovery.entered()).await.unwrap();
    assert!(monitor.status().recovery_pending);
    assert_eq!(monitor.status().revision, Some(before));
    recovery.release().unwrap();
    receipt_observed(&monitor, &db).await;
    assert_eq!(monitor.status().rollback_recoveries, 1);
    assert_eq!(monitor.status().last_rollback_witness, Some(rolled));
    assert_eq!(monitor.status().skipped_observations, rolled - before);
    assert_eq!(monitor.status().confirmed, 0);
    // Already emitted confirmation effects are not retroactively undone by
    // rollback. The same owned Job also survives a real stable-phase unwind.
    monitor
        .publication_probe()
        .exit_next(PublicationPoint::BeforeReceipt);
    held.release().unwrap();
    assert_eq!(within(caller).await.unwrap().unwrap(), hash);
    assert_eq!(monitor.status().publisher_restarts, 1);
    assert_eq!(monitor.status().publication_attempts, 1);
    assert_eq!(
        (
            monitor.status().submitted,
            monitor.status().confirmed,
            monitor.status().expired,
            monitor.status().queued
        ),
        (1, 1, 0, 0)
    );
    assert_eq!(monitor.status().failure, None);
    assert!(within(running.shutdown()).await.unwrap().status().joined);
}

#[tokio::test]
async fn joined_shutdown_reconciles_confirmation_before_owned_completion_returns() {
    let lab = Lab::new();
    let (p, settings) = prepared_with_metrics(&lab, false, ownership_config(), false);
    let db = p.configured().chain().database().clone();
    let running = p.launch(settings, || Ok(Default::default())).unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    let monitor = h.monitoring().unwrap();
    observed(&monitor, "initialized", |s| s.revision.is_some()).await;
    let mut held = monitor
        .publication_probe()
        .hold_next(PublicationPoint::BeforeCompletion);
    let client = monitor.clone();
    let caller = tokio::spawn(async move { client.single_transaction().await });
    within(held.entered()).await.unwrap();
    let transactions = receipt_transactions(&h).await;
    assert_eq!(transactions.len(), 1);
    let hash = transactions[0].hash();
    blocks(&h, 1, Kind::Key).await;
    blocks(&h, 1, Kind::Micro).await;
    blocks(&h, 1, Kind::Key).await;
    receipt_observed(&monitor, &db).await;
    assert!(db.view().unwrap().location(hash).unwrap().is_some());
    let closing = tokio::spawn(running.shutdown());
    observed(&monitor, "actual monitor join started", |s| s.joining).await;
    assert!(!monitor.status().joined);
    held.release().unwrap();
    assert_eq!(within(caller).await.unwrap().unwrap(), hash);
    assert!(within(closing).await.unwrap().unwrap().status().joined);
    assert!(monitor.status().publisher_joined && monitor.status().joined);
    assert_eq!(
        (
            monitor.status().submitted,
            monitor.status().confirmed,
            monitor.status().expired,
            monitor.status().queued
        ),
        (1, 1, 0, 0)
    );
    assert_eq!(monitor.status().publication_attempts, 1);
}
