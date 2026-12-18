use super::*;
use crate::pool::tests::{Temp, config, database, database_mode, tx};
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn admission_rebases_after_a_chain_commit_without_losing_the_transaction_or_double_counting() {
    for (memory, event) in [false, true].into_iter().flat_map(|memory| {
        [
            Some(policy::Event::Created),
            Some(policy::Event::Received),
            None,
        ]
        .map(|event| (memory, event))
    }) {
        let temp = Temp::new();
        let db = database_mode(&temp, memory);
        let events = crate::pool::tests::metrics::Events::default();
        let _binding = events.bind(&db);
        let mut service = Service::start(db.clone(), NetworkProfile::mainnet(), config()).unwrap();
        let transaction = tx();
        let hash = transaction.hash();
        let update = crate::pool::tests::prepare(&db, &crate::pool::tests::blocks()[0]);
        let mut commit = Some((db.clone(), update));
        service.before_submit_commit = Some(Box::new(move || {
            let Some((writer, update)) = commit.take() else {
                return;
            };
            assert_eq!(
                writer.pool_view().unwrap().location(hash).unwrap(),
                Location::Unknown
            );
            std::thread::spawn(move || writer.commit(update).unwrap())
                .join()
                .unwrap();
        }));
        let result = match event {
            Some(event) => service.push(transaction.clone(), event, false),
            None => service.force_push(transaction.clone()),
        };
        let admitted = result.expect("an uncommitted revision conflict must rebase admission");
        assert!(matches!(
            admitted.outcome,
            policy::PushOutcome::Accepted { inserted: true, .. }
        ));
        assert_eq!(admitted.chain, db.view().unwrap().status());
        assert_eq!(
            db.pool_view().unwrap().location(hash).unwrap(),
            Location::Pool
        );
        assert_eq!(
            events.take(),
            vec![(ae_chain::instrumentation::Counter::PoolPush, 1)]
        );
        assert_eq!(
            service.peek(1, None, None).unwrap(),
            vec![transaction.clone()]
        );
        drop(service);
        let mut reopened = Service::start(db.clone(), NetworkProfile::mainnet(), config()).unwrap();
        assert_eq!(reopened.peek(1, None, None).unwrap(), vec![transaction]);
        db.view().unwrap().verify_tip().unwrap();
    }
}

fn churn_chain_before_admission_commit(
    service: &mut Service,
    db: &Arc<Database>,
) -> (Arc<AtomicUsize>, Arc<AtomicUsize>) {
    let writer = db.clone();
    let attempts = Arc::new(AtomicUsize::new(0));
    let serialized = Arc::new(AtomicUsize::new(0));
    let (count, held) = (attempts.clone(), serialized.clone());
    service.before_submit_commit = Some(Box::new(move || {
        let attempt = count.fetch_add(1, Ordering::SeqCst);
        match writer.writer.try_lock() {
            Ok(guard) => drop(guard),
            Err(std::sync::TryLockError::WouldBlock) => {
                assert_eq!(attempt, 4);
                held.fetch_add(1, Ordering::SeqCst);
                return;
            }
            Err(error) => panic!("writer lock poisoned: {error}"),
        }
        if attempt.is_multiple_of(2) {
            writer
                .commit(crate::pool::tests::prepare(
                    &writer,
                    &crate::pool::tests::blocks()[0],
                ))
                .unwrap();
        } else {
            writer
                .rollback(repo::rollback::Target::Height(0), Default::default())
                .unwrap();
        }
    }));
    (attempts, serialized)
}

#[test]
fn admission_finishes_under_continuous_chain_changes_without_repeating_the_cache_check() {
    struct Source {
        db: std::sync::Weak<Database>,
        policy: Arc<policy::Config>,
    }
    impl ConfigurationSource for Source {
        fn read(&self) -> Result<Arc<policy::Config>, ConfigurationError> {
            let db = self.db.upgrade().unwrap();
            let _guard = db
                .writer
                .try_lock()
                .expect("configuration must run outside the writer lease");
            Ok(self.policy.clone())
        }
        fn set_miner_gas_price(&self, _: ae_types::Unsigned) -> Result<u64, ConfigurationError> {
            Err(ConfigurationError::Invalid)
        }
    }
    for (memory, event) in [false, true].into_iter().flat_map(|memory| {
        [
            Some(policy::Event::Created),
            Some(policy::Event::Received),
            None,
        ]
        .map(|event| (memory, event))
    }) {
        let temp = Temp::new();
        let db = database_mode(&temp, memory);
        db.bind_pool_configuration(Arc::new(Source {
            db: Arc::downgrade(&db),
            policy: Arc::new(config().policy),
        }))
        .unwrap();
        let events = crate::pool::tests::metrics::Events::default();
        let _binding = events.bind(&db);
        let mut service = Service::start(db.clone(), NetworkProfile::mainnet(), config()).unwrap();
        let transaction = tx();
        let (attempts, serialized) = churn_chain_before_admission_commit(&mut service, &db);
        let result = match event {
            Some(event) => service.push(transaction.clone(), event, false),
            None => service.force_push(transaction.clone()),
        };
        let admitted = result.expect("valid admission must finish despite repeated chain changes");
        assert!(matches!(
            admitted.outcome,
            policy::PushOutcome::Accepted { inserted: true, .. }
        ));
        assert_eq!(attempts.load(Ordering::SeqCst), 5);
        assert_eq!(serialized.load(Ordering::SeqCst), 1);
        assert_eq!(admitted.chain, db.view().unwrap().status());
        assert_eq!(
            db.pool_view()
                .unwrap()
                .location(transaction.hash())
                .unwrap(),
            Location::Pool
        );
        assert_eq!(
            events.take(),
            vec![(ae_chain::instrumentation::Counter::PoolPush, 1)]
        );
        assert_eq!(
            service.peek(1, None, None).unwrap(),
            vec![transaction.clone()]
        );
        drop(service);
        let mut reopened = Service::start(db.clone(), NetworkProfile::mainnet(), config()).unwrap();
        assert_eq!(reopened.peek(1, None, None).unwrap(), vec![transaction]);
        db.view().unwrap().verify_tip().unwrap();
    }
}

#[test]
fn admission_guard_conflicts_are_not_replayed_after_optimistic_or_serialized_planning() {
    for (memory, churn) in [false, true]
        .into_iter()
        .flat_map(|memory| [false, true].map(|churn| (memory, churn)))
    {
        let temp = Temp::new();
        let db = database_mode(&temp, memory);
        let events = crate::pool::tests::metrics::Events::default();
        let _binding = events.bind(&db);
        let mut service = Service::start(db.clone(), NetworkProfile::mainnet(), config()).unwrap();
        let transaction = tx();
        let counts = churn.then(|| churn_chain_before_admission_commit(&mut service, &db));
        let mut calls = 0;
        assert_eq!(
            service.submit(
                transaction.clone(),
                Some((policy::Event::Created, false)),
                || {
                    calls += 1;
                    Err(Error::Conflict)
                }
            ),
            Err(Failure::Repository(Error::Conflict))
        );
        assert_eq!(calls, 1);
        if let Some((attempts, serialized)) = counts {
            assert_eq!(attempts.load(Ordering::SeqCst), 5);
            assert_eq!(serialized.load(Ordering::SeqCst), 1);
        }
        service.before_submit_commit = None;
        assert_eq!(
            db.pool_view()
                .unwrap()
                .location(transaction.hash())
                .unwrap(),
            Location::Unknown
        );
        assert_eq!(
            events.take(),
            vec![(ae_chain::instrumentation::Counter::PoolPush, 1)]
        );
        service
            .push(transaction.clone(), policy::Event::Created, false)
            .unwrap();
        assert_eq!(service.peek(1, None, None).unwrap(), vec![transaction]);
        assert_eq!(
            events.take(),
            vec![(ae_chain::instrumentation::Counter::PoolPush, 1)]
        );
    }
}

#[test]
fn admission_rebase_rechecks_canonical_inclusion_before_publishing_membership() {
    for memory in [false, true] {
        let temp = Temp::new();
        let db = database_mode(&temp, memory);
        let events = crate::pool::tests::metrics::Events::default();
        let _binding = events.bind(&db);
        let mut service = Service::start(db.clone(), NetworkProfile::mainnet(), config()).unwrap();
        let transaction = tx();
        let writer = db.clone();
        let mut first = true;
        service.before_submit_commit = Some(Box::new(move || {
            assert!(
                first,
                "the now-included transaction must fail its next policy check"
            );
            first = false;
            for block in &crate::pool::tests::blocks()[..2] {
                writer
                    .commit(crate::pool::tests::prepare(&writer, block))
                    .unwrap();
            }
        }));
        assert_eq!(
            service.push(transaction.clone(), policy::Event::Received, false),
            Err(Failure::Policy(policy::Error::AlreadyAccepted))
        );
        assert!(matches!(
            db.pool_view()
                .unwrap()
                .location(transaction.hash())
                .unwrap(),
            Location::Block(_)
        ));
        assert!(service.peek(1, None, None).unwrap().is_empty());
        assert_eq!(
            events.take(),
            vec![(ae_chain::instrumentation::Counter::PoolPush, 1)]
        );
        db.view().unwrap().verify_tip().unwrap();
    }
}

#[test]
fn failure_dispatch_uses_original_transaction_type_names() {
    let data: serde_json::Value = serde_json::from_str(include_str!(
        "../../../ae-mempool/tests/fixtures/erlang_pool.json"
    ))
    .unwrap();
    let mut kinds = BTreeSet::new();
    for row in data["keys"].as_array().unwrap() {
        let tx = Signed::decode(&hex::decode(row["tx"].as_str().unwrap()).unwrap()).unwrap();
        let name = kind_name(tx.transaction().view().kind());
        kinds.insert(name);
        assert_eq!(name, row["kind"].as_str().unwrap());
    }
    assert_eq!(kinds.len(), 27);
}

#[test]
fn admission_faults_do_not_publish_memory_and_ambiguous_writes_require_recovery() {
    let temp = Temp::new();
    let db = database(&temp);
    let events = crate::pool::tests::metrics::Events::default();
    let _binding = events.bind(&db);
    let mut service = Service::start(db.clone(), NetworkProfile::mainnet(), config()).unwrap();
    let t = tx();
    let before = service.inspection();
    for backend in [false, true] {
        for fail_at in 0..4 {
            let mut call = 0;
            let error = if backend {
                Error::Backend("injected pool WAL failure".into())
            } else {
                Error::ResourceLimit
            };
            let result = service.submit(t.clone(), Some((policy::Event::Created, false)), || {
                let now = call;
                call += 1;
                if now == fail_at {
                    Err(error.clone())
                } else {
                    Ok(())
                }
            });
            assert_eq!(result, Err(Failure::Repository(error)));
            assert_eq!(
                events.take(),
                vec![(ae_chain::instrumentation::Counter::PoolPush, 1)]
            );
            assert_eq!(service.inspection(), before);
            assert_eq!(
                db.pool_view().unwrap().location(t.hash()).unwrap(),
                Location::Unknown
            );
            if backend {
                assert_eq!(service.refresh(), Err(Failure::RestartRequired));
                service.recover(config()).unwrap();
            } else {
                service.refresh().unwrap();
            }
        }
    }
    // Model a durable write whose acknowledgement never reached the owner.
    let stored = db.pool_view().unwrap();
    let mut writes = repo::Writes::new();
    stored.retain(&t, &mut writes).unwrap();
    db.commit_pool(&stored, writes, usize::MAX, || Ok(()))
        .unwrap();
    assert_eq!(service.refresh(), Err(Failure::RestartRequired));
    service.recover(config()).unwrap();
    assert_eq!(service.peek(1, None, None).unwrap(), vec![t]);
    assert!(events.take().is_empty());
}

#[test]
fn forced_admission_is_counted_before_storage_reads_and_normal_admission_is_not() {
    use ae_chain::instrumentation::Counter;
    let temp = Temp::new();
    let db = database(&temp);
    let events = crate::pool::tests::metrics::Events::default();
    let _binding = events.bind(&db);
    let mut service = Service::start(db, NetworkProfile::mainnet(), config()).unwrap();
    service.uncertain = true;
    assert_eq!(
        service.push(tx(), policy::Event::Created, false),
        Err(Failure::RestartRequired)
    );
    assert!(events.take().is_empty());
    assert_eq!(service.force_push(tx()), Err(Failure::RestartRequired));
    assert_eq!(events.take(), vec![(Counter::PoolPush, 1)]);
}

#[test]
fn prepared_received_keeps_caller_ttl_and_reentry_across_bounded_commit_rebases() {
    use ae_chain::instrumentation::Counter;
    for memory in [false, true] {
        let temp = Temp::new();
        let db = database_mode(&temp, memory);
        let events = crate::pool::tests::metrics::Events::default();
        let _binding = events.bind(&db);
        let network = NetworkProfile::mainnet();
        let mut service = Service::start(db.clone(), network.clone(), config()).unwrap();
        let transaction = tx();
        let first =
            Service::prepare_received(&db, &network, &config(), transaction.clone()).unwrap();
        let duplicate =
            Service::prepare_received(&db, &network, &config(), transaction.clone()).unwrap();
        assert_eq!(
            events.take(),
            vec![(Counter::PoolPush, 1), (Counter::PoolPush, 1)]
        );
        let mut changed = config();
        changed.policy.tx_ttl = 1.into();
        changed.policy.minimum_miner_gas_price = u64::MAX.into();
        service
            .reconfigure(changed.policy.clone(), changed.failures.clone())
            .unwrap();
        service.sync_target(100).unwrap();
        let first = service.submit_prepared(first).unwrap();
        assert!(matches!(
            first.outcome,
            policy::PushOutcome::Accepted {
                inserted: true,
                event: policy::Event::Received,
                ..
            }
        ));
        assert_eq!(
            service.inspect(transaction.hash()).unwrap().expires,
            120.into()
        );
        assert!(matches!(
            service.submit_prepared(duplicate).unwrap().outcome,
            policy::PushOutcome::Accepted {
                inserted: false,
                ..
            }
        ));
        assert_eq!(
            service.inspect(transaction.hash()).unwrap().expires,
            120.into()
        );
        assert!(
            events.take().is_empty(),
            "commit retries do not repeat caller observations"
        );
        service.delete(transaction.hash()).unwrap();
        let mut reentry = config();
        reentry.policy.allow_reentry = true;
        reentry.policy.tx_ttl = 7.into();
        let captured =
            Service::prepare_received(&db, &network, &reentry, transaction.clone()).unwrap();
        assert_eq!(events.take(), vec![(Counter::PoolPush, 1)]);
        // Current policy forbids reentry and the changed miner price. Neither
        // is another caller check once the original admission has succeeded.
        let (attempts, serialized) = churn_chain_before_admission_commit(&mut service, &db);
        service.submit_prepared(captured).unwrap();
        assert_eq!(attempts.load(Ordering::SeqCst), 5);
        assert_eq!(serialized.load(Ordering::SeqCst), 1);
        service.before_submit_commit = None;
        // The existing rollback reconciliation restores the server at height0;
        // residency is still the caller's7, not its current configured1.
        assert_eq!(service.inspection().gc_height, 0);
        assert_eq!(
            service.inspect(transaction.hash()).unwrap().expires,
            7.into()
        );
        assert!(events.take().is_empty());
        assert_eq!(
            db.pool_view().unwrap().members(2).unwrap(),
            vec![transaction.hash()]
        );
        drop(service);
        let mut reopened = Service::start(db.clone(), network, config()).unwrap();
        assert_eq!(reopened.peek(2, None, None).unwrap(), vec![transaction]);
        db.view().unwrap().verify_tip().unwrap();
    }
}

#[test]
fn prepared_received_keeps_canonical_records_and_rechecks_only_server_capacity() {
    let temp = Temp::new();
    let db = database(&temp);
    let network = NetworkProfile::mainnet();
    let mut service = Service::start(db.clone(), network.clone(), config()).unwrap();
    let transaction = tx();
    let captured =
        Service::prepare_received(&db, &network, &config(), transaction.clone()).unwrap();
    for block in crate::pool::tests::blocks().iter().take(2) {
        db.commit(crate::pool::tests::prepare(&db, block)).unwrap();
    }
    let before = db
        .pool_view()
        .unwrap()
        .transaction(transaction.hash())
        .unwrap();
    assert!(matches!(
        service.submit_prepared(captured).unwrap().outcome,
        policy::PushOutcome::Accepted { inserted: true, .. }
    ));
    assert!(matches!(
        db.pool_view()
            .unwrap()
            .location(transaction.hash())
            .unwrap(),
        Location::Block(_)
    ));
    assert_eq!(
        db.pool_view()
            .unwrap()
            .transaction(transaction.hash())
            .unwrap(),
        before
    );
    assert!(db.pool_view().unwrap().members(2).unwrap().is_empty());
    db.view().unwrap().verify_tip().unwrap();
    drop(service);
    let temp = Temp::new();
    let db = database(&temp);
    let mut service = Service::start(db.clone(), network.clone(), config()).unwrap();
    let captured =
        Service::prepare_received(&db, &network, &config(), transaction.clone()).unwrap();
    let mut bounded = config();
    bounded.limits.entries = 0;
    service.recover(bounded).unwrap();
    assert_eq!(
        service.submit_prepared(captured),
        Err(Failure::Policy(policy::Error::ResourceLimit))
    );
    assert_eq!(
        db.pool_view()
            .unwrap()
            .location(transaction.hash())
            .unwrap(),
        Location::Unknown
    );
}

#[test]
fn retained_microblocks_prevent_readmission_without_restoring_pool_membership() {
    use crate::pool::tests::{blocks, prepare};
    for memory in [false, true] {
        let directory = Temp::new();
        let db = database_mode(&directory, memory);
        let network = NetworkProfile::mainnet();
        let transaction = tx();
        let hash = transaction.hash();
        let chain = blocks();
        for block in &chain[..3] {
            db.commit(prepare(&db, block)).unwrap();
        }
        let height = chain[0].header().common().height;
        db.rollback(repo::rollback::Target::Height(height), Default::default())
            .unwrap();
        let mut service = Service::start(db.clone(), network.clone(), config()).unwrap();
        let before = db.pool_view().unwrap();
        assert_eq!(before.location(hash).unwrap(), Location::Deleted);
        assert_eq!(before.chain().location(hash).unwrap(), None);
        assert!(matches!(
            Service::prepare_received(&db, &network, &config(), transaction.clone()),
            Err(Failure::Policy(policy::Error::AlreadyAccepted))
        ));
        for event in [policy::Event::Created, policy::Event::Received] {
            assert_eq!(
                service.push(transaction.clone(), event, false),
                Err(Failure::Policy(policy::Error::AlreadyAccepted))
            );
        }
        assert!(matches!(
            service.inspect(hash),
            Err(Failure::Policy(policy::Error::AlreadyAccepted))
        ));
        assert_eq!(
            service.delete(hash),
            Err(Failure::Policy(policy::Error::AlreadyAccepted))
        );
        assert!(service.peek(10, None, None).unwrap().is_empty());
        let after = db.pool_view().unwrap();
        assert_eq!(after.chain().status(), before.chain().status());
        assert_eq!(after.members(1).unwrap(), Vec::<Hash256>::new());
        assert_eq!(after.revision(), before.revision());
    }
}

#[test]
fn retained_location_keeps_forced_and_prechecked_submissions_out_of_durable_membership() {
    use crate::pool::tests::{blocks, prepare};
    for (forced, remove) in [(false, false), (true, false), (false, true), (true, true)] {
        let directory = Temp::new();
        let db = database(&directory);
        let network = NetworkProfile::mainnet();
        let transaction = tx();
        let hash = transaction.hash();
        let mut service = Service::start(db.clone(), network.clone(), config()).unwrap();
        let captured =
            Service::prepare_received(&db, &network, &config(), transaction.clone()).unwrap();
        let chain = blocks();
        for block in &chain[..2] {
            db.commit(prepare(&db, block)).unwrap();
        }
        db.rollback(
            repo::rollback::Target::Height(chain[0].header().common().height),
            Default::default(),
        )
        .unwrap();
        // The server runs an already accepted command. The original add_tx
        // still refuses to persist a member if the location was retained.
        let result = if forced {
            service.force_push(transaction.clone())
        } else {
            service.submit_prepared(captured)
        };
        assert!(matches!(
            result.unwrap().outcome,
            policy::PushOutcome::Accepted { inserted: true, .. }
        ));
        assert_eq!(
            service.peek(2, None, None).unwrap(),
            vec![transaction.clone()]
        );
        let view = db.pool_view().unwrap();
        assert!(view.members(1).unwrap().is_empty());
        assert_eq!(
            view.client_location(hash).unwrap(),
            Location::Block(chain[1].hash().unwrap())
        );
        assert!(!matches!(view.location(hash).unwrap(), Location::Block(_)));
        assert_eq!(
            view.find_transaction(hash).unwrap(),
            Some((
                Location::Block(chain[1].hash().unwrap()),
                (*transaction).clone()
            ))
        );
        assert_eq!(
            service.inspect_bounded(hash, 0),
            Err(Failure::Policy(policy::Error::AlreadyAccepted))
        );
        if remove {
            db.rollback(
                repo::rollback::Target::Key(chain[0].hash().unwrap()),
                Default::default(),
            )
            .unwrap();
            assert_eq!(
                db.pool_view().unwrap().find_transaction(hash).unwrap(),
                None
            );
            assert!(!matches!(
                db.pool_view().unwrap().client_location(hash).unwrap(),
                Location::Block(_)
            ));
            for limit in [0, usize::MAX] {
                assert_eq!(
                    service.inspect_bounded(hash, limit),
                    Err(Failure::Policy(policy::Error::NotFound))
                );
            }
            assert_eq!(
                service.delete(hash),
                Err(Failure::Policy(policy::Error::NotFound))
            );
            assert_eq!(
                service.peek(2, None, None).unwrap(),
                vec![transaction.clone()]
            );
            assert!(db.pool_view().unwrap().members(1).unwrap().is_empty());
        }
        drop(service);
        let mut restarted = Service::start(db.clone(), network, config()).unwrap();
        assert!(restarted.peek(2, None, None).unwrap().is_empty());
    }
}
