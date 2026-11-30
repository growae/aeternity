use super::*;
use crate::pool::tests::{Temp, config, database, database_mode, tx};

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

#[test]
fn admission_rebase_budget_is_bounded_and_caller_guard_conflicts_are_not_replayed() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    for memory in [false, true] {
        let temp = Temp::new();
        let db = database_mode(&temp, memory);
        let events = crate::pool::tests::metrics::Events::default();
        let _binding = events.bind(&db);
        let mut service = Service::start(db.clone(), NetworkProfile::mainnet(), config()).unwrap();
        let transaction = tx();
        let writer = db.clone();
        let attempts = Arc::new(AtomicUsize::new(0));
        let count = attempts.clone();
        service.before_submit_commit = Some(Box::new(move || {
            let attempt = count.fetch_add(1, Ordering::SeqCst);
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
        assert_eq!(
            service.push(transaction.clone(), policy::Event::Received, false),
            Err(Failure::Repository(Error::Conflict))
        );
        assert_eq!(attempts.load(Ordering::SeqCst), 5);
        assert_eq!(
            db.pool_view()
                .unwrap()
                .location(transaction.hash())
                .unwrap(),
            Location::Unknown
        );
        assert_eq!(service.inspection().active, 0);
        assert_eq!(
            events.take(),
            vec![(ae_chain::instrumentation::Counter::PoolPush, 1)]
        );
        service.before_submit_commit = None;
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
