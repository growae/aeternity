use super::*;
use ae_mempool::pool::accounts::{Limits, Strategy};
use ae_tx::{SignedTransaction, Spend, Transaction, TransactionLeaf};
use ae_types::{Id, IdTag};

fn transaction(
    owner: ae_types::AccountPublicKey,
    nonce: u64,
) -> Arc<SignedTransaction<Transaction>> {
    let mut tx = Spend::new(owner, Id::new(IdTag::Account, [9; 32])).unwrap();
    tx.set_nonce(nonce.into());
    tx.set_fee(1_000_000_000_000u64.into());
    Arc::new(SignedTransaction::new(
        Transaction::new(TransactionLeaf::Spend(tx)),
        vec![],
    ))
}

#[test]
fn predecessors_exclude_equal_and_future_nonces_and_bound_complete_retained_replies() {
    let temp = Temp::new();
    let db = database(&temp);
    let worker = spawn(db.clone());
    let client = worker.client();
    let signed = tx();
    let owner = signed.transaction().view().origin().unwrap();
    client
        .push(signed.clone(), Event::Created, false)
        .unwrap()
        .wait()
        .unwrap();
    client
        .candidate(1_000_000, BTreeSet::new(), Default::default())
        .unwrap()
        .wait()
        .unwrap();
    client.force_push(signed.clone()).unwrap().wait().unwrap();
    for nonce in [0, 2, 3, u64::MAX] {
        client
            .force_push(transaction(owner, nonce))
            .unwrap()
            .wait()
            .unwrap();
    }
    client
        .force_push(transaction(ae_types::AccountPublicKey([88; 32]), 0))
        .unwrap()
        .wait()
        .unwrap();
    let before = db.pool_view().unwrap().revision;
    let inspection = client.inspection().unwrap().wait().unwrap();
    for (bound, expected) in [
        (0, vec![]),
        (1, vec![0]),
        (2, vec![0, 1]),
        (3, vec![0, 1, 2]),
        (u64::MAX, vec![0, 1, 2, 3]),
    ] {
        let reply = client
            .pending_before(
                Some(owner),
                bound.into(),
                Limits {
                    items: expected.len(),
                    bytes: 4096,
                },
            )
            .unwrap()
            .wait()
            .unwrap();
        assert_eq!(
            reply
                .value
                .iter()
                .map(|t| t.transaction().view().nonce().to_u64().unwrap())
                .collect::<Vec<_>>(),
            expected
        );
        assert_eq!(client.account_query_usage().0, 1);
        drop(reply);
        assert_eq!(client.account_query_usage(), (0, 0));
    }
    let huge = ae_types::Unsigned::from_field_bytes(&[1; 32]).unwrap();
    let all = client
        .pending_before(Some(owner), huge, Limits::default())
        .unwrap()
        .wait()
        .unwrap();
    assert_eq!(all.value.len(), 5);
    // Undefined origin is its own nonce index, never a wildcard for all owners.
    assert!(
        client
            .pending_before(None, 3.into(), Limits::default())
            .unwrap()
            .wait()
            .unwrap()
            .value
            .is_empty()
    );
    for limits in [
        Limits {
            items: 2,
            bytes: 4096,
        },
        Limits { items: 3, bytes: 1 },
    ] {
        assert!(matches!(
            client
                .pending_before(Some(owner), 3.into(), limits)
                .unwrap()
                .wait(),
            Err(Error::Service(crate::pool::Failure::Policy(
                policy::Error::ResourceLimit
            )))
        ));
    }
    assert!(matches!(
        client.pending_before(Some(owner), 256.into(), Limits { items: 3, bytes: 1 }),
        Err(Error::RequestTooLarge)
    ));
    assert!(matches!(
        client.pending_before(
            Some(owner),
            3.into(),
            Limits {
                items: usize::MAX,
                bytes: 4096
            }
        ),
        Err(Error::RequestTooLarge)
    ));
    assert_eq!(db.pool_view().unwrap().revision, before);
    assert_eq!(client.inspection().unwrap().wait().unwrap(), inspection);
    worker.shutdown().unwrap();
    assert_eq!(client.account_query_usage().0, 1);
    drop(all);
    assert_eq!(client.account_query_usage(), (0, 0));
}

#[test]
fn complete_pending_is_fee_ordered_includes_visited_duplicates_and_never_reconciles() {
    let temp = Temp::new();
    let db = database(&temp);
    let worker = spawn(db.clone());
    let client = worker.client();
    let signed = tx();
    let owner = signed.transaction().view().origin().unwrap();
    client
        .push(signed.clone(), Event::Created, false)
        .unwrap()
        .wait()
        .unwrap();
    client
        .candidate(1_000_000, BTreeSet::new(), Default::default())
        .unwrap()
        .wait()
        .unwrap();
    client.force_push(signed.clone()).unwrap().wait().unwrap();
    let mut high = Spend::new(owner, Id::new(IdTag::Account, [9; 32])).unwrap();
    high.set_nonce(9.into());
    high.set_fee(1_000_000_000_000_000u64.into());
    let high = Arc::new(SignedTransaction::new(
        Transaction::new(TransactionLeaf::Spend(high)),
        vec![],
    ));
    client.force_push(high.clone()).unwrap().wait().unwrap();
    let before = db.pool_view().unwrap().revision;
    let inspection = client.inspection().unwrap().wait().unwrap();
    assert_eq!((inspection.active, inspection.visited), (2, 1));
    let list = client.pending(Limits::default()).unwrap().wait().unwrap();
    assert_eq!(
        list.value.iter().map(|t| t.hash()).collect::<Vec<_>>(),
        vec![high.hash(), signed.hash(), signed.hash()]
    );
    for limits in [
        Limits {
            items: 2,
            ..Default::default()
        },
        Limits {
            bytes: 1,
            ..Default::default()
        },
    ] {
        assert!(matches!(
            client.pending(limits).unwrap().wait(),
            Err(Error::Service(crate::pool::Failure::Policy(
                policy::Error::ResourceLimit
            )))
        ));
    }
    assert!(matches!(
        client.pending(Limits {
            items: usize::MAX,
            ..Default::default()
        }),
        Err(Error::RequestTooLarge)
    ));
    assert!(matches!(
        client.pending(Limits {
            bytes: usize::MAX,
            ..Default::default()
        }),
        Err(Error::RequestTooLarge)
    ));
    assert_eq!(db.pool_view().unwrap().revision, before);
    assert_eq!(client.inspection().unwrap().wait().unwrap(), inspection);
    drop(list);
    assert_eq!(client.account_query_usage(), (0, 0));
    worker.shutdown().unwrap();
}
#[test]
fn account_pool_queries_are_complete_ordered_and_read_only_across_both_tables() {
    let temp = Temp::new();
    let db = database(&temp);
    let worker = spawn(db.clone());
    let client = worker.client();
    let signed = tx();
    let owner = signed.transaction().view().origin().unwrap();
    client
        .push(signed.clone(), Event::Created, false)
        .unwrap()
        .wait()
        .unwrap();
    client
        .candidate(1_000_000, BTreeSet::new(), Default::default())
        .unwrap()
        .wait()
        .unwrap();
    assert_eq!(client.info().pool.visited, 1);
    for nonce in [5, 3, 0] {
        client
            .force_push(transaction(owner, nonce))
            .unwrap()
            .wait()
            .unwrap();
    }
    let revision = db.pool_view().unwrap().revision;
    let list = client
        .pending_account(owner, Limits::default())
        .unwrap()
        .wait()
        .unwrap();
    assert_eq!(
        list.value
            .iter()
            .map(|t| t.transaction().view().nonce().to_u64().unwrap())
            .collect::<Vec<_>>(),
        vec![0, 1, 3, 5]
    );
    assert_eq!(
        client
            .account_nonce(owner, 0.into(), Strategy::Max, Limits::default())
            .unwrap()
            .wait()
            .unwrap()
            .value,
        6.into()
    );
    assert_eq!(
        client
            .account_nonce(owner, 0.into(), Strategy::Continuity, Limits::default())
            .unwrap()
            .wait()
            .unwrap()
            .value,
        2.into()
    );
    assert_eq!(db.pool_view().unwrap().revision, revision);
    for limits in [
        Limits {
            items: 3,
            ..Default::default()
        },
        Limits {
            bytes: 1,
            ..Default::default()
        },
    ] {
        assert!(matches!(
            client.pending_account(owner, limits).unwrap().wait(),
            Err(Error::Service(crate::pool::Failure::Policy(
                policy::Error::ResourceLimit
            )))
        ));
    }
    assert!(matches!(
        client
            .account_nonce(
                owner,
                0.into(),
                Strategy::Continuity,
                Limits {
                    items: 3,
                    ..Default::default()
                }
            )
            .unwrap()
            .wait(),
        Err(Error::Service(crate::pool::Failure::Policy(
            policy::Error::ResourceLimit
        )))
    ));
    drop(list);
    assert_eq!(client.account_query_usage(), (0, 0));
    worker.shutdown().unwrap();
}

#[test]
fn account_response_credits_survive_receipt_retirement_and_bound_queued_or_abandoned_work() {
    let temp = Temp::new();
    let db = database(&temp);
    let worker = Worker::spawn(
        db.clone(),
        NetworkProfile::mainnet(),
        config(),
        Settings {
            requests: 2,
            ..settings()
        },
    )
    .unwrap();
    let client = worker.client();
    until(&client, |i| i.background_runs > 0 && !i.in_flight);
    let owner = tx().transaction().view().origin().unwrap();
    let one = client
        .pending_account(owner, Limits::default())
        .unwrap()
        .wait()
        .unwrap();
    let two = client
        .pending_account(owner, Limits::default())
        .unwrap()
        .wait()
        .unwrap();
    assert_eq!(client.account_query_usage().0, 2);
    assert!(matches!(
        client.pending_account(owner, Limits::default()),
        Err(Error::Saturated)
    ));
    drop(two);
    assert_eq!(client.account_query_usage().0, 1);
    let (release, gated) = gate(&client);
    let pending = client.pending_account(owner, Limits::default()).unwrap();
    assert!(matches!(
        pending.wait_timeout(Duration::from_millis(1)),
        Err(Error::Timeout)
    ));
    drop(pending);
    assert_eq!(client.account_query_usage().0, 2);
    let done = client.info().completed;
    release.send(()).unwrap();
    gated.wait().unwrap();
    until(&client, |i| i.completed >= done + 2);
    // The abandoned ticket eventually releases its reply and reservation.
    for _ in 0..100 {
        if client.account_query_usage().0 == 1 {
            break;
        }
        std::thread::yield_now();
    }
    assert_eq!(client.account_query_usage().0, 1);
    worker.shutdown().unwrap();
    assert_eq!(client.account_query_usage().0, 1);
    assert!(matches!(
        client.pending_account(owner, Limits::default()),
        Err(Error::Stopped)
    ));
    let replacement = spawn(db);
    let current = replacement.client();
    assert!(!client.same_worker(&current));
    assert_eq!(current.account_query_usage(), (0, 0));
    let next = current
        .pending_account(owner, Limits::default())
        .unwrap()
        .wait()
        .unwrap();
    assert_eq!(current.account_query_usage().0, 1);
    drop(one);
    assert_eq!(client.account_query_usage(), (0, 0));
    assert_eq!(current.account_query_usage().0, 1);
    drop(next);
    replacement.shutdown().unwrap();
}

#[test]
fn complete_pool_response_credits_survive_retirement_and_abandoned_work() {
    let temp = Temp::new();
    let db = database(&temp);
    let worker = Worker::spawn(
        db.clone(),
        NetworkProfile::mainnet(),
        config(),
        Settings {
            requests: 2,
            ..settings()
        },
    )
    .unwrap();
    let client = worker.client();
    until(&client, |i| i.background_runs > 0 && !i.in_flight);
    let one = client.pending(Limits::default()).unwrap().wait().unwrap();
    let two = client.pending(Limits::default()).unwrap().wait().unwrap();
    assert_eq!(client.account_query_usage().0, 2);
    assert!(matches!(
        client.pending(Limits::default()),
        Err(Error::Saturated)
    ));
    drop(two);
    assert_eq!(client.account_query_usage().0, 1);
    let (release, gated) = gate(&client);
    let pending = client.pending(Limits::default()).unwrap();
    assert!(matches!(
        pending.wait_timeout(Duration::from_millis(1)),
        Err(Error::Timeout)
    ));
    drop(pending);
    assert_eq!(client.account_query_usage().0, 2);
    let done = client.info().completed;
    release.send(()).unwrap();
    gated.wait().unwrap();
    until(&client, |i| i.completed >= done + 2);
    // The abandoned ticket eventually releases its reply and reservation.
    for _ in 0..100 {
        if client.account_query_usage().0 == 1 {
            break;
        }
        std::thread::yield_now();
    }
    assert_eq!(client.account_query_usage().0, 1);
    worker.shutdown().unwrap();
    assert_eq!(client.account_query_usage().0, 1);
    assert!(matches!(
        client.pending(Limits::default()),
        Err(Error::Stopped)
    ));
    let replacement = spawn(db);
    let current = replacement.client();
    assert!(!client.same_worker(&current));
    assert_eq!(current.account_query_usage(), (0, 0));
    let next = current.pending(Limits::default()).unwrap().wait().unwrap();
    assert_eq!(current.account_query_usage().0, 1);
    drop(one);
    assert_eq!(client.account_query_usage(), (0, 0));
    assert_eq!(current.account_query_usage().0, 1);
    drop(next);
    replacement.shutdown().unwrap();
}

#[test]
fn pending_snapshot_grows_one_lease_and_drops_abandoned_or_saturated_reads() {
    let owner = ae_types::AccountPublicKey([1; 32]);
    let make = |nonce: u64| {
        let mut spend = Spend::new(owner, Id::new(IdTag::Account, [9; 32])).unwrap();
        spend.set_nonce(nonce.into());
        spend.set_fee(1_000_000_000_000u64.into());
        spend.set_payload(vec![b'Q'; 4 << 20]);
        Arc::new(SignedTransaction::new(
            Transaction::new(TransactionLeaf::Spend(spend)),
            vec![],
        ))
    };
    let rows = [make(1), make(2)];
    let floor = BASE_WEIGHT + Limits::default().bytes;
    let exact = BASE_WEIGHT
        + rows
            .iter()
            .map(|tx| {
                ae_tx::storage::encode(tx, Default::default())
                    .unwrap()
                    .len()
                    + std::mem::size_of::<Arc<SignedTransaction<Transaction>>>()
            })
            .sum::<usize>();
    assert!(exact > floor);
    let temp = Temp::new();
    let db = database(&temp);
    let worker = Worker::spawn(
        db.clone(),
        NetworkProfile::mainnet(),
        config(),
        Settings {
            single_request_bytes: exact,
            request_bytes: exact * 2 - 1,
            ..settings()
        },
    )
    .unwrap();
    let client = worker.client();
    for row in rows {
        client.force_push(row).unwrap().wait().unwrap();
    }
    let revision = db.pool_view().unwrap().revision;
    // A caller requesting the generic fixed-size read still gets its limit.
    assert!(matches!(
        client.pending(Limits::default()).unwrap().wait(),
        Err(Error::Service(crate::pool::Failure::Policy(
            policy::Error::ResourceLimit
        )))
    ));
    for view in [None, Some(owner)] {
        let held = client.pending_snapshot(view).unwrap().wait().unwrap();
        assert_eq!(held.value.len(), 2);
        assert_eq!(client.account_query_usage(), (1, exact));
        // Initial admission fits. Growing a second page misses by one byte.
        assert!(matches!(
            client.pending_snapshot(view).unwrap().wait(),
            Err(Error::Service(crate::pool::Failure::Policy(
                policy::Error::ResourceLimit
            )))
        ));
        assert_eq!(client.account_query_usage(), (1, exact));
        drop(held);
        let (release, gated) = gate(&client);
        let pending = client.pending_snapshot(view).unwrap();
        assert_eq!(client.account_query_usage(), (1, floor));
        assert!(matches!(
            pending.wait_timeout(Duration::ZERO),
            Err(Error::Timeout)
        ));
        drop(pending);
        assert_eq!(client.account_query_usage(), (1, floor));
        release.send(()).unwrap();
        gated.wait().unwrap();
        // A barrier after the accepted read observes its abandoned reply released.
        client.inspection().unwrap().wait().unwrap();
        assert_eq!(client.account_query_usage(), (0, 0));
    }
    assert_eq!(db.pool_view().unwrap().revision, revision);
    worker.shutdown().unwrap();
}
