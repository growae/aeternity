use super::*;
use ae_codec::headers::Header;
use ae_sync::chain::on_demand::control::Kind;
use monitor::Continuity;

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

fn durable_pending(
    database: &ae_storage::Database,
    hash: Hash256,
    expected: &SignedTransaction<Transaction>,
) {
    let stored = database.pool_view().unwrap();
    // An accepted unmined transaction belongs to the durable pool namespace;
    // the canonical chain-only transaction view must not manufacture it.
    assert!(stored.chain().transaction(hash).unwrap().is_none());
    assert_eq!(stored.chain().location(hash).unwrap(), None);
    let (location, signed) = stored
        .find_transaction(hash)
        .unwrap()
        .expect("durable pending transaction survives before runtime restoration");
    assert_eq!(location, ae_mempool::pool::Location::Pool);
    assert_eq!(signed.encode(), expected.encode());
    assert_eq!(stored.members(16).unwrap(), vec![hash]);
}

#[tokio::test]
async fn full_persistent_reopen_keeps_chain_and_pool_but_starts_fresh_monitor_state() {
    let lab = lab(true, true);
    let running = launch(&lab).await;
    let old_monitor = running.handle().monitoring().unwrap();
    assert_eq!(old_monitor.status().continuity, Continuity::Fresh);
    blocks(&running, 1, Kind::Key).await;
    observed(&running).await;
    let first = publish(&running, A, 1).await;
    let first_signed = transaction(&running, first, A, 1).await;
    assert_eq!(spend(&first_signed).ttl(), &3.into());
    // The first real transaction is in the still-open generation; its
    // generation confirmation has not been emitted before shutdown.
    blocks(&running, 1, Kind::Micro).await;
    observed(&running).await;
    let second = publish(&running, A, 2).await;
    let second_signed = transaction(&running, second, A, 2).await;
    assert_eq!(spend(&second_signed).ttl(), &3.into());
    let (tip, revision, record, identity) = {
        let storage = running.storage();
        let view = storage.database().view().unwrap();
        let tip = view.status().tip.unwrap();
        assert!(matches!(
            view.require_header(tip).unwrap(),
            ae_codec::headers::Header::Micro(_)
        ));
        assert_eq!(view.location(first).unwrap(), Some(tip));
        assert_eq!(
            view.transaction(first).unwrap().unwrap().encode(),
            first_signed.encode()
        );
        assert_eq!(view.location(second).unwrap(), None);
        (
            tip,
            view.status().revision,
            view.require_record(tip).unwrap().encode(),
            storage.identity().clone(),
        )
    };
    durable_pending(running.storage().database(), second, &second_signed);
    assert_eq!(old_monitor.status().revision, Some(revision));
    assert_eq!(
        (
            old_monitor.status().submitted,
            old_monitor.status().queued,
            old_monitor.status().confirmed
        ),
        (2, 2, 0)
    );
    let old_database = std::sync::Arc::downgrade(running.storage().database());
    stop(running).await;
    assert!(old_monitor.status().joined && old_monitor.status().publisher_joined);
    assert_eq!(old_monitor.status().queued, 2);
    drop(old_monitor);
    // No retained Storage, runtime handle, exit receipt or snapshot is reused.
    // This proves actual old database closure, not warm reload under a new owner.
    assert!(old_database.upgrade().is_none());
    assert!(lab.0.join("chain").exists());

    let reopened = stage(&lab).unwrap().open().unwrap();
    assert_eq!(reopened.storage().identity(), &identity);
    {
        let view = reopened.storage().database().view().unwrap();
        assert_eq!(view.status().tip, Some(tip));
        assert_eq!(view.status().revision, revision);
        assert_eq!(view.require_record(tip).unwrap().encode(), record);
        assert_eq!(view.location(first).unwrap(), Some(tip));
        assert_eq!(
            view.transaction(first).unwrap().unwrap().encode(),
            first_signed.encode()
        );
        assert!(view.transaction(second).unwrap().is_none());
        assert_eq!(view.location(second).unwrap(), None);
    }
    durable_pending(reopened.storage().database(), second, &second_signed);
    let mut current = reopened.launch().unwrap();
    within(current.start_http()).await.unwrap();
    observed(&current).await;
    let monitor = current.handle().monitoring().unwrap();
    let fresh = monitor.status();
    assert_eq!(fresh.continuity, Continuity::Fresh);
    assert_eq!(fresh.revision, Some(revision));
    assert_eq!(
        (
            fresh.submitted,
            fresh.confirmed,
            fresh.expired,
            fresh.queued,
            fresh.generations,
            fresh.publication_attempts
        ),
        (0, 0, 0, 0, 0, 0)
    );
    assert!(!fresh.publishing && !fresh.publication_in_flight && !fresh.recovery_pending);
    assert_eq!(fresh.observation, None);
    assert_eq!(fresh.last_transaction, None);
    assert_eq!(fresh.last_error, None);
    // Cold monitor state is volatile in the native implementation. The pool
    // is a separate persistent subsystem and retains its exact accepted bytes.
    let pending = within(pool(&current).peek(16, None, None).unwrap())
        .await
        .unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].hash(), second);
    assert_eq!(pending[0].encode(), second_signed.encode());
    drop(pending);

    let third = publish(&current, A, 3).await;
    let third_signed = transaction(&current, third, A, 3).await;
    assert_eq!(spend(&third_signed).ttl(), &3.into());
    assert_eq!(
        (monitor.status().submitted, monitor.status().queued),
        (1, 1)
    );
    // The cold producer has native leader=false state. A request to mine
    // microblocks first emits key 2 to establish leadership, closing the old
    // generation before it includes the two pending spends in a new micro.
    blocks(&current, 1, Kind::Micro).await;
    observed(&current).await;
    let new_micro = {
        let view = current.storage().database().view().unwrap();
        assert_eq!(view.require_header(tip).unwrap().common().height, 1);
        let top = view.status().tip.unwrap();
        let Header::Micro(micro) = view.require_header(top).unwrap() else {
            panic!("actual microblock after cold leadership transition")
        };
        assert_eq!(micro.common.height, 2);
        let key_hash = Hash256(micro.common.previous_key_hash);
        assert_eq!(micro.common.previous_hash, key_hash.0);
        let Header::Key(key) = view.require_header(key_hash).unwrap() else {
            panic!("implicit leadership key")
        };
        assert_eq!(key.common.height, 2);
        assert_eq!(key.common.previous_hash, tip.0);
        assert_eq!(view.location(first).unwrap(), Some(tip));
        assert_eq!(view.location(second).unwrap(), Some(top));
        assert_eq!(view.location(third).unwrap(), Some(top));
        top
    };
    // Closing generation 1 observes the old first hash, but it cannot confirm
    // a dropped cold queue entry. Only the new third hash is still queued.
    assert_eq!(
        (
            monitor.status().generations,
            monitor.status().confirmed,
            monitor.status().expired,
            monitor.status().queued
        ),
        (1, 0, 0, 1)
    );
    assert_eq!(metric_max(&current, "gen_stats.tx.monitoring"), 1.into());
    blocks(&current, 1, Kind::Key).await;
    observed(&current).await;
    {
        let view = current.storage().database().view().unwrap();
        let Header::Key(closing) = view.require_header(view.status().tip.unwrap()).unwrap() else {
            panic!("closing key 3")
        };
        assert_eq!(closing.common.height, 3);
        assert_eq!(closing.common.previous_hash, new_micro.0);
        assert_eq!(view.location(first).unwrap(), Some(tip));
        let second_block = view.location(second).unwrap().unwrap();
        assert_eq!(second_block, new_micro);
        assert_ne!(second_block, tip);
        assert_eq!(view.location(third).unwrap(), Some(second_block));
        for (hash, signed) in [
            (first, &first_signed),
            (second, &second_signed),
            (third, &third_signed),
        ] {
            assert_eq!(
                view.transaction(hash).unwrap().unwrap().encode(),
                signed.encode()
            );
        }
    }
    // Key 3 closes generation 2. These are two newly completed generations,
    // not replayed history or reconstructed historical/pool TTL queue entries.
    assert_eq!(
        (
            monitor.status().generations,
            monitor.status().submitted,
            monitor.status().confirmed,
            monitor.status().expired,
            monitor.status().queued
        ),
        (2, 1, 1, 0, 0)
    );
    assert_eq!(metric_max(&current, "gen_stats.tx.monitoring"), 2.into());
    blocks(&current, 3, Kind::Key).await;
    observed(&current).await;
    // Closing key 6 completes height 5, beyond all accepted TTL3 values.
    // Neither old hash is resurrected as a TTL entry or attributed to the
    // new publisher owner.
    assert_eq!(
        (
            monitor.status().generations,
            monitor.status().confirmed,
            monitor.status().expired,
            monitor.status().queued
        ),
        (5, 1, 0, 0)
    );
    let view = current.storage().database().view().unwrap();
    assert_eq!(
        view.require_header(view.status().tip.unwrap())
            .unwrap()
            .common()
            .height,
        6
    );
    drop(view);
    let reopened_database = std::sync::Arc::downgrade(current.storage().database());
    stop(current).await;
    assert!(monitor.status().joined && monitor.status().publisher_joined);
    drop(monitor);
    assert!(reopened_database.upgrade().is_none());
}
