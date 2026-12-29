use super::*;

#[tokio::test]
async fn recent_gas_cache_outlives_a_joined_importer_and_preserves_negative_results() {
    use crate::chain::query::gas_prices::{Cache, Data, QueryError};
    use ae_chain::gas_prices as gas;
    let (_temp, first) = setup(Default::default());
    let network = NetworkProfile::mainnet();
    let blocks = fixtures::blocks(&network);
    for block in &blocks[..2] {
        first
            .import_block(block.encode().unwrap(), NOW)
            .unwrap()
            .wait()
            .await
            .unwrap();
    }
    let Block::Micro(micro) = &blocks[1] else {
        panic!("fixture micro")
    };
    let hash = blocks[1].hash().unwrap();
    let time = i128::from(micro.header.time);
    let positive = Arc::new(Cache::new(Default::default()).unwrap());
    let negative = Arc::new(Cache::new(Default::default()).unwrap());
    let expected = first
        .recent_gas_prices(positive.clone(), time, 6_000_000.into(), 0, |r| r)
        .unwrap()
        .wait()
        .await
        .unwrap()
        .unwrap();
    let value = positive
        .get_or_fill(hash, || Ok(()), |_| panic!("expected warm cache"))
        .unwrap();
    assert!(matches!(value.data(), Data::Observed(_)));
    // Model the native negative_recovered case: a previous missing-record
    // result remains cached even though the block and its state now exist.
    let missing = negative
        .get_or_fill(hash, || Ok(()), |_| Err(gas::Error::MissingState(hash)))
        .unwrap();
    assert!(matches!(missing.data(), Data::MissingState));
    assert!(
        matches!(first.recent_gas_prices(negative.clone(),time,6_000_000.into(),0,|r|r).unwrap().wait().await.unwrap(),Err(QueryError::Observation(gas::Error::MissingState(h)))if h==hash)
    );
    let db = first.context.db.clone();
    let genesis = db.view().unwrap().identity().genesis;
    first.stop();
    within(first.join()).await;
    let second = Importer::new(
        db,
        fixtures::execution(&network),
        fixtures::rules(genesis),
        Default::default(),
    )
    .unwrap();
    assert!(!Arc::ptr_eq(&first.context, &second.context));
    assert!(matches!(
        first.recent_gas_prices(positive.clone(), time, 6_000_000.into(), 0, |r| r),
        Err(Error::Closed)
    ));
    let actual = second
        .recent_gas_prices(positive.clone(), time, 6_000_000.into(), 0, |r| r)
        .unwrap()
        .wait()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(actual, expected);
    let retained = positive
        .get_or_fill(
            hash,
            || Ok(()),
            |_| panic!("replacement lost positive cache"),
        )
        .unwrap();
    assert!(Arc::ptr_eq(&value, &retained));
    assert!(
        matches!(second.recent_gas_prices(negative.clone(),time,6_000_000.into(),0,|r|r).unwrap().wait().await.unwrap(),Err(QueryError::Observation(gas::Error::MissingState(h)))if h==hash)
    );
    let retained = negative
        .get_or_fill(
            hash,
            || Ok(()),
            |_| panic!("replacement lost negative cache"),
        )
        .unwrap();
    assert!(Arc::ptr_eq(&missing, &retained));
    let fresh = Arc::new(Cache::new(Default::default()).unwrap());
    assert_eq!(
        second
            .recent_gas_prices(fresh, time, 6_000_000.into(), 0, |r| r)
            .unwrap()
            .wait()
            .await
            .unwrap()
            .unwrap(),
        expected
    );
    positive.close();
    assert!(matches!(
        second
            .recent_gas_prices(positive, time, 6_000_000.into(), 0, |r| r)
            .unwrap()
            .wait()
            .await
            .unwrap(),
        Err(QueryError::Cache(
            crate::chain::query::gas_prices::Error::Closed
        ))
    ));
    second.stop();
    within(second.join()).await;
}

#[tokio::test]
async fn recent_gas_reads_fit_default_pool_retain_capacity_and_preserve_partial_cache_fills() {
    use crate::chain::query::gas_prices::{Cache, Config as CacheConfig, Data, QueryError};
    use ae_chain::gas_prices as gas;
    let (_temp, importer) = setup(Config {
        jobs: 1,
        ..Default::default()
    });
    let cache = Arc::new(Cache::new(CacheConfig::default()).unwrap());
    let capacity = importer.available();
    let held = importer
        .recent_gas_prices(
            cache.clone(),
            i128::from(NOW),
            6_000_000.into(),
            1 << 20,
            |r| r,
        )
        .unwrap()
        .wait_retained()
        .await
        .unwrap();
    let result = held.value.as_ref().unwrap();
    for (row, minutes) in result.iter().zip(gas::WINDOWS) {
        assert_eq!(row.minutes, minutes);
        assert_eq!(row.minimum, 0.into());
        assert_eq!(row.utilization, 0.into());
    }
    assert_eq!(importer.available().0, 0);
    assert!(matches!(
        importer.recent_gas_prices(cache.clone(), 0, 6_000_000.into(), 0, |r| r),
        Err(Error::Busy)
    ));
    drop(held);
    assert_eq!(importer.available(), capacity);
    assert!(matches!(
        importer.recent_gas_prices(cache.clone(), 0, 6_000_000.into(), usize::MAX, |r| r),
        Err(Error::Busy)
    ));
    let blocks = fixtures::blocks(&NetworkProfile::mainnet());
    for block in &blocks[..2] {
        importer
            .import_block(block.encode().unwrap(), NOW)
            .unwrap()
            .wait()
            .await
            .unwrap();
    }
    let Block::Micro(micro) = &blocks[1] else {
        panic!("fixture micro")
    };
    let reply = importer
        .recent_gas_prices(cache.clone(), 0, 6_000_000.into(), 1 << 20, |r| r)
        .unwrap()
        .wait()
        .await
        .unwrap();
    // A deliberately early observation clock includes genesis (time zero),
    // reaching its absent predecessor after a successful micro observation.
    assert!(matches!(
        reply,
        Err(QueryError::Observation(gas::Error::MissingHeader(_)))
    ));
    let hash = blocks[1].hash().unwrap();
    let value = cache
        .get_or_fill(hash, || Ok(()), |_| panic!("warm fill lost"))
        .unwrap();
    let Data::Observed(stats) = value.data() else {
        panic!("expected observed micro")
    };
    let prices: Vec<_> = micro
        .transactions
        .iter()
        .map(|tx| {
            tx.transaction().view().pricing(
                &micro.header.common.height.into(),
                ae_protocol::Protocol::try_from(micro.header.common.version).unwrap(),
            )
        })
        .collect();
    assert_eq!(
        stats.minimum,
        prices.iter().map(|p| p.minimum_gas_price.clone()).min()
    );
    assert_eq!(stats.used, prices.into_iter().map(|p| p.gas_limit).sum());
    assert_eq!(stats.total, 6_000_000.into());
    let rows = importer
        .recent_gas_prices(
            cache.clone(),
            i128::from(micro.header.time),
            6_000_000.into(),
            1 << 20,
            |r| r,
        )
        .unwrap()
        .wait()
        .await
        .unwrap()
        .unwrap();
    for (row, minutes) in rows.iter().zip(gas::WINDOWS) {
        assert_eq!(*row, stats.summary(minutes).unwrap());
    }
    cache.close();
    let reply = importer
        .recent_gas_prices(
            cache,
            i128::from(micro.header.time),
            6_000_000.into(),
            1 << 20,
            |r| r,
        )
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert!(matches!(
        reply,
        Err(QueryError::Cache(
            crate::chain::query::gas_prices::Error::Closed
        ))
    ));
    *importer.context.recovery.lock().unwrap() = Some(Error::RecoveryRequired);
    let fresh = Arc::new(Cache::new(CacheConfig::default()).unwrap());
    assert!(matches!(
        importer.recent_gas_prices(fresh, 0, 6_000_000.into(), 0, |r| r),
        Err(Error::RecoveryRequired)
    ));
    importer.stop();
    importer.join().await;
}

#[tokio::test]
async fn recent_gas_cancelled_render_keeps_read_credits_until_joined_shutdown() {
    use crate::chain::query::gas_prices::{Cache, Config as CacheConfig};
    let (_temp, importer) = setup(Config {
        jobs: 1,
        ..Default::default()
    });
    let cache = Arc::new(Cache::new(CacheConfig::default()).unwrap());
    let (started, entered) = tokio::sync::oneshot::channel();
    let (release, blocked) = std::sync::mpsc::channel();
    let ticket = importer
        .recent_gas_prices(
            cache,
            i128::from(NOW),
            6_000_000.into(),
            1 << 20,
            move |result| {
                result.unwrap();
                started.send(()).unwrap();
                blocked.recv().unwrap();
            },
        )
        .unwrap();
    within(entered).await.unwrap();
    let held = importer.available();
    assert_eq!(held.0, 0);
    drop(ticket);
    assert_eq!(importer.available(), held);
    importer.stop();
    assert!(
        tokio::time::timeout(Duration::from_millis(20), importer.join())
            .await
            .is_err()
    );
    release.send(()).unwrap();
    within(importer.join()).await;
}

#[tokio::test]
async fn chain_ends_keep_key_tips_across_micro_blocks_rollback_and_retained_reads() {
    let (_temp, importer) = setup(Config {
        jobs: 1,
        ..Default::default()
    });
    let genesis = importer.database().view().unwrap().identity().genesis;
    let read = |limit| importer.chain_ends(limit, 1024, |h| h).unwrap();
    assert_eq!(read(1).wait().await.unwrap(), vec![genesis]);
    assert!(matches!(read(0).wait().await, Err(Error::Busy)));
    assert!(matches!(
        importer.chain_ends(usize::MAX, 0, |h| h),
        Err(Error::Busy)
    ));
    let blocks = fixtures::blocks(&NetworkProfile::mainnet());
    let capacity = importer.available();
    let mut key = genesis;
    for block in &blocks[..2] {
        importer
            .import_block(block.encode().unwrap(), NOW)
            .unwrap()
            .wait()
            .await
            .unwrap();
        if matches!(block, Block::Key(_)) {
            key = block.hash().unwrap();
        }
        let held = read(1).wait_retained().await.unwrap();
        assert_eq!(held.value, vec![key]);
        assert_eq!(importer.available().0, 0);
        assert!(matches!(importer.chain_ends(1, 0, |h| h), Err(Error::Busy)));
        drop(held);
        assert_eq!(importer.available(), capacity);
    }
    importer
        .database()
        .rollback(repository::rollback::Target::Height(0), Default::default())
        .unwrap();
    assert_eq!(read(1).wait().await.unwrap(), vec![genesis]);
    *importer.context.recovery.lock().unwrap() = Some(Error::RecoveryRequired);
    assert!(matches!(
        importer.chain_ends(1, 0, |h| h),
        Err(Error::RecoveryRequired)
    ));
    importer.stop();
    importer.join().await;
    assert!(matches!(
        importer.chain_ends(1, 0, |h| h),
        Err(Error::Closed)
    ));
}

#[tokio::test]
async fn client_chain_ends_keep_rollback_markers_and_share_importer_limits() {
    let (_temp, importer) = setup(Config {
        jobs: 1,
        ..Default::default()
    });
    let db = importer.database();
    let genesis = db.view().unwrap().identity().genesis;
    let client = |limit| importer.client_chain_ends(limit, 1024, |hashes| hashes);
    let capacity = importer.available();
    assert!(matches!(client(usize::MAX), Err(Error::Busy)));
    assert!(matches!(
        importer.client_chain_ends(1, usize::MAX, |h| h),
        Err(Error::Busy)
    ));
    assert!(matches!(client(0).unwrap().wait().await, Err(Error::Busy)));
    assert_eq!(client(1).unwrap().wait().await.unwrap(), [genesis]);
    let blocks = fixtures::blocks(&NetworkProfile::mainnet());
    let key = blocks[0].hash().unwrap();
    for block in &blocks[..2] {
        importer
            .import_block(block.encode().unwrap(), NOW)
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert_eq!(client(1).unwrap().wait().await.unwrap(), [key]);
    }
    db.rollback(repository::rollback::Target::Height(0), Default::default())
        .unwrap();
    assert!(db.view().unwrap().block(key).unwrap().is_none());
    assert_eq!(
        importer
            .chain_ends(1, 0, |h| h)
            .unwrap()
            .wait()
            .await
            .unwrap(),
        [genesis]
    );
    let retained = client(1).unwrap().wait_retained().await.unwrap();
    assert_eq!(retained.value, [key]);
    assert_eq!(importer.available().0, 0);
    assert!(matches!(client(1), Err(Error::Busy)));
    assert!(matches!(importer.chain_ends(1, 0, |h| h), Err(Error::Busy)));
    drop(retained);
    assert_eq!(importer.available(), capacity);
    *importer.context.recovery.lock().unwrap() = Some(Error::RecoveryRequired);
    assert!(matches!(client(1), Err(Error::RecoveryRequired)));
    importer.stop();
    importer.join().await;
    assert!(matches!(client(1), Err(Error::Closed)));
}

#[tokio::test]
async fn chain_ends_cancelled_render_retains_capacity_until_joined_shutdown() {
    let (_temp, importer) = setup(Config {
        jobs: 1,
        ..Default::default()
    });
    let (started, entered) = tokio::sync::oneshot::channel();
    let (release, blocked) = std::sync::mpsc::channel();
    let ticket = importer
        .chain_ends(10, 1024, move |hashes| {
            started.send(()).unwrap();
            blocked.recv().unwrap();
            hashes
        })
        .unwrap();
    within(entered).await.unwrap();
    let held = importer.available();
    drop(ticket);
    assert_eq!(held.0, 0);
    assert_eq!(importer.available(), held);
    importer.stop();
    assert!(
        tokio::time::timeout(Duration::from_millis(20), importer.join())
            .await
            .is_err()
    );
    release.send(()).unwrap();
    within(importer.join()).await;
}

#[tokio::test]
async fn current_header_cancelled_render_keeps_capacity_until_joined_shutdown() {
    let (_temp, importer) = setup(Config {
        jobs: 1,
        ..Default::default()
    });
    let capacity = importer.available();
    let (started, entered) = tokio::sync::oneshot::channel();
    let (release, blocked) = std::sync::mpsc::channel();
    let ticket = importer
        .current_header(1 << 20, move |head| {
            started.send(()).unwrap();
            blocked.recv().unwrap();
            head
        })
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(2), entered)
        .await
        .unwrap()
        .unwrap();
    let held = importer.available();
    assert_eq!(held.0, 0);
    assert!(held.1 < capacity.1);
    drop(ticket);
    assert_eq!(importer.available(), held);
    importer.stop();
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(20), importer.join())
            .await
            .is_err()
    );
    release.send(()).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(2), importer.join())
        .await
        .unwrap();
    assert!(matches!(
        importer.current_header(0, |h| h),
        Err(Error::Closed)
    ));
}

#[tokio::test]
async fn current_header_rendering_tracks_micro_tops_and_retains_bounded_snapshot_work() {
    let (_temp, importer) = setup(Config {
        jobs: 1,
        ..Default::default()
    });
    let original = importer
        .current_header(1 << 20, |head| head)
        .unwrap()
        .wait()
        .await
        .unwrap();
    let capacity = importer.available();
    assert!(matches!(
        importer.current_header(usize::MAX, |h| h),
        Err(Error::Busy)
    ));
    for block in &fixtures::blocks(&NetworkProfile::mainnet())[..2] {
        importer
            .import_block(block.encode().unwrap(), NOW)
            .unwrap()
            .wait()
            .await
            .unwrap();
        let held = importer
            .current_header(1 << 20, |h| h)
            .unwrap()
            .wait_retained()
            .await
            .unwrap();
        assert_eq!(held.value.version, block.header().common().version);
        assert_eq!(held.value.selected.top, block.hash().unwrap());
        assert_eq!(held.value.network, NetworkProfile::mainnet());
        assert!(matches!(
            importer.current_header(1, |h| h),
            Err(Error::Busy)
        ));
        drop(held);
        assert_eq!(importer.available(), capacity);
    }
    importer
        .database()
        .rollback(repository::rollback::Target::Height(0), Default::default())
        .unwrap();
    let rolled = importer
        .current_header(0, |h| h)
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(rolled.version, original.version);
    assert_eq!(rolled.selected.top, original.selected.top);
    assert!(rolled.selected.revision > original.selected.revision);
    *importer.context.recovery.lock().unwrap() = Some(Error::RecoveryRequired);
    assert!(matches!(
        importer.current_header(0, |h| h),
        Err(Error::RecoveryRequired)
    ));
    importer.stop();
    importer.join().await;
    assert!(matches!(
        importer.current_header(0, |h| h),
        Err(Error::Closed)
    ));
}

#[tokio::test]
async fn transaction_queries_follow_mainnet_records_and_keep_reply_capacity_until_drop() {
    use crate::chain::query::transactions::{Reply, Request};
    let (_temp, importer) = setup(Config {
        jobs: 1,
        ..Default::default()
    });
    let blocks = fixtures::blocks(&NetworkProfile::mainnet());
    let Block::Micro(micro) = &blocks[1] else {
        panic!()
    };
    let transaction = micro.transactions[0].clone();
    let hash = transaction.hash();
    let query = |request| {
        importer
            .transaction_query(16 << 20)
            .unwrap()
            .submit(request, |reply| reply)
            .unwrap()
    };
    assert_eq!(
        query(Request::Hash(hash)).wait().await.unwrap(),
        Reply::MissingTransaction
    );
    assert_eq!(
        query(Request::Info(hash)).wait().await.unwrap(),
        Reply::MissingTransaction
    );
    for block in &blocks[..2] {
        importer
            .import_block(block.encode().unwrap(), NOW)
            .unwrap()
            .wait()
            .await
            .unwrap();
    }
    let block_hash = blocks[1].hash().unwrap();
    let held = query(Request::Hash(hash)).wait_retained().await.unwrap();
    assert_eq!(
        held.value,
        Reply::Transaction {
            transaction: Box::new(transaction.clone()),
            header: Some(blocks[1].header())
        }
    );
    assert_eq!(importer.available(), (0, 0));
    assert!(matches!(importer.current(), Err(Error::Busy)));
    drop(held.value);
    assert!(matches!(importer.transaction_query(1), Err(Error::Busy)));
    drop(held.credits);
    assert_eq!(importer.available(), (1, 128 << 20));
    let held = query(Request::Info(hash)).wait_retained().await.unwrap();
    assert_eq!(
        held.value,
        Reply::Info {
            kind: transaction.transaction().view().kind(),
            info: Err(ae_chain::transaction_info::Error::WithoutInfo)
        }
    );
    assert!(matches!(importer.transaction_query(1), Err(Error::Busy)));
    drop(held);
    assert_eq!(
        query(Request::Micro(block_hash)).wait().await.unwrap(),
        Reply::Transactions {
            transactions: micro.transactions.clone(),
            header: blocks[1].header()
        }
    );
    for index in [None, Some(0), Some(micro.transactions.len() + 1)] {
        assert_eq!(
            query(Request::MicroIndex {
                hash: block_hash,
                index
            })
            .wait()
            .await
            .unwrap(),
            Reply::InvalidIndex
        );
    }
    assert_eq!(
        query(Request::MicroIndex {
            hash: block_hash,
            index: Some(1)
        })
        .wait()
        .await
        .unwrap(),
        Reply::Transaction {
            transaction: Box::new(transaction),
            header: Some(blocks[1].header())
        }
    );
    assert_eq!(
        query(Request::Micro(blocks[0].hash().unwrap()))
            .wait()
            .await
            .unwrap(),
        Reply::MissingBlock
    );
    importer
        .database()
        .rollback(repository::rollback::Target::Height(0), Default::default())
        .unwrap();
    assert_eq!(
        query(Request::Hash(hash)).wait().await.unwrap(),
        Reply::MissingTransaction
    );
    assert_eq!(
        query(Request::Micro(block_hash)).wait().await.unwrap(),
        Reply::MissingBlock
    );
    importer.stop();
    assert!(matches!(importer.transaction_query(0), Err(Error::Closed)));
    importer.join().await;
}

#[tokio::test]
async fn transaction_reads_cancel_before_render_and_join_without_waiting_for_reply_credits() {
    use crate::chain::query::transactions::Request;
    let (_temp, importer) = setup(Config {
        jobs: 2,
        bytes: 256 << 20,
        ..Default::default()
    });
    let (entered_tx, entered) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let active = importer
        .jobs
        .submit(1, move |_| {
            entered_tx.send(()).unwrap();
            wait.recv().unwrap();
        })
        .unwrap();
    entered.await.unwrap();
    let rendered = Arc::new(AtomicBool::new(false));
    let flag = rendered.clone();
    let queued = importer
        .transaction_query(16 << 20)
        .unwrap()
        .submit(Request::Hash(Hash256::ZERO), move |_| {
            flag.store(true, Ordering::SeqCst)
        })
        .unwrap();
    assert!(matches!(importer.current(), Err(Error::Busy)));
    drop(queued);
    release.send(()).unwrap();
    active.await.unwrap();
    importer.jobs.drain().await;
    assert!(!rendered.load(Ordering::SeqCst));
    let held = importer
        .transaction_query(16 << 20)
        .unwrap()
        .submit(Request::Hash(Hash256::ZERO), |r| r)
        .unwrap()
        .wait_retained()
        .await
        .unwrap();
    importer.stop();
    within(importer.join()).await;
    // A completed socket response owns only permits, not a live worker job.
    drop(held);
    assert_eq!(importer.available(), (2, 256 << 20));
}

#[tokio::test]
async fn block_queries_follow_admitted_mainnet_keys_micros_and_rollback() {
    use crate::chain::query::blocks::{Kind, Missing, Reply, Request};
    let (_temp, importer) = setup(Default::default());
    let genesis = importer.current().unwrap().wait().await.unwrap().key;
    let blocks = fixtures::blocks(&NetworkProfile::mainnet());
    for block in &blocks[..2] {
        importer
            .import_block(block.encode().unwrap(), NOW)
            .unwrap()
            .wait()
            .await
            .unwrap();
        let hash = block.hash().unwrap();
        let Reply::Header(top) = importer.blocks(Request::Top).unwrap().wait().await.unwrap()
        else {
            panic!()
        };
        assert_eq!(top.header, block.header());
        assert_eq!(top.previous, Kind::Key);
        let Reply::Header(key) = importer
            .blocks(Request::CurrentKey)
            .unwrap()
            .wait()
            .await
            .unwrap()
        else {
            panic!()
        };
        assert_eq!(key.header, blocks[0].header());
        let Reply::Generation { key, micros } = importer
            .blocks(Request::CurrentGeneration)
            .unwrap()
            .wait()
            .await
            .unwrap()
        else {
            panic!()
        };
        assert_eq!(key.header, blocks[0].header());
        assert_eq!(
            micros,
            if matches!(block, Block::Micro(_)) {
                vec![hash]
            } else {
                vec![]
            }
        );
        assert_eq!(
            importer
                .blocks(Request::KeyHeight(1))
                .unwrap()
                .wait()
                .await
                .unwrap(),
            Reply::Header(key)
        );
        if let Block::Micro(m) = block {
            assert_eq!(
                importer
                    .blocks(Request::MicroCount(hash))
                    .unwrap()
                    .wait()
                    .await
                    .unwrap(),
                Reply::Count(m.transactions.len())
            );
            assert_eq!(
                importer
                    .blocks(Request::MicroHeader(hash))
                    .unwrap()
                    .wait()
                    .await
                    .unwrap(),
                Reply::Header(top)
            );
            assert_eq!(
                importer
                    .blocks(Request::KeyHash(hash))
                    .unwrap()
                    .wait()
                    .await
                    .unwrap(),
                Reply::Missing(Missing::Key)
            );
        }
    }
    for request in [
        Request::KeyHeight(u64::MAX as u128 + 1),
        Request::GenerationHeight(u64::MAX as u128 + 385),
    ] {
        assert_eq!(
            importer.blocks(request).unwrap().wait().await.unwrap(),
            Reply::Missing(Missing::ChainTooShort)
        );
    }
    assert_eq!(
        importer
            .blocks(Request::MicroHeader(genesis))
            .unwrap()
            .wait()
            .await
            .unwrap(),
        Reply::Missing(Missing::Micro)
    );
    assert_eq!(
        importer
            .blocks(Request::GenerationHash(Hash256::ZERO))
            .unwrap()
            .wait()
            .await
            .unwrap(),
        Reply::Missing(Missing::NotOnChain)
    );
    importer
        .database()
        .rollback(repository::rollback::Target::Height(0), Default::default())
        .unwrap();
    let Reply::Generation { key, micros } = importer
        .blocks(Request::CurrentGeneration)
        .unwrap()
        .wait()
        .await
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(key.header.hash().unwrap(), genesis);
    assert!(micros.is_empty());
    importer.stop();
    assert!(matches!(importer.blocks(Request::Top), Err(Error::Closed)));
    importer.join().await;
}

#[tokio::test]
async fn block_queries_cancel_queued_reads_share_capacity_and_apply_generation_limits() {
    use crate::chain::query::blocks::{Reply, Request};
    let (_temp, importer) = setup(Config {
        jobs: 2,
        blocks: 1,
        ..Default::default()
    });
    let (entered_tx, entered) = tokio::sync::oneshot::channel();
    let (release, blocked) = std::sync::mpsc::channel();
    let active = importer
        .jobs
        .submit(1, move |_| {
            entered_tx.send(()).unwrap();
            blocked.recv().unwrap();
        })
        .unwrap();
    entered.await.unwrap();
    let queued = importer.blocks(Request::Top).unwrap();
    assert!(matches!(
        importer.blocks(Request::CurrentGeneration),
        Err(Error::Busy)
    ));
    drop(queued);
    release.send(()).unwrap();
    active.await.unwrap();
    importer.jobs.drain().await;
    for block in &fixtures::blocks(&NetworkProfile::mainnet())[..2] {
        importer
            .import_block(block.encode().unwrap(), NOW)
            .unwrap()
            .wait()
            .await
            .unwrap();
    }
    assert!(matches!(
        importer
            .blocks(Request::CurrentGeneration)
            .unwrap()
            .wait()
            .await,
        Err(Error::Storage(repository::Error::ResourceLimit))
    ));
    assert!(matches!(
        importer.blocks(Request::Top).unwrap().wait().await.unwrap(),
        Reply::Header(_)
    ));
    *importer.context.recovery.lock().unwrap() = Some(Error::RecoveryRequired);
    assert!(matches!(
        importer.blocks(Request::Top),
        Err(Error::RecoveryRequired)
    ));
    importer.stop();
    importer.join().await;
}

#[tokio::test]
async fn top_and_key_headers_fit_while_explicit_micro_reads_wait_for_a_generation() {
    use crate::chain::query::blocks::{Reply, Request};
    let (_temp, importer) = setup(Default::default());
    let blocks = fixtures::blocks(&NetworkProfile::mainnet());
    for block in &blocks[..2] {
        importer
            .import_block(block.encode().unwrap(), NOW)
            .unwrap()
            .wait()
            .await
            .unwrap();
    }
    let pending_download = importer.reserve_generation().unwrap();
    assert!(matches!(importer.reserve(), Err(Error::Busy)));
    let current = importer.current().unwrap().wait().await.unwrap();
    assert_eq!(
        importer.top_key().unwrap().wait().await.unwrap().selected,
        current
    );
    assert_ne!(current.top, current.key);
    for (request, expected) in [
        (Request::Top, current.top),
        (Request::CurrentKey, current.key),
        (Request::KeyHash(current.key), current.key),
        (Request::KeyHeight(current.height.into()), current.key),
    ] {
        let Reply::Header(result) = importer.blocks(request).unwrap().wait().await.unwrap() else {
            panic!("expected a header for {request:?}");
        };
        assert_eq!(result.header.hash().unwrap(), expected);
    }
    for request in [
        Request::MicroHeader(current.top),
        Request::MicroCount(current.top),
        Request::CurrentGeneration,
    ] {
        assert!(matches!(importer.blocks(request), Err(Error::Busy)));
    }
    assert!(matches!(
        importer.micro_blocks_between(0, 1),
        Err(Error::Busy)
    ));
    let header = importer.block_header_query().unwrap();
    assert!(matches!(
        header.submit(Request::MicroCount(current.top)),
        Err(Error::Configuration)
    ));
    let header = importer.block_header_query().unwrap();
    assert!(matches!(
        header.submit_micro_history(0, 1),
        Err(Error::Configuration)
    ));
    assert!(matches!(
        importer
            .block_header_query()
            .unwrap()
            .submit(Request::MicroHeader(current.top)),
        Err(Error::Configuration)
    ));
    let mut waiting =
        Box::pin(importer.admit_read(Duration::from_secs(3), || importer.block_query()));
    assert!(
        tokio::time::timeout(Duration::from_millis(10), waiting.as_mut())
            .await
            .is_err()
    );
    drop(pending_download);
    let ticket = waiting
        .await
        .unwrap()
        .submit(Request::MicroHeader(current.top))
        .unwrap();
    let Reply::Header(result) = ticket.wait().await.unwrap() else {
        panic!("expected a microblock header");
    };
    assert_eq!(result.header.hash().unwrap(), current.top);
    assert_eq!(result.seal_present, None);
    importer.stop();
    importer.join().await;
}

#[tokio::test]
async fn top_key_query_tracks_micro_tops_rollback_and_fixed_network_identity() {
    let (_temp, importer) = setup(Default::default());
    let initial = importer.top_key().unwrap().wait().await.unwrap();
    assert_eq!(
        initial.selected,
        importer.current().unwrap().wait().await.unwrap()
    );
    assert_eq!(initial.genesis, initial.selected.key);
    assert_eq!(initial.network, NetworkProfile::mainnet());
    assert_eq!(initial.algorithm, ae_protocol::ConsensusAlgorithm::Cuckoo);
    assert_eq!(
        Block::Key(initial.header.clone()).hash().unwrap(),
        initial.genesis
    );
    let blocks = fixtures::blocks(&NetworkProfile::mainnet());
    let Block::Key(expected) = &blocks[0] else {
        panic!("fixture begins with key")
    };
    assert!(matches!(&blocks[1], Block::Micro(_)));
    for block in &blocks[..2] {
        importer
            .import_block(block.encode().unwrap(), NOW)
            .unwrap()
            .wait()
            .await
            .unwrap();
        let key = importer.top_key().unwrap().wait().await.unwrap();
        assert_eq!(key.header, *expected);
        assert_eq!(key.selected.top, block.hash().unwrap());
        assert_eq!(key.selected.key, blocks[0].hash().unwrap());
        assert_eq!(
            key.selected,
            importer.current().unwrap().wait().await.unwrap()
        );
        assert_eq!(key.genesis, initial.genesis);
        assert_eq!(key.network, initial.network);
    }
    importer
        .database()
        .rollback(repository::rollback::Target::Height(0), Default::default())
        .unwrap();
    let rolled_back = importer.top_key().unwrap().wait().await.unwrap();
    assert_eq!(rolled_back.header, initial.header);
    assert_eq!(rolled_back.selected.key, initial.genesis);
    assert!(rolled_back.selected.revision > initial.selected.revision);
    importer.stop();
    assert!(matches!(importer.top_key(), Err(Error::Closed)));
    importer.join().await;
}

#[tokio::test]
async fn current_query_tracks_commits_and_rejects_retired_owner() {
    let (_temp, importer) = setup(Default::default());
    let initial = importer.current().unwrap().wait().await.unwrap();
    assert_eq!(initial.height, 0);
    assert_eq!(initial.key, initial.top);
    let block = fixtures::blocks(&NetworkProfile::mainnet()).remove(0);
    importer
        .import_block(block.encode().unwrap(), NOW)
        .unwrap()
        .wait()
        .await
        .unwrap();
    let current = importer.current().unwrap().wait().await.unwrap();
    assert!(current.revision > initial.revision);
    assert_eq!(current.top, block.hash().unwrap());
    assert_eq!(current.height, block.header().common().height);
    assert_eq!(current.key, current.top);
    assert_eq!(importer.cached_height(), Some(current.height));
    importer
        .database()
        .rollback(repository::rollback::Target::Height(0), Default::default())
        .unwrap();
    assert_eq!(importer.cached_height(), None);
    assert_eq!(importer.current().unwrap().wait().await.unwrap().height, 0);
    assert_eq!(importer.cached_height(), Some(0));
    importer.stop();
    assert_eq!(importer.cached_height(), None);
    assert!(matches!(importer.current(), Err(Error::Closed)));
    importer.join().await;
}

#[tokio::test]
async fn current_queries_share_capacity_cancel_queue_and_refuse_recovery() {
    let (_temp, importer) = setup(Config {
        jobs: 2,
        ..Default::default()
    });
    let (entered_tx, entered) = tokio::sync::oneshot::channel();
    let (release, blocked) = std::sync::mpsc::channel();
    let active = importer
        .jobs
        .submit(1, move |_| {
            entered_tx.send(()).unwrap();
            blocked.recv().unwrap();
        })
        .unwrap();
    entered.await.unwrap();
    let queued = importer.current().unwrap();
    assert_eq!(importer.cached_height(), Some(0));
    assert!(matches!(importer.current(), Err(Error::Busy)));
    assert!(matches!(importer.top_key(), Err(Error::Busy)));
    drop(queued);
    release.send(()).unwrap();
    active.await.unwrap();
    importer.jobs.drain().await;
    assert_eq!(importer.current().unwrap().wait().await.unwrap().height, 0);
    assert_eq!(
        importer
            .top_key()
            .unwrap()
            .wait()
            .await
            .unwrap()
            .selected
            .height,
        0
    );
    *importer.context.recovery.lock().unwrap() = Some(Error::RecoveryRequired);
    assert!(matches!(importer.current(), Err(Error::RecoveryRequired)));
    assert!(matches!(importer.top_key(), Err(Error::RecoveryRequired)));
    importer.stop();
    importer.join().await;
}

#[tokio::test]
async fn http_reads_wait_without_withholding_header_capacity_during_a_download() {
    use crate::chain::query::blocks::{Reply, Request};
    use std::time::Duration;
    let (_temp, importer) = setup(Default::default());
    let available = importer.available();
    let download = importer.reserve_generation().unwrap();
    let during = importer.available();
    assert!(matches!(importer.block_query(), Err(Error::Busy)));
    let mut waiting =
        Box::pin(importer.admit_read(Duration::from_secs(3), || importer.block_query()));
    assert!(
        tokio::time::timeout(Duration::from_millis(10), waiting.as_mut())
            .await
            .is_err()
    );
    assert_eq!(importer.available(), during);
    let reply = importer.blocks(Request::Top).unwrap().wait().await.unwrap();
    assert!(matches!(reply, Reply::Header(_)));
    let retained = download.submit(|_| 42).unwrap().retained().await.unwrap();
    assert_eq!(retained.value, 42);
    assert!(
        tokio::time::timeout(Duration::from_millis(10), waiting.as_mut())
            .await
            .is_err()
    );
    drop(retained);
    let permit = waiting.await.unwrap();
    assert!(matches!(
        permit
            .submit(Request::CurrentGeneration)
            .unwrap()
            .wait()
            .await
            .unwrap(),
        Reply::Generation { .. }
    ));
    assert_eq!(importer.available(), available);
    importer.stop();
    importer.join().await;
}

#[tokio::test]
async fn http_download_admission_honors_deadlines_cancellation_and_retirement() {
    use std::time::Duration;
    let (_temp, importer) = setup(Default::default());
    let full = importer.available();
    let download = importer.reserve_generation().unwrap();
    let during = importer.available();
    assert!(matches!(
        importer
            .admit_read(Duration::from_millis(5), || importer
                .channel_query(48 << 20))
            .await,
        Err(Error::Busy)
    ));
    assert_eq!(during, importer.available());
    let wait = || {
        importer.admit_read(Duration::from_secs(10), || {
            importer.transaction_query(16 << 20)
        })
    };
    let mut cancelled = Box::pin(wait());
    assert!(
        tokio::time::timeout(Duration::from_millis(5), cancelled.as_mut())
            .await
            .is_err()
    );
    drop(cancelled);
    assert_eq!(during, importer.available());
    drop(download);
    assert_eq!(full, importer.available());
    // A normal local reservation does not turn genuine overload into a wait.
    let other = importer.reserve().unwrap();
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(1), wait()).await,
        Ok(Err(Error::Busy))
    ));
    drop(other);
    let download = importer.reserve_generation().unwrap();
    let mut waiting = Box::pin(wait());
    assert!(
        tokio::time::timeout(Duration::from_millis(5), waiting.as_mut())
            .await
            .is_err()
    );
    importer.stop();
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(1), waiting).await,
        Ok(Err(Error::Closed))
    ));
    drop(download);
    importer.join().await;
}

#[tokio::test]
async fn download_reads_serve_committed_accounts_and_full_blocks_while_importer_is_busy() {
    use crate::chain::query::{accounts, blocks, transactions};
    use ae_chain::account::Selection;
    use tokio::time::timeout;

    let (_temp, importer) = setup(Default::default());
    let importer = importer.with_download_reads().unwrap();
    let (account, balance) = genesis::allocations(Network::Mainnet).unwrap().remove(0);
    let fixtures = fixtures::blocks(&NetworkProfile::mainnet());
    for block in &fixtures[..2] {
        importer
            .import_block(block.encode().unwrap(), NOW)
            .unwrap()
            .wait()
            .await
            .unwrap();
    }
    let hash = fixtures[1].hash().unwrap();
    let mut expected = vec![];
    for request in [
        blocks::Request::MicroHeader(hash),
        blocks::Request::MicroCount(hash),
        blocks::Request::CurrentGeneration,
    ] {
        expected.push((
            request,
            importer.blocks(request).unwrap().wait().await.unwrap(),
        ));
    }
    let full = importer.available();
    let (entered_tx, entered) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let busy = importer
        .reserve_generation()
        .unwrap()
        .submit(move |_| {
            entered_tx.send(()).unwrap();
            wait.recv_timeout(Duration::from_secs(15)).unwrap();
        })
        .unwrap();
    entered.await.unwrap();
    let during = importer.available();
    let reader = importer.borrowed();
    assert!(matches!(
        reader.blocks(blocks::Request::MicroCount(hash)),
        Err(Error::Busy)
    ));
    assert!(matches!(
        reader.micro_blocks_between(0, 1),
        Err(Error::Busy)
    ));
    assert!(matches!(reader.account_query(80 << 20), Err(Error::Busy)));
    assert!(matches!(reader.reserve_generation(), Err(Error::Busy)));
    let header = reader.block_header_query().unwrap();
    assert_eq!(reader.available().0, during.0 - 1);
    drop(header);

    timeout(Duration::from_secs(5), async {
        for (request, reply) in expected {
            let result = reader
                .block_query()
                .unwrap()
                .submit(request)
                .unwrap()
                .wait()
                .await
                .unwrap();
            assert_eq!(result, reply);
        }
        assert!(matches!(
            reader.transaction_query(16 << 20),
            Err(Error::Busy)
        ));
        for request in [
            transactions::Request::Hash(hash),
            transactions::Request::Info(hash),
        ] {
            let permit = reader.micro_transaction_query(16 << 20).unwrap();
            assert!(matches!(
                permit.submit(request, |reply| reply),
                Err(Error::Configuration)
            ));
        }
        let Block::Micro(micro) = &fixtures[1] else {
            panic!("fixture microblock")
        };
        let tx = &micro.transactions[0];
        for invalid in [
            transactions::Request::Info(tx.hash()),
            transactions::Request::Micro(hash),
            transactions::Request::MicroIndex {
                hash,
                index: Some(1),
            },
        ] {
            let permit = reader.transaction_hash_query(16 << 20).unwrap();
            assert!(matches!(
                permit.submit(invalid, |reply| reply),
                Err(Error::Configuration)
            ));
        }
        let by_hash = |id| {
            reader
                .transaction_hash_query(16 << 20)
                .unwrap()
                .submit(transactions::Request::Hash(id), |reply| reply)
                .unwrap()
        };
        assert_eq!(
            by_hash(hash).wait().await.unwrap(),
            transactions::Reply::MissingTransaction
        );
        let held = by_hash(tx.hash()).wait_retained().await.unwrap();
        assert_eq!(
            held.value,
            transactions::Reply::Transaction {
                transaction: Box::new(tx.clone()),
                header: Some(fixtures[1].header()),
            }
        );
        assert!(matches!(reader.channel_query(48 << 20), Err(Error::Busy)));
        drop(held);
        let channel = reader
            .channel_query(48 << 20)
            .unwrap()
            .submit([3; 32], |reply| reply)
            .unwrap()
            .wait_retained()
            .await
            .unwrap();
        assert_eq!(channel.value, Err(ae_chain::channel::Error::NotPresent));
        assert!(matches!(
            reader.transaction_hash_query(16 << 20),
            Err(Error::Busy)
        ));
        drop(channel);
        assert_eq!(reader.available(), during);
        let read = |request| {
            reader
                .micro_transaction_query(16 << 20)
                .unwrap()
                .submit(request, |reply| reply)
                .unwrap()
        };
        let held = read(transactions::Request::Micro(hash))
            .wait_retained()
            .await
            .unwrap();
        assert_eq!(
            held.value,
            transactions::Reply::Transactions {
                transactions: micro.transactions.clone(),
                header: fixtures[1].header(),
            }
        );
        assert!(matches!(reader.block_query(), Err(Error::Busy)));
        drop(held);
        assert_eq!(
            read(transactions::Request::MicroIndex {
                hash,
                index: Some(1)
            })
            .wait()
            .await
            .unwrap(),
            transactions::Reply::Transaction {
                transaction: Box::new(micro.transactions[0].clone()),
                header: Some(fixtures[1].header()),
            }
        );
        let ticket = reader
            .account_state_query(80 << 20)
            .unwrap()
            .submit(
                accounts::Request {
                    account,
                    kind: accounts::Kind::State(Selection::Height(0)),
                },
                false,
                None,
                Duration::ZERO,
                |reply| match reply {
                    accounts::Reply::Account(info) => info.account.balance().clone(),
                    _ => panic!("expected a funded account"),
                },
            )
            .unwrap();
        let held = ticket.wait_retained().await.unwrap();
        assert_eq!(held.value.value, balance);
        assert!(held.value.pool_credits.is_none());
        assert_eq!(reader.available(), during);
        assert!(matches!(importer.block_query(), Err(Error::Busy)));
        let mut next =
            Box::pin(importer.admit_read(Duration::from_secs(3), || importer.block_query()));
        assert!(
            timeout(Duration::from_millis(10), next.as_mut())
                .await
                .is_err()
        );
        drop(held);
        // No change in download count. Only the isolated reply was released.
        let permit = next.await.unwrap();
        assert!(matches!(
            reader.account_state_query(80 << 20),
            Err(Error::Busy)
        ));
        drop(permit);
        assert_eq!(reader.available(), during);
    })
    .await
    .unwrap();
    release.send(()).unwrap();
    busy.await.unwrap();
    assert_eq!(importer.available(), full);
    importer.stop();
    importer.join().await;
}

#[tokio::test]
async fn download_reads_keep_permit_scope_overload_and_recovery_checks() {
    use crate::chain::query::{accounts, blocks};
    use ae_mempool::pool::accounts::Strategy;

    let (_temp, importer) = setup(Default::default());
    assert!(matches!(
        importer.borrowed().with_download_reads(),
        Err(Error::Configuration)
    ));
    let importer = importer.with_download_reads().unwrap();
    let account = ae_types::AccountPublicKey([3; 32]);
    let local = importer.reserve().unwrap();
    assert!(matches!(importer.block_query(), Err(Error::Busy)));
    assert!(matches!(
        importer.transaction_hash_query(16 << 20),
        Err(Error::Busy)
    ));
    assert!(matches!(importer.channel_query(48 << 20), Err(Error::Busy)));
    assert!(matches!(
        importer.account_state_query(80 << 20),
        Err(Error::Busy)
    ));
    drop(local);
    let download = importer.reserve_generation().unwrap();
    for kind in [
        accounts::Kind::Pending,
        accounts::Kind::Nonce(Strategy::Max),
    ] {
        let permit = importer.account_state_query(80 << 20).unwrap();
        assert!(matches!(
            permit.submit(
                accounts::Request { account, kind },
                false,
                None,
                Duration::ZERO,
                |_| ()
            ),
            Err(Error::Configuration)
        ));
    }
    let permit = importer.block_query().unwrap();
    *importer.context.recovery.lock().unwrap() = Some(Error::RecoveryRequired);
    assert!(matches!(
        permit.submit(blocks::Request::CurrentGeneration),
        Err(Error::RecoveryRequired)
    ));
    assert!(matches!(
        importer.account_state_query(80 << 20),
        Err(Error::RecoveryRequired)
    ));
    *importer.context.recovery.lock().unwrap() = None;
    let held = importer
        .block_query()
        .unwrap()
        .submit(blocks::Request::CurrentGeneration)
        .unwrap()
        .wait_retained()
        .await
        .unwrap();
    drop(download);
    assert_eq!(*importer.context.downloads.borrow(), 0);
    let local = importer.reserve().unwrap();
    drop(held);
    assert!(matches!(importer.block_query(), Err(Error::Busy)));
    drop(local);
    let _download = importer.reserve_generation().unwrap();
    let permit = importer.block_query().unwrap();
    importer.stop();
    assert!(matches!(
        permit.submit(blocks::Request::CurrentGeneration),
        Err(Error::Closed)
    ));
    importer.join().await;
}

#[tokio::test]
async fn download_reads_respect_the_individual_read_budget() {
    let (_temp, importer) = setup(Config {
        bytes: 80 << 20,
        ..Default::default()
    });
    let importer = importer.with_download_reads().unwrap();
    let _download = importer.reserve_generation().unwrap();
    // A full generation vector requires slightly more than the packet itself.
    assert!(matches!(importer.block_query(), Err(Error::Busy)));
    assert!(matches!(
        importer.account_state_query(80 << 20),
        Err(Error::Busy)
    ));
    assert!(matches!(
        importer.account_state_query(usize::MAX),
        Err(Error::Busy)
    ));
    drop(importer.account_state_query(0).unwrap());
    assert!(matches!(
        importer.transaction_info_query(usize::MAX),
        Err(Error::Busy)
    ));
    assert!(matches!(
        importer.transaction_info_query(80 << 20),
        Err(Error::Busy)
    ));
    importer.stop();
    importer.join().await;
}

#[tokio::test]
async fn download_reads_cancellation_keeps_capacity_until_render_and_joins_on_shutdown() {
    use crate::chain::query::accounts;
    use ae_chain::account::Selection;
    use tokio::time::timeout;

    let (_temp, importer) = setup(Default::default());
    let importer = importer.with_download_reads().unwrap();
    let borrowed = importer.borrowed();
    let _download = importer.reserve_generation().unwrap();
    let (entered_tx, entered) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let ticket = importer
        .account_state_query(80 << 20)
        .unwrap()
        .submit(
            accounts::Request {
                account: ae_types::AccountPublicKey([3; 32]),
                kind: accounts::Kind::State(Selection::Current),
            },
            false,
            None,
            Duration::ZERO,
            move |_| {
                entered_tx.send(()).unwrap();
                wait.recv_timeout(Duration::from_secs(15)).unwrap();
            },
        )
        .unwrap();
    entered.await.unwrap();
    drop(ticket);
    assert!(matches!(borrowed.block_query(), Err(Error::Busy)));
    let short = Duration::from_millis(10);
    assert!(timeout(short, borrowed.settle()).await.is_err());
    assert!(timeout(short, importer.drain_intake()).await.is_err());
    let mut waiting =
        Box::pin(importer.admit_read(Duration::from_secs(3), || importer.block_query()));
    assert!(timeout(short, waiting.as_mut()).await.is_err());
    importer.stop();
    assert!(matches!(waiting.await, Err(Error::Closed)));
    assert!(timeout(short, importer.join()).await.is_err());
    release.send(()).unwrap();
    timeout(Duration::from_secs(3), importer.join())
        .await
        .unwrap();
    let reads = importer.download_reads.as_ref().unwrap();
    assert_eq!(*reads.active.borrow(), 0);
    assert!(reads.jobs.stopped());
}

#[tokio::test]
async fn download_reads_serve_http_cache_metadata_and_bodies_from_committed_data() {
    use crate::chain::query::{blocks, http_cache::Weight, transactions};
    use ae_mempool::pool::Location;

    let (_temp, importer) = setup(Default::default());
    let importer = importer.with_download_reads().unwrap();
    let fixtures = fixtures::blocks(&NetworkProfile::mainnet());
    for block in &fixtures[..2] {
        importer
            .import_block(block.encode().unwrap(), NOW)
            .unwrap()
            .wait()
            .await
            .unwrap();
    }
    let Block::Micro(micro) = &fixtures[1] else {
        panic!("fixture microblock")
    };
    let key = fixtures[0].hash().unwrap();
    let top = fixtures[1].hash().unwrap();
    let tx = micro.transactions[0].hash();
    let reader = importer.borrowed();
    let full = reader.available();
    let local = importer.reserve().unwrap();
    let weights = [Weight::Block, Weight::Generation, Weight::Transaction];
    for weight in weights {
        assert!(matches!(reader.http_cache_query(weight), Err(Error::Busy)));
    }
    drop(local);

    // Hold the same reservation while a generation response is outstanding.
    // None of the following reads may depend on it being released.
    let download = importer.reserve_generation().unwrap();
    let during = reader.available();
    within(async {
        let block = reader
            .http_cache_query(Weight::Block)
            .unwrap()
            .submit(|r| (r.top_block(), r.top_key_block()))
            .unwrap()
            .wait_retained()
            .await
            .unwrap();
        assert_eq!(
            block.value,
            (
                Ok(Some(fixtures[1].header())),
                Ok(Some(fixtures[0].header()))
            )
        );
        assert!(matches!(reader.block_query(), Err(Error::Busy)));
        assert!(matches!(
            reader.http_cache_query(Weight::Transaction),
            Err(Error::Busy)
        ));
        drop(block);

        let generation = reader
            .http_cache_query(Weight::Generation)
            .unwrap()
            .submit(move |r| r.generation(key))
            .unwrap()
            .wait()
            .await
            .unwrap()
            .unwrap();
        let blocks::Reply::Generation {
            key: selected,
            micros,
        } = reader
            .block_query()
            .unwrap()
            .submit(blocks::Request::GenerationHash(key))
            .unwrap()
            .wait()
            .await
            .unwrap()
        else {
            panic!("expected a committed generation");
        };
        assert_eq!(selected.header.hash().unwrap(), key);
        assert_eq!(micros, [top]);
        assert_eq!(generation, micros.last().copied());

        let location = reader
            .http_cache_query(Weight::Transaction)
            .unwrap()
            .submit(move |r| r.transaction(tx))
            .unwrap()
            .wait()
            .await
            .unwrap()
            .unwrap();
        let transactions::Reply::Transaction {
            transaction,
            header: Some(header),
        } = reader
            .transaction_hash_query(16 << 20)
            .unwrap()
            .submit(transactions::Request::Hash(tx), |r| r)
            .unwrap()
            .wait()
            .await
            .unwrap()
        else {
            panic!("expected a mined transaction");
        };
        assert_eq!(transaction.hash(), tx);
        assert_eq!(header.hash().unwrap(), top);
        assert_eq!(location, Some(Location::Block(top)));
    })
    .await;
    assert_eq!(reader.available(), during);
    drop(download);
    assert_eq!(reader.available(), full);
    importer.stop();
    importer.join().await;
}

#[tokio::test]
async fn download_reads_serve_transaction_info_with_one_retained_snapshot() {
    use crate::chain::query::transactions::{Reply, Request};
    use ae_mempool::pool::Location;
    use std::time::Duration;

    let (_temp, importer) = setup(Default::default());
    let importer = importer.with_download_reads().unwrap();
    let blocks = fixtures::blocks(&NetworkProfile::mainnet());
    for block in &blocks[..2] {
        importer
            .import_block(block.encode().unwrap(), NOW)
            .unwrap()
            .wait()
            .await
            .unwrap();
    }
    let Block::Micro(micro) = &blocks[1] else {
        panic!("expected a microblock")
    };
    let hash = micro.transactions[0].hash();
    let block = blocks[1].hash().unwrap();
    let full = importer.available();
    let generation = importer.reserve_generation().unwrap();
    let reader = importer.borrowed();
    let during = reader.available();
    let charge = 16 << 20;
    // The general permit would have to wait for the generation to finish.
    assert!(matches!(
        reader
            .admit_read(Duration::from_millis(10), || reader
                .transaction_query(charge))
            .await,
        Err(Error::Busy)
    ));
    let permit = || reader.transaction_info_query(charge);
    for request in [
        Request::Hash(hash),
        Request::Micro(block),
        Request::MicroIndex {
            hash: block,
            index: Some(1),
        },
    ] {
        assert!(matches!(
            permit().unwrap().submit(request, |r| r),
            Err(Error::Configuration)
        ));
    }
    let held = reader
        .admit_read(Duration::from_secs(1), permit)
        .await
        .unwrap()
        .submit_located(Request::Info(hash), |reply, location| (reply, location))
        .unwrap()
        .wait_retained()
        .await
        .unwrap();
    assert_eq!(
        held.value,
        (
            Reply::Info {
                kind: micro.transactions[0].transaction().view().kind(),
                info: Err(ae_chain::transaction_info::Error::WithoutInfo)
            },
            Some(Location::Block(block))
        )
    );
    assert_eq!(reader.available(), during);
    assert!(matches!(
        reader.transaction_hash_query(charge),
        Err(Error::Busy)
    ));
    assert!(matches!(permit(), Err(Error::Busy)));
    let mut waiting = Box::pin(reader.admit_read(Duration::from_secs(2), permit));
    assert!(
        tokio::time::timeout(Duration::from_millis(10), waiting.as_mut())
            .await
            .is_err()
    );
    drop(held);
    let missing = waiting
        .await
        .unwrap()
        .submit_located(Request::Info(block), |r, l| (r, l))
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(missing, (Reply::MissingTransaction, None));
    assert_eq!(reader.available(), during);
    drop(generation);
    assert_eq!(reader.available(), full);
    let local = importer.reserve().unwrap();
    assert!(matches!(permit(), Err(Error::Busy)));
    drop(local);
    importer.stop();
    assert!(matches!(permit(), Err(Error::Closed)));
    importer.join().await;
}

#[tokio::test]
async fn download_reads_share_one_snapshot_across_names_oracles_and_contracts() {
    use ae_chain::{contract, name, oracle};
    use std::time::Duration;

    let (_temp, importer) = setup(Default::default());
    let importer = importer.with_download_reads().unwrap();
    let reader = importer.borrowed();
    let bytes = 48 << 20;
    // Local writes do not authorize a second worker.
    let local = importer.reserve().unwrap();
    assert!(matches!(reader.name_query(bytes), Err(Error::Busy)));
    assert!(matches!(reader.contract_query(bytes), Err(Error::Busy)));
    assert!(matches!(reader.oracle_query(bytes), Err(Error::Busy)));
    drop(local);

    let before = reader.available();
    let generation = importer.reserve_generation().unwrap();
    let busy = reader.available();
    let key = [3; 32];
    let names = || reader.name_query(bytes);
    let contracts = || reader.contract_query(bytes);
    let oracles = || reader.oracle_query(bytes);

    let held = names()
        .unwrap()
        .submit(key.to_vec(), name::Kind::Hash, |r| r)
        .unwrap()
        .wait_retained()
        .await
        .unwrap();
    assert_eq!(held.value, Err(name::Error::NotPresent));
    assert!(matches!(oracles(), Err(Error::Busy)));
    assert!(matches!(contracts(), Err(Error::Busy)));
    assert!(matches!(
        reader.transaction_info_query(16 << 20),
        Err(Error::Busy)
    ));
    assert_eq!(reader.available(), busy);
    let mut waiting = Box::pin(reader.admit_read(Duration::from_secs(2), contracts));
    assert!(
        tokio::time::timeout(Duration::from_millis(10), waiting.as_mut())
            .await
            .is_err()
    );
    drop(held);
    let code = waiting
        .await
        .unwrap()
        .submit(key, contract::Kind::Code, |r| r)
        .unwrap()
        .wait_retained()
        .await
        .unwrap();
    assert_eq!(code.value, Err(contract::Error::NotPresent));
    assert!(matches!(
        reader.admit_read(Duration::from_millis(10), oracles).await,
        Err(Error::Busy)
    ));
    drop(code);
    let metadata = oracles()
        .unwrap()
        .submit(key, oracle::Kind::Metadata, |r| r)
        .unwrap()
        .wait_retained()
        .await
        .unwrap();
    assert_eq!(metadata.value, Err(oracle::Error::NotPresent));
    assert!(matches!(names(), Err(Error::Busy)));
    assert_eq!(reader.available(), busy);
    drop(generation);
    assert_eq!(reader.available(), before);
    // An outstanding response must not extend the lifetime of a download.
    let local = importer.reserve().unwrap();
    drop(metadata);
    assert!(matches!(reader.name_query(bytes), Err(Error::Busy)));
    drop(local);

    let generation = importer.reserve_generation().unwrap();
    let permit = oracles().unwrap();
    importer.stop();
    assert!(matches!(
        permit.submit(key, oracle::Kind::Metadata, |r| r),
        Err(Error::Closed)
    ));
    assert!(matches!(contracts(), Err(Error::Closed)));
    assert!(matches!(names(), Err(Error::Closed)));
    drop(generation);
    importer.join().await;
}

#[tokio::test]
async fn point_contract_queries_fit_the_previous_budget_and_cannot_submit_a_proof() {
    use ae_chain::contract::{Error as QueryError, Kind};

    let (_temp, importer) = setup(Config {
        bytes: 112 << 20,
        ..Default::default()
    });
    let importer = importer.with_download_reads().unwrap();
    let capacity = importer.available();
    for downloading in [false, true] {
        let generation = downloading.then(|| importer.reserve_generation().unwrap());
        let before = importer.available();
        let point = || importer.contract_point_query(48 << 20);
        assert!(matches!(
            importer.contract_query(48 << 20),
            Err(Error::Busy)
        ));
        assert!(matches!(
            importer.contract_point_query(usize::MAX),
            Err(Error::Busy)
        ));
        assert!(matches!(
            point().unwrap().submit([3; 32], Kind::Proof, |_| ()),
            Err(Error::Busy)
        ));
        assert_eq!(importer.available(), before);
        for kind in [Kind::Code, Kind::Metadata] {
            let response = point()
                .unwrap()
                .submit([3; 32], kind, |v| v)
                .unwrap()
                .wait_retained()
                .await
                .unwrap();
            assert_eq!(response.value, Err(QueryError::NotPresent));
            assert!(matches!(point(), Err(Error::Busy)));
            drop(response);
            assert_eq!(importer.available(), before);
        }
        drop(generation);
        assert_eq!(importer.available(), capacity);
    }
    importer.stop();
    assert!(matches!(
        importer.contract_point_query(0),
        Err(Error::Closed)
    ));
    importer.join().await;
}

#[tokio::test]
async fn state_queries_still_apply_size_checks_during_a_download() {
    use ae_chain::name;
    let (_temp, importer) = setup(Config {
        bytes: 80 << 20,
        ..Default::default()
    });
    let importer = importer.with_download_reads().unwrap();
    let generation = importer.reserve_generation().unwrap();
    for charge in [80 << 20, usize::MAX] {
        assert!(matches!(importer.name_query(charge), Err(Error::Busy)));
        assert!(matches!(importer.oracle_query(charge), Err(Error::Busy)));
        assert!(matches!(importer.contract_query(charge), Err(Error::Busy)));
    }
    let too_long = vec![0; name::Limits::default().input_bytes + 1];
    assert!(matches!(
        importer
            .name_query(0)
            .unwrap()
            .submit(too_long, name::Kind::Hash, |_| ()),
        Err(Error::Busy)
    ));
    drop(importer.oracle_query(0).unwrap());
    drop(generation);
    importer.stop();
    importer.join().await;
}

#[tokio::test]
async fn download_observations_hold_one_slot_and_do_not_change_branch_admission() {
    use crate::chain::query::gas_prices::{Cache, Data};
    use std::time::Duration;
    let (_temp, importer) = setup(Config {
        jobs: 1,
        ..Default::default()
    });
    let importer = importer.with_download_reads().unwrap();
    let reader = importer.borrowed();
    let blocks = fixtures::blocks(&NetworkProfile::mainnet());
    for block in &blocks[..2] {
        importer
            .import_block(block.encode().unwrap(), NOW)
            .unwrap()
            .wait()
            .await
            .unwrap();
    }
    let Block::Micro(micro) = &blocks[1] else {
        panic!("fixture micro")
    };
    let now = i128::from(micro.header.time);
    let key = blocks[0].hash().unwrap();
    let top = blocks[1].hash().unwrap();
    let header = || reader.current_header(48 << 20, |h| h);
    let tips = || reader.client_chain_ends(16_384, 16_384 * 256, |t| t);
    let prices = |cache| reader.recent_gas_prices(cache, now, 6_000_000.into(), 8 << 20, |v| v);
    let expected = prices(Arc::new(Cache::new(Default::default()).unwrap()))
        .unwrap()
        .wait()
        .await
        .unwrap()
        .unwrap();
    let cache = Arc::new(Cache::new(Default::default()).unwrap());
    let before = reader.available();
    let local = importer.reserve().unwrap();
    assert!(matches!(tips(), Err(Error::Busy)));
    assert!(matches!(header(), Err(Error::Busy)));
    assert!(matches!(prices(cache.clone()), Err(Error::Busy)));
    drop(local);
    let download = importer.reserve_generation().unwrap();
    let occupied = reader.available();
    let held = header().unwrap().wait_retained().await.unwrap();
    assert_eq!(held.value.selected.top, top);
    assert_eq!(held.value.selected.key, key);
    assert_eq!(held.value.version, micro.header.common.version);
    assert!(matches!(
        reader.admit_read(Duration::from_millis(10), tips).await,
        Err(Error::Busy)
    ));
    assert!(matches!(prices(cache.clone()), Err(Error::Busy)));
    drop(held);
    let data = prices(cache.clone())
        .unwrap()
        .wait_retained()
        .await
        .unwrap();
    assert_eq!(data.value.as_ref().unwrap(), &expected);
    let observed = cache
        .get_or_fill(top, || Ok(()), |_| panic!("missing statistics"))
        .unwrap();
    assert!(matches!(observed.data(), Data::Observed(_)));
    assert!(matches!(tips(), Err(Error::Busy)));
    assert!(matches!(reader.name_query(1), Err(Error::Busy)));
    drop(data);
    // The internal branch walk must still use the original worker.
    assert!(matches!(reader.chain_ends(1, 0, |r| r), Err(Error::Busy)));
    let retained = tips().unwrap().wait_retained().await.unwrap();
    assert_eq!(retained.value, [key]);
    assert_eq!(reader.available(), occupied);
    assert!(matches!(header(), Err(Error::Busy)));
    drop(download);
    assert_eq!(reader.available(), before);
    let local = importer.reserve().unwrap();
    drop(retained);
    assert!(matches!(tips(), Err(Error::Busy)));
    drop(local);
    importer.stop();
    assert!(matches!(header(), Err(Error::Closed)));
    assert!(matches!(prices(cache), Err(Error::Closed)));
    assert!(matches!(tips(), Err(Error::Closed)));
    importer.join().await;
}

#[tokio::test]
async fn download_gas_observation_checks_limits_and_releases_after_failed_read() {
    use crate::chain::query::gas_prices::Cache;
    let (_temp, importer) = setup(Config {
        jobs: 1,
        ..Default::default()
    });
    let importer = importer.with_download_reads().unwrap();
    let cache = Arc::new(Cache::new(Default::default()).unwrap());
    let generation = importer.reserve_generation().unwrap();
    let prices = |cost| {
        importer.recent_gas_prices(
            cache.clone(),
            i128::from(NOW),
            6_000_000.into(),
            cost,
            |r| r,
        )
    };
    assert!(matches!(prices(usize::MAX), Err(Error::Busy)));
    assert!(matches!(
        importer.current_header(usize::MAX, |h| h),
        Err(Error::Busy)
    ));
    assert!(matches!(
        importer.client_chain_ends(usize::MAX, 0, |h| h),
        Err(Error::Busy)
    ));
    let empty = prices(8 << 20).unwrap().wait_retained().await.unwrap();
    assert!(
        empty
            .value
            .as_ref()
            .unwrap()
            .iter()
            .all(|r| r.minimum == 0.into() && r.utilization == 0.into())
    );
    assert!(matches!(
        importer.current_header(0, |h| h),
        Err(Error::Busy)
    ));
    drop(empty);
    let failed = importer.client_chain_ends(0, 0, |h| h).unwrap();
    assert!(matches!(failed.wait().await, Err(Error::Busy)));
    let header = importer
        .current_header(0, |h| h)
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(
        header.selected.top,
        importer.database().view().unwrap().identity().genesis
    );
    drop(generation);
    importer.stop();
    importer.join().await;
}

#[tokio::test]
async fn download_pool_account_reads_use_one_slot_and_keep_actor_credits() {
    use crate::chain::query::accounts::{Kind, Reply, Request};
    use ae_mempool::pool::accounts::Strategy;
    use ae_storage::pool::worker::{Settings, Worker};
    use ae_tx::{SignedTransaction, Spend, Transaction, TransactionLeaf};
    use ae_types::{Id, IdTag};

    let (_temp, importer) = setup(Config {
        jobs: 1,
        ..Default::default()
    });
    let importer = importer.with_download_reads().unwrap();
    let worker = Worker::spawn(
        importer.context.db.clone(),
        NetworkProfile::mainnet(),
        Default::default(),
        Settings {
            origins_interval: None,
            ..Default::default()
        },
    )
    .unwrap();
    let client = worker.client();
    let (account, _) = genesis::allocations(Network::Mainnet).unwrap().remove(0);
    // Populate the actor index with a gap. Neither a chain-only fallback
    // nor an unfiltered pool listing can satisfy these three requests.
    let other = ae_types::AccountPublicKey([9; 32]);
    for (sender, nonce) in [(account, 1u64), (account, 3), (other, 4)] {
        let mut tx = Spend::new(sender, Id::new(IdTag::Account, [7; 32])).unwrap();
        tx.set_nonce(nonce.into());
        tx.set_fee(1_000_000_000_000u64.into());
        let signed = Arc::new(SignedTransaction::new(
            Transaction::new(TransactionLeaf::Spend(tx)),
            vec![],
        ));
        client.force_push(signed).unwrap().wait().unwrap();
    }
    let revision = importer.database().pool_view().unwrap().revision();
    let before = importer.available();
    let downloading = importer.reserve_generation().unwrap();
    let occupied = importer.available();
    let reader = importer.borrowed();
    let request = |kind| {
        reader
            .account_pool_query(80 << 20)
            .unwrap()
            .submit(
                Request { account, kind },
                false,
                Some(client.clone()),
                Duration::from_secs(5),
                |r| r,
            )
            .unwrap()
    };
    for (strategy, n) in [(Strategy::Max, 4u64), (Strategy::Continuity, 2)] {
        let held = request(Kind::Nonce(strategy))
            .wait_retained()
            .await
            .unwrap();
        assert!(matches!(&held.value.value,Reply::Nonce(v) if *v==n.into()));
        assert!(held.value.pool_credits.is_some());
        assert_eq!(client.account_query_usage().0, 1);
        assert_eq!(reader.available(), occupied);
        assert!(matches!(reader.account_state_query(1), Err(Error::Busy)));
        assert!(matches!(reader.account_pool_query(1), Err(Error::Busy)));
        drop(held);
        assert_eq!(client.account_query_usage(), (0, 0));
    }
    let held = request(Kind::Pending).wait_retained().await.unwrap();
    let Reply::Pending(txs) = &held.value.value else {
        panic!("missing pool transactions")
    };
    let mut nonces = txs
        .iter()
        .map(|t| t.transaction().view().nonce().to_u64().unwrap())
        .collect::<Vec<_>>();
    nonces.sort_unstable();
    assert_eq!(nonces, [1, 3]);
    assert!(
        txs.iter()
            .all(|t| t.transaction().view().origin().unwrap() == account)
    );
    assert_eq!(
        importer.database().pool_view().unwrap().revision(),
        revision
    );
    assert_eq!(client.account_query_usage().0, 1);
    drop(downloading);
    assert_eq!(importer.available(), before);
    let local = importer.reserve().unwrap();
    drop(held);
    assert_eq!(client.account_query_usage(), (0, 0));
    assert!(matches!(reader.account_pool_query(0), Err(Error::Busy)));
    drop(local);
    worker.shutdown().unwrap();
    importer.stop();
    importer.join().await;
}

#[tokio::test]
async fn download_pool_account_permit_enforces_scope_limits_and_owner_binding() {
    use crate::chain::query::accounts::{Kind, Reply, Request};
    use ae_chain::account::Selection;
    use ae_storage::pool::worker::{self, Settings, Worker};

    let (_temp, importer) = setup(Config {
        jobs: 1,
        ..Default::default()
    });
    let importer = importer.with_download_reads().unwrap();
    let (_other, foreign) = setup(Default::default());
    let worker = Worker::spawn(
        foreign.context.db.clone(),
        NetworkProfile::mainnet(),
        Default::default(),
        Settings {
            origins_interval: None,
            ..Default::default()
        },
    )
    .unwrap();
    let client = worker.client();
    let (account, _) = genesis::allocations(Network::Mainnet).unwrap().remove(0);
    let active = importer.reserve_generation().unwrap();
    let permit = || importer.account_pool_query(80 << 20).unwrap();
    assert!(matches!(
        importer.account_pool_query(usize::MAX),
        Err(Error::Busy)
    ));
    assert!(matches!(importer.account_query(80 << 20), Err(Error::Busy)));
    let current = Request {
        account,
        kind: Kind::State(Selection::Current),
    };
    assert!(matches!(
        permit().submit(current, false, None, Duration::ZERO, |_| ()),
        Err(Error::Configuration)
    ));
    let pending = Request {
        account,
        kind: Kind::Pending,
    };
    let before = client.info().submitted;
    for pool in [Some(client.clone()), None] {
        let result = permit()
            .submit(pending, false, pool, Duration::from_secs(5), |r| r)
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert!(matches!(
            result.value,
            Reply::PoolError(worker::Error::Stopped)
        ));
        assert!(result.pool_credits.is_none());
    }
    assert_eq!(client.info().submitted, before);
    assert_eq!(client.account_query_usage(), (0, 0));
    let reserved = permit();
    importer.stop();
    assert!(matches!(
        reserved.submit(pending, false, None, Duration::ZERO, |_| ()),
        Err(Error::Closed)
    ));
    assert!(matches!(importer.account_pool_query(1), Err(Error::Closed)));
    drop(active);
    importer.join().await;
    worker.shutdown().unwrap();
    foreign.stop();
    foreign.join().await;
}

#[tokio::test]
async fn download_reads_wait_for_snapshot_with_no_free_import_slots() {
    use tokio::time::timeout;

    let (_temp, importer) = setup(Config {
        jobs: 1,
        ..Default::default()
    });
    let importer = importer.with_download_reads().unwrap();
    let before = importer.available();
    let selected = importer.current().unwrap().wait().await.unwrap();
    let download = importer.reserve_generation().unwrap();
    let full = importer.available();
    assert_eq!(full.0, 0);

    // A held read can release the snapshot worker even while the generation
    // still owns the sole ordinary job. Waiters must not retain any permits.
    let wait = Duration::from_secs(2);
    let short = Duration::from_millis(15);
    let held = importer.block_query().unwrap();
    let mut first = Box::pin(importer.status_top_key(wait));
    assert!(timeout(short, first.as_mut()).await.is_err());
    assert_eq!(importer.available(), full);
    drop(held);
    assert_eq!(first.await.unwrap().selected, selected);

    let held = importer.block_query().unwrap();
    let mut second = Box::pin(importer.status_current(wait));
    assert!(timeout(short, second.as_mut()).await.is_err());
    drop(held);
    assert_eq!(second.await.unwrap(), selected);
    assert!(matches!(importer.current(), Err(Error::Busy)));
    assert_eq!(importer.available(), full);

    let held = importer.block_query().unwrap();
    let mut pending = Box::pin(importer.admit_read(wait, || importer.block_query()));
    assert!(timeout(short, pending.as_mut()).await.is_err());
    drop(download);
    drop(pending.await.unwrap());
    drop(held);
    assert_eq!(importer.available(), before);
    let local = importer.reserve().unwrap();
    assert!(matches!(
        timeout(short, importer.status_current(wait)).await,
        Ok(Err(Error::Busy))
    ));
    drop(local);
    importer.stop();
    importer.join().await;
}
