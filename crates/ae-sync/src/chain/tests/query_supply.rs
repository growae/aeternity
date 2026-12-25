use super::*;
use ae_chain::supply;

async fn read(importer: &Importer, height: u128) -> supply::Reply {
    importer
        .token_supply_query(0)
        .unwrap()
        .submit(height, false, Duration::from_secs(10), |r| r)
        .unwrap()
        .wait()
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn token_supply_uses_captured_hyperchain_rewards_and_rejects_retired_permits() {
    use crate::test_support::hyperchain as hc;
    let node = hc::Node::new(1);
    let original = Importer::new_hyperchain(
        node.db.clone(),
        node.config.clone(),
        hc::Inputs::default(),
        Default::default(),
    )
    .unwrap();
    for block in node.blocks() {
        original
            .import_block(block.encode().unwrap(), 1_000_000)
            .unwrap()
            .wait()
            .await
            .unwrap();
    }
    let height = {
        let view = node.db.view().unwrap();
        view.require_header(view.status().tip.unwrap())
            .unwrap()
            .common()
            .height
    };
    let before = read(&original, u128::from(height)).await;
    let old_permit = original.token_supply_query(0).unwrap();
    original.stop();
    within(original.join()).await;
    assert!(matches!(
        old_permit.submit(0, false, Duration::from_secs(10), |r| r),
        Err(Error::Closed)
    ));
    drop(original);
    let mut changed = node.config.clone();
    changed.rules.fixed_coinbase = changed.rules.fixed_coinbase.add(&7.into());
    changed.rules.reward_delay = 2;
    let replacement = Importer::new_hyperchain(
        node.db.clone(),
        changed.clone(),
        hc::Inputs::default(),
        Default::default(),
    )
    .unwrap();
    let after = read(&replacement, u128::from(height)).await;
    assert_eq!(before.state, after.state);
    assert_eq!(
        after.pending_rewards,
        before.pending_rewards.add(&14.into())
    );
    assert_eq!(after.total, before.total.add(&14.into()));
    replacement.stop();
    within(replacement.join()).await;
    drop(replacement);
    changed.rules.fixed_coinbase = ae_types::Unsigned::from_field_bytes(&vec![1; 4097]).unwrap();
    let oversized = Importer::new_hyperchain(
        node.db.clone(),
        changed,
        hc::Inputs::default(),
        Default::default(),
    )
    .unwrap();
    assert_eq!(read(&oversized, 0).await.pending_rewards, 0.into());
    assert!(matches!(
        oversized
            .token_supply_query(0)
            .unwrap()
            .submit(u128::from(height), false, Duration::from_secs(10), |r| r)
            .unwrap()
            .wait()
            .await,
        Err(Error::Busy)
    ));
    oversized.stop();
    within(oversized.join()).await;
}

#[tokio::test]
async fn token_supply_keeps_pow_emission_across_the_native_on_demand_switch() {
    let fixture = crate::test_support::consensus_switch::Fixture::new(0);
    let importer = fixture.importer();
    for block in fixture
        .blocks
        .iter()
        .skip(1)
        .take_while(|b| b.header().common().height <= fixture.switch + 1)
    {
        importer
            .import_block(block.encode().unwrap(), NOW)
            .unwrap()
            .wait()
            .await
            .unwrap();
    }
    let at = fixture.switch + 1;
    assert_eq!(
        fixture.identity.algorithm_at(at),
        ae_protocol::ConsensusAlgorithm::OnDemand
    );
    let value = read(&importer, u128::from(at)).await;
    let view = fixture.db.view().unwrap();
    let mut expected = ae_types::Unsigned::from(0);
    for h in 1..=at {
        let key = view.canonical_key(h).unwrap().unwrap();
        expected = expected
            .add(&view.require_record(key).unwrap().fees)
            .add(&ae_protocol::coinbase::mining_reward(&h.into()));
    }
    assert_eq!(value.pending_rewards, expected);
    drop(view);
    importer.stop();
    within(importer.join()).await;
}

fn memory(config: Config) -> Importer {
    let network = NetworkProfile::mainnet();
    let Header::Key(header) = genesis::header(Network::Mainnet).unwrap() else {
        panic!()
    };
    let identity = repository::Identity::new(
        &network,
        Block::Key(header.clone()).hash().unwrap(),
        ae_crypto::blake2b_256(b"token-supply-memory"),
    );
    let db = Arc::new(
        Database::open_in_memory(identity.clone(), Default::default(), Default::default()).unwrap(),
    );
    let trees = Trees {
        accounts: genesis::state(Network::Mainnet).unwrap().0,
        calls: Default::default(),
        channels: Default::default(),
        contracts: Default::default(),
        names: Default::default(),
        oracles: Default::default(),
    };
    db.commit(
        ledger::bootstrap(
            &db.view().unwrap(),
            &network,
            &header,
            &trees,
            Default::default(),
        )
        .unwrap(),
    )
    .unwrap();
    Importer::new(
        db,
        fixtures::execution(&network),
        fixtures::rules(identity.genesis),
        config,
    )
    .unwrap()
}

#[tokio::test]
async fn token_supply_reads_both_stores_and_retains_credits_through_rendering() {
    for persistent in [false, true] {
        let config = Config {
            jobs: 1,
            ..Default::default()
        };
        let (temp, importer) = if persistent {
            let (t, i) = setup(config);
            (Some(t), i)
        } else {
            (None, memory(config))
        };
        let capacity = importer.available();
        let held = importer
            .token_supply_query(1 << 20)
            .unwrap()
            .submit(0, false, Duration::from_secs(10), |r| r)
            .unwrap()
            .wait_retained()
            .await
            .unwrap();
        let genesis = held.value.as_ref().unwrap();
        assert_eq!(genesis.height, 0);
        assert_eq!(genesis.pending_rewards, 0.into());
        assert!(genesis.total > 0.into());
        assert_eq!(importer.available().0, 0);
        assert!(matches!(importer.token_supply_query(0), Err(Error::Busy)));
        drop(held);
        assert_eq!(importer.available(), capacity);
        assert!(matches!(
            importer.token_supply_query(usize::MAX),
            Err(Error::Busy)
        ));
        for block in &fixtures::blocks(&NetworkProfile::mainnet())[..1] {
            importer
                .import_block(block.encode().unwrap(), NOW)
                .unwrap()
                .wait()
                .await
                .unwrap();
        }
        let value = importer
            .token_supply_query(0)
            .unwrap()
            .submit(1, false, Duration::from_secs(10), |r| r)
            .unwrap()
            .wait()
            .await
            .unwrap()
            .unwrap();
        let view = importer.database().view().unwrap();
        let key = view.canonical_key(1).unwrap().unwrap();
        assert_eq!(value.key, key);
        assert_eq!(
            value.pending_rewards,
            view.require_record(key)
                .unwrap()
                .fees
                .add(&ae_protocol::coinbase::mining_reward(&1.into()))
        );
        drop(view);
        assert!(importer.database().begin_gc(Default::default()).unwrap());
        assert_eq!(
            importer
                .token_supply_query(0)
                .unwrap()
                .submit(0, true, Duration::from_secs(10), |r| r)
                .unwrap()
                .wait()
                .await
                .unwrap(),
            Err(supply::Error::GarbageCollected)
        );
        assert!(
            importer
                .token_supply_query(0)
                .unwrap()
                .submit(0, false, Duration::from_secs(10), |r| r)
                .unwrap()
                .wait()
                .await
                .unwrap()
                .is_ok()
        );
        assert_eq!(
            importer
                .token_supply_query(0)
                .unwrap()
                .submit(u128::MAX, false, Duration::from_secs(10), |r| r)
                .unwrap()
                .wait()
                .await
                .unwrap(),
            Err(supply::Error::HeightNotAvailable)
        );
        importer.stop();
        within(importer.join()).await;
        assert_eq!(importer.available(), capacity);
        drop(importer);
        drop(temp);
    }
}

#[tokio::test]
async fn token_supply_cancels_queued_work_and_discards_results_after_owner_retirement() {
    let importer = memory(Config {
        jobs: 2,
        bytes: 256 << 20,
        ..Default::default()
    });
    let capacity = importer.available();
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
    let rendered = Arc::new(AtomicBool::new(false));
    let flag = rendered.clone();
    let queued = importer
        .token_supply_query(0)
        .unwrap()
        .submit(0, false, Duration::from_secs(10), move |_| {
            flag.store(true, Ordering::SeqCst);
        })
        .unwrap();
    drop(queued);
    release.send(()).unwrap();
    active.await.unwrap();
    within(importer.jobs.drain()).await;
    assert!(!rendered.load(Ordering::SeqCst));
    assert_eq!(importer.available(), capacity);
    let flag = rendered.clone();
    let expired = importer
        .token_supply_query(0)
        .unwrap()
        .submit(0, false, Duration::ZERO, move |_| {
            flag.store(true, Ordering::SeqCst);
        })
        .unwrap();
    assert!(matches!(expired.wait().await, Err(Error::Timeout)));
    within(importer.jobs.drain()).await;
    assert!(!rendered.load(Ordering::SeqCst));
    assert_eq!(importer.available(), capacity);
    let (entered_tx, entered) = tokio::sync::oneshot::channel();
    let (release, blocked) = std::sync::mpsc::channel();
    let active = importer
        .token_supply_query(0)
        .unwrap()
        .submit(0, false, Duration::from_secs(10), move |r| {
            assert!(r.is_ok());
            entered_tx.send(()).unwrap();
            blocked.recv().unwrap();
            r
        })
        .unwrap();
    entered.await.unwrap();
    importer.stop();
    release.send(()).unwrap();
    assert!(matches!(
        active.wait().await,
        Err(Error::Cancelled) | Err(Error::Closed)
    ));
    assert!(matches!(importer.token_supply_query(0), Err(Error::Closed)));
    within(importer.join()).await;
    assert_eq!(importer.available(), capacity);
}

#[tokio::test]
async fn download_supply_reads_committed_rewards_and_keeps_gc_errors_in_both_stores() {
    for persistent in [false, true] {
        let config = Config {
            jobs: 1,
            ..Default::default()
        };
        let (_temp, importer) = if persistent {
            let (t, i) = setup(config);
            (Some(t), i)
        } else {
            (None, memory(config))
        };
        let importer = importer.with_download_reads().unwrap();
        importer
            .import_block(
                fixtures::blocks(&NetworkProfile::mainnet())[0]
                    .encode()
                    .unwrap(),
                NOW,
            )
            .unwrap()
            .wait()
            .await
            .unwrap();
        let genesis = read(&importer, 0).await;
        let expected = read(&importer, 1).await;
        let full = importer.available();
        let status = importer.database().view().unwrap().status();
        let regular = importer.reserve().unwrap();
        assert!(matches!(importer.token_supply_query(0), Err(Error::Busy)));
        drop(regular);
        let download = importer.reserve_generation().unwrap();
        let occupied = importer.available();
        let reader = importer.borrowed();
        let permit = || reader.token_supply_query(1 << 20);
        let timeout = Duration::from_secs(10);
        let held = permit()
            .expect("committed supply during download")
            .submit(1, false, timeout, |r| r)
            .unwrap()
            .wait_retained()
            .await
            .unwrap();
        assert_eq!(held.value.as_ref().unwrap(), &expected);
        assert_eq!(reader.available(), occupied);
        assert!(matches!(reader.name_query(0), Err(Error::Busy)));
        assert!(matches!(permit(), Err(Error::Busy)));
        drop(held);
        assert_eq!(read(&reader, 0).await, genesis);
        assert_eq!(
            permit()
                .unwrap()
                .submit(2, false, timeout, |r| r)
                .unwrap()
                .wait()
                .await
                .unwrap(),
            Err(supply::Error::HeightNotAvailable)
        );
        assert_eq!(reader.database().view().unwrap().status(), status);
        assert!(reader.database().begin_gc(Default::default()).unwrap());
        assert_eq!(
            permit()
                .unwrap()
                .submit(0, true, timeout, |r| r)
                .unwrap()
                .wait()
                .await
                .unwrap(),
            Err(supply::Error::GarbageCollected)
        );
        let pending = permit().unwrap();
        drop(download);
        assert_eq!(importer.available(), full);
        let local = importer.reserve().unwrap();
        drop(pending);
        assert!(matches!(permit(), Err(Error::Busy)));
        drop(local);
        importer.stop();
        within(importer.join()).await;
    }
}

#[tokio::test]
async fn download_supply_respects_weight_and_shutdown_while_rendering() {
    let importer = memory(Config {
        jobs: 1,
        ..Default::default()
    })
    .with_download_reads()
    .unwrap();
    let full = importer.available();
    let download = importer.reserve_generation().unwrap();
    for size in [usize::MAX, full.1] {
        assert!(matches!(
            importer.token_supply_query(size),
            Err(Error::Busy)
        ));
    }
    let (entered_tx, entered) = tokio::sync::oneshot::channel();
    let (release, blocked) = std::sync::mpsc::channel();
    let ticket = importer
        .token_supply_query(0)
        .expect("supply snapshot reservation")
        .submit(0, false, Duration::from_secs(15), move |reply| {
            entered_tx.send(reply.is_ok()).unwrap();
            blocked.recv_timeout(Duration::from_secs(15)).unwrap();
        })
        .unwrap();
    assert!(within(entered).await.unwrap());
    drop(ticket);
    assert!(matches!(importer.name_query(0), Err(Error::Busy)));
    drop(download);
    importer.stop();
    assert!(matches!(importer.token_supply_query(0), Err(Error::Closed)));
    release.send(()).unwrap();
    within(importer.join()).await;
    let reads = importer.download_reads.as_ref().unwrap();
    assert_eq!(*reads.active.borrow(), 0);
    assert!(reads.jobs.stopped());
    assert_eq!(importer.available(), full);
}
