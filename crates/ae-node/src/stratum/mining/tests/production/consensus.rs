use super::*;
use ae_chain::repository::{pow, rollback};
use ae_sync::chain::pow::{generator, packing, producer};
use ae_sync::keys;

struct Controller {
    worker: producer::Worker,
    generator: generator::Worker<ae_vm_fate::maps::order::Otp26>,
    pool: ae_storage::pool::worker::Worker,
    keys: keys::Worker,
}
fn controller(
    t: &Temp,
    native: &consensus_fixture::Fixture,
    importer: &chain::Importer,
    snapshots: ae_storage::snapshots::Owner,
    clock: Arc<Wall>,
) -> Controller {
    let db = native.db.clone();
    let network = native.network.clone();
    let keys = keys::Worker::spawn(keys::Config::new(
        t.0.join("keys"),
        b"mixed stratum fixture".to_vec(),
    ))
    .unwrap();
    let pool = ae_storage::pool::worker::Worker::spawn(
        db.clone(),
        network.clone(),
        Default::default(),
        Default::default(),
    )
    .unwrap();
    let preparation = fixture::execution(&network).with_config(|c| {
        let fate = c.fate.unwrap();
        pow::Config {
            identity: db.view().unwrap().identity().clone(),
            profile: Arc::new(pow::Profile {
                contracts: ae_hyperchain::consensus_contract::Contracts {
                    owner: AccountPublicKey([0; 32]),
                    election: [0; 32],
                    staking: [0; 32],
                    rewards: [0; 32],
                },
                network: c.network.clone(),
                context: fate.context.clone(),
                order: fate.order.clone(),
                overrides: fate.overrides.clone(),
                diagnostic: fate.diagnostic_profile,
                limits: c.fate_limits,
                maximum_steps: c.maximum_fate_steps,
                maximum_history_reads: 1024,
            }),
            execution: pow::Execution {
                aevm: c.aevm.cloned(),
                ..Default::default()
            },
            micro_cycle_ms: 3000,
        }
    });
    let generator = generator::Worker::spawn(
        db.clone(),
        snapshots.clone(),
        pool.client(),
        generator::Config {
            preparation,
            candidate: Default::default(),
            packing: packing::Config {
                timeout: ae_chain::hyperchain::candidate::Timeout::Disabled,
                window_ms: 3000,
            },
            controls: 8,
            publications: 4,
            queued_transactions: 1000,
            queued_bytes: 1 << 20,
            feed_batch: 16,
            poll_interval: Duration::from_millis(2),
        },
        clock.clone(),
    )
    .unwrap();

    let worker = producer::Worker::spawn(
        importer,
        generator.client(),
        keys.client(),
        producer::Config {
            external_key_work: true,
            ..Default::default()
        },
        producer::SystemClock,
    )
    .unwrap();
    Controller {
        worker,
        generator,
        pool,
        keys,
    }
}
impl Controller {
    fn shutdown(self) {
        let mut report = self.worker.shutdown().unwrap();
        until(|| report.poll());
        assert!(report.status.failure.is_none(), "{:?}", report.status);
        drop(self.generator.shutdown().unwrap());
        self.pool.shutdown().unwrap();
        self.keys.shutdown().unwrap();
    }
}
fn import(importer: &chain::Importer, native: &consensus_fixture::Fixture, index: usize) {
    settle(
        &mut importer
            .import_synced_block(native.blocks[index].encode().unwrap(), WALL)
            .unwrap(),
    )
    .unwrap();
}

#[test]
fn mixed_stratum_pauses_without_restarting_sessions_or_accounting_and_resumes_after_rollback() {
    for index in 0..2 {
        for mode in 0..3 {
            let t = Temp::new();
            let native = consensus_fixture::Fixture::new(index);
            let db = &native.db;
            assert_eq!(db.view().unwrap().identity(), &native.identity);
            assert_eq!(native.rows.len(), native.blocks.len());
            assert_eq!(native.manifest.genesis, native.identity.genesis);
            let importer = native.importer();
            let switch = native.switch as usize;
            for i in 1..switch - 1 {
                import(&importer, &native, i);
            }
            let snapshots =
                ae_storage::snapshots::Owner::start(db.clone(), Default::default()).unwrap();
            let clock = Wall::new(2_000_000_000_000);
            let controller = controller(&t, &native, &importer, snapshots.clone(), clock.clone());
            let miner = match mode {
                0 => production::Miner::Fixed(AccountPublicKey([17; 32])),
                1 => production::Miner::Managed(controller.keys.client()),
                _ => production::Miner::Coordinated(controller.worker.client()),
            };
            let mut config = inputs(&importer);
            config.clock = clock.clone();
            let mut production = production::Inputs::new(
                snapshots.clone(),
                AccountPublicKey([17; 32]),
                AccountPublicKey([9; 32]),
            );
            production.miner = miner;
            config.production = Some(production);
            let owner = owner(db, config);
            let accounting = owner.client();
            let client = accounting.mining().unwrap();
            let services = services::Owner::new(services::Config {
                retained_reply_bytes: 2048,
                ..Default::default()
            })
            .unwrap();
            let service = services.client();
            let connection = registered(&service);
            let mut pressure = vec![];
            while let Ok(view) = service.registered_connections() {
                pressure.push(view);
            }
            client.attach_production(service.clone()).unwrap();
            until(|| client.production_status().unwrap().waiting_broadcast);
            let original = latest(&client, 1);
            let epoch = client.info().unwrap().epoch;
            let target = original.candidate.work().unwrap().block_target;
            let share = Input {
                account: "ak_miner".into(),
                target,
                hash: Hash256([88; 32]),
                solution: None,
            };
            let accepted_id = accepted(&accounting, &share);
            // Share-only ingress retains its last receipt in metadata and
            // its durable accounting record, without a pending solution row.
            let receipt = db
                .stratum(Default::default())
                .unwrap()
                .ingress(Default::default())
                .unwrap()
                .last()
                .cloned()
                .unwrap();
            assert_eq!(receipt.id, accepted_id);
            let share_key = ae_stratum::accounting::key(
                ae_stratum::accounting::Table::Shares,
                receipt.share_key.to_be_bytes(),
            );
            let saved_share = || {
                db.stratum(Default::default())
                    .unwrap()
                    .query(|tx| tx.get(&share_key))
                    .unwrap()
                    .unwrap()
            };
            let before = saved_share();
            assert!(client.get(accepted_id).unwrap().is_none());
            import(&importer, &native, switch - 1);
            until(|| client.production_status().unwrap().waiting_for_consensus);
            until(|| client.production_status().unwrap().preparing.is_none());
            assert!(client.info().unwrap().active.is_empty());
            assert_eq!(client.info().unwrap().epoch, epoch);
            assert!(client.production_status().unwrap().running);
            assert!(!accounting.is_closed());
            assert!(!client.production_status().unwrap().waiting_broadcast);
            let retries = client.production_status().unwrap().retries;
            drop(pressure);
            thread::sleep(Duration::from_millis(35));
            assert_eq!(client.production_status().unwrap().retries, retries);
            assert_eq!(client.production_status().unwrap().broadcasts, 0);
            assert!(connection.next_notification().unwrap().is_none());
            let stale = input(&original.candidate, &first());
            let late_id = accepted(&accounting, &stale);
            assert_eq!(
                done(&client, late_id).state,
                journal::State::Done(journal::Outcome::Inactive)
            );
            assert_eq!(saved_share(), before);
            import(&importer, &native, switch);
            assert!(client.production_status().unwrap().waiting_for_consensus);
            clock.set(2_000_000_100_000);
            db.rollback(
                rollback::Target::Height((switch - 2) as u64),
                Default::default(),
            )
            .unwrap();
            let resumed = latest(&client, 2);
            assert_ne!(resumed.candidate.hash(), original.candidate.hash());
            assert_eq!(resumed.candidate.header().beneficiary, [9; 32]);
            assert_eq!(client.info().unwrap().epoch, epoch);
            until(|| client.production_status().unwrap().broadcasts == 1);
            let notification = connection.next_notification().unwrap().unwrap();
            assert!(
                matches!(&*notification, session::Chain::Block(work) if work == &resumed.candidate.work().unwrap())
            );
            assert!(!client.production_status().unwrap().waiting_for_consensus);
            assert_eq!(saved_share(), before);
            assert_eq!(
                done(&client, late_id).state,
                journal::State::Done(journal::Outcome::Inactive)
            );
            let report = owner.shutdown();
            assert!(report.failure.is_none(), "{:?}", report.failure);
            assert_eq!(snapshots.live_snapshots(), 0);
            drop(notification);
            let _ = services.shutdown();
            controller.shutdown();
            stop(importer);
        }
    }
}

#[test]
fn mixed_stratum_retains_cancelled_preparation_until_it_finishes_before_resuming() {
    let native = consensus_fixture::Fixture::new(0);
    let importer = native.importer();
    let db = &native.db;
    let snapshots = ae_storage::snapshots::Owner::start(db.clone(), Default::default()).unwrap();
    let clock = Wall::new(2_000_000_000_000);
    let (release, wait) = mpsc::channel();
    *clock.gate.lock().unwrap() = Some(wait);
    let config = production::Inputs::new(
        snapshots.clone(),
        AccountPublicKey([17; 32]),
        AccountPublicKey([9; 32]),
    );
    let mut worker =
        production::Worker::new(&importer.stratum_admitter(), config, clock.clone()).unwrap();
    let services = services::Owner::new(Default::default()).unwrap();
    worker.shared.attach(services.client()).unwrap();
    let mut writer = storage::Writer::start(db.clone(), Default::default()).unwrap();
    let epoch = writer.begin_mining(Default::default()).unwrap();
    let frame = writer.refresh_work(&epoch, Default::default()).unwrap();
    worker
        .tick(&mut writer, &epoch, Default::default(), frame, true)
        .unwrap();
    until(|| clock.gate.lock().unwrap().is_none());
    let original = worker.shared.status().preparing.unwrap();
    import(&importer, &native, 1);
    let frame = writer.refresh_work(&epoch, Default::default()).unwrap();
    worker
        .tick(&mut writer, &epoch, Default::default(), frame, true)
        .unwrap();
    assert!(worker.shared.status().waiting_for_consensus);
    assert_eq!(worker.shared.status().preparing, Some(original));
    assert_eq!(worker.shared.status().published, 0);
    assert_eq!(snapshots.live_snapshots(), 0);
    db.rollback(rollback::Target::Height(0), Default::default())
        .unwrap();
    let frame = writer.refresh_work(&epoch, Default::default()).unwrap();
    worker
        .tick(&mut writer, &epoch, Default::default(), frame, true)
        .unwrap();
    assert!(!worker.shared.status().waiting_for_consensus);
    assert_eq!(worker.shared.status().preparing, Some(original));
    release.send(()).unwrap();
    until(|| worker.task_finished());
    let frame = writer.refresh_work(&epoch, Default::default()).unwrap();
    worker
        .tick(&mut writer, &epoch, Default::default(), frame, true)
        .unwrap();
    assert_ne!(worker.shared.status().preparing, Some(original));
    assert_eq!(worker.shared.status().stale, 1);
    assert_eq!(worker.shared.status().published, 0);
    until(|| {
        let frame = writer.refresh_work(&epoch, Default::default()).unwrap();
        worker
            .tick(&mut writer, &epoch, Default::default(), frame, true)
            .unwrap();
        worker.shared.status().published == 1
    });
    let report = worker.finish();
    assert!(!report.status.running);
    assert!(report.last_preparation.unwrap().is_ok());
    assert_eq!(snapshots.live_snapshots(), 0);
    drop(writer);
    let _ = services.shutdown();
    stop(importer);
}
