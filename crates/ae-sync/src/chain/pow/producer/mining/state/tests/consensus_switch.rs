use super::*;
use crate::test_support::consensus_switch::Fixture;
use ae_protocol::ConsensusAlgorithm;
use std::sync::mpsc;

struct Release(Option<mpsc::Sender<()>>);
impl Drop for Release {
    fn drop(&mut self) {
        if let Some(send) = self.0.take() {
            let _ = send.send(());
        }
    }
}

#[tokio::test]
async fn restarted_importer_starts_on_demand_work_and_rejects_stratum_after_activation() {
    for index in 0..2 {
        let fixture = Fixture::new(index);
        let importer = fixture.importer();
        for block in &fixture.blocks[1..=fixture.switch as usize] {
            importer
                .import_block(block.encode().unwrap(), WALL)
                .unwrap()
                .wait()
                .await
                .unwrap();
        }
        importer.stop();
        importer.join().await;
        drop(importer);
        let importer = fixture.importer();
        let snapshots = snapshots::Owner::start(fixture.db.clone(), Default::default()).unwrap();
        let Block::Key(next) = &fixture.blocks[fixture.switch as usize + 1] else {
            panic!()
        };
        let builder = importer
            .stratum_builder(snapshots.clone(), Default::default())
            .unwrap();
        let done = builder
            .start(
                preparation::Request {
                    parent: Hash256(next.common.previous_hash),
                    miner: AccountPublicKey(next.miner),
                    beneficiary: AccountPublicKey(next.beneficiary),
                    release_info: 0,
                },
                Arc::new(Clock(next.time)),
            )
            .unwrap()
            .wait()
            .unwrap();
        assert!(matches!(
            crate::chain::pow::stratum::Prepared::from_completion(done),
            Err(crate::chain::pow::stratum::Error::Binding)
        ));
        assert_eq!(snapshots.live_snapshots(), 0);
        let mut mining = ready(&importer, snapshots.clone(), next, configuration(next));
        assert_eq!(mining.algorithm, ConsensusAlgorithm::OnDemand);
        mining.act(&importer, context(next, true, true)).unwrap();
        until(|| {
            mining
                .poll(
                    Hash256(next.common.previous_hash),
                    AccountPublicKey(next.miner),
                    Instant::now(),
                )
                .unwrap();
            mining.output.is_some()
        });
        assert!(matches!(
            mining.take_output(),
            Some(Completion::Searched { selected: true, .. })
        ));
        mining.act(&importer, context(next, true, true)).unwrap();
        let outputs = retire(mining);
        assert!(outputs.iter().any(|o| matches!(o, Completion::Admitted { hash, result: Ok(_), .. } if *hash == fixture.blocks[fixture.switch as usize + 1].hash().unwrap())));
        assert_eq!(snapshots.live_snapshots(), 0);
        importer.stop();
        importer.join().await;
    }
}

#[tokio::test]
async fn switching_waits_for_cpu_receipts_and_join_under_output_pressure_then_reverses_after_rollback()
 {
    let fixture = Fixture::new(1);
    let importer = fixture.importer();
    let snapshots = snapshots::Owner::start(fixture.db.clone(), Default::default()).unwrap();
    let Block::Key(mut first) = fixture.blocks[1].clone() else {
        panic!()
    };
    let Block::Key(next) = &fixture.blocks[fixture.switch as usize] else {
        panic!()
    };
    first.beneficiary = next.beneficiary;
    let mut mining = ready(&importer, snapshots.clone(), &first, configuration(&first));
    assert_eq!(mining.algorithm, ConsensusAlgorithm::Cuckoo);
    let old_worker = mining.cpus[0]
        .worker
        .as_ref()
        .unwrap()
        .client()
        .status()
        .worker;
    let (entered, wait) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    let release = Release(Some(release));
    mining.cpus[0].worker.as_ref().unwrap().on_start(move || {
        entered.send(()).unwrap();
        resume.recv_timeout(Duration::from_secs(10)).unwrap();
    });
    mining.act(&importer, context(&first, true, true)).unwrap();
    wait.recv_timeout(Duration::from_secs(10)).unwrap();
    let ticket = mining.cpus[0].job.as_ref().unwrap().ticket.clone();
    for block in &fixture.blocks[1..fixture.switch as usize] {
        importer
            .import_block(block.encode().unwrap(), WALL)
            .unwrap()
            .wait()
            .await
            .unwrap();
    }
    mining.invalidate().unwrap();
    mining.clock = Arc::new(Clock(next.time));
    mining.act(&importer, context(next, true, true)).unwrap();
    until(|| {
        mining
            .poll(
                Hash256(next.common.previous_hash),
                AccountPublicKey(next.miner),
                Instant::now(),
            )
            .unwrap();
        matches!(mining.output, Some(Completion::Prepared { .. }))
    });
    let Some(Completion::Prepared {
        result: Ok(candidate),
        used: true,
        ..
    }) = mining.take_output()
    else {
        panic!()
    };
    assert_eq!(candidate.algorithm, ConsensusAlgorithm::OnDemand);
    assert_eq!(candidate.header.common.height, fixture.switch);
    mining.act(&importer, context(next, true, true)).unwrap();
    assert!(mining.switching);
    for _ in 0..4 {
        mining
            .poll(
                Hash256(next.common.previous_hash),
                AccountPublicKey(next.miner),
                Instant::now(),
            )
            .unwrap();
        mining.act(&importer, context(next, true, true)).unwrap();
        assert!(mining.output.is_none());
        assert!(ticket.try_result().is_none());
        assert_eq!(
            mining.cpus[0]
                .worker
                .as_ref()
                .unwrap()
                .client()
                .status()
                .worker,
            old_worker
        );
    }
    drop(release);
    let original = ticket.blocking_wait();
    assert!(original.result.is_err());
    until(|| {
        mining
            .poll(
                Hash256(next.common.previous_hash),
                AccountPublicKey(next.miner),
                Instant::now(),
            )
            .unwrap();
        mining.output.is_some()
    });
    let Some(Completion::Searched {
        result,
        selected: false,
        ..
    }) = mining.take_output()
    else {
        panic!()
    };
    assert!(Arc::ptr_eq(&result, &original));
    until(|| {
        mining
            .poll(
                Hash256(next.common.previous_hash),
                AccountPublicKey(next.miner),
                Instant::now(),
            )
            .unwrap();
        mining.output.is_some()
    });
    assert!(
        matches!(&mining.output, Some(Completion::Joined(status)) if status.worker == old_worker && !status.running && status.completed == 1)
    );
    // A finished old thread still has an unobserved output. Do not replace it.
    mining.act(&importer, context(next, true, true)).unwrap();
    assert!(mining.cpus.iter().all(|c| c.worker.is_none()));
    mining.take_output();
    mining.act(&importer, context(next, true, true)).unwrap();
    assert_eq!(mining.algorithm, ConsensusAlgorithm::OnDemand);
    assert!(!mining.switching);
    assert_ne!(
        mining.cpus[0]
            .worker
            .as_ref()
            .unwrap()
            .client()
            .status()
            .worker,
        old_worker
    );
    until(|| {
        mining
            .poll(
                Hash256(next.common.previous_hash),
                AccountPublicKey(next.miner),
                Instant::now(),
            )
            .unwrap();
        mining.output.is_some()
    });
    assert!(matches!(
        mining.take_output(),
        Some(Completion::Searched { selected: true, .. })
    ));
    mining.act(&importer, context(next, true, true)).unwrap();
    until(|| {
        mining
            .poll(
                Hash256(next.common.previous_hash),
                AccountPublicKey(next.miner),
                Instant::now(),
            )
            .unwrap();
        mining.output.is_some()
    });
    let Some(Completion::Admitted {
        hash,
        result: Ok(_),
        ..
    }) = mining.take_output()
    else {
        panic!()
    };
    assert_eq!(
        hash,
        fixture.blocks[fixture.switch as usize].hash().unwrap()
    );
    assert_eq!(
        fixture
            .db
            .view()
            .unwrap()
            .require_block(hash)
            .unwrap()
            .encode()
            .unwrap(),
        fixture.blocks[fixture.switch as usize].encode().unwrap()
    );
    fixture
        .db
        .rollback(repo::rollback::Target::Height(0), Default::default())
        .unwrap();
    mining.invalidate().unwrap();
    mining.clock = Arc::new(Clock(first.time));
    let mut joined = 0;
    until(|| {
        mining
            .poll(
                Hash256(first.common.previous_hash),
                AccountPublicKey(first.miner),
                Instant::now(),
            )
            .unwrap();
        if matches!(mining.take_output(), Some(Completion::Joined(_))) {
            joined += 1;
        }
        mining.act(&importer, context(&first, false, true)).unwrap();
        mining.algorithm == ConsensusAlgorithm::Cuckoo && !mining.switching
    });
    assert_eq!(joined, 1);
    assert!(mining.cpus.iter().all(|cpu| cpu.job.is_none()));
    retire(mining);
    assert_eq!(snapshots.live_snapshots(), 0);
    importer.stop();
    importer.join().await;
}
