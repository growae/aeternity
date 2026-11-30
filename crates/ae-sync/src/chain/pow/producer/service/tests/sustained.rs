use super::*;
use std::collections::VecDeque;

#[test]
fn sustained_reorganization_fences_pool_mutations_from_a_displaced_candidate_parent() {
    let mut node = Node::new();
    drop(node.generator.take().unwrap().shutdown().unwrap());
    let key = node.db.view().unwrap().status().tip.unwrap();
    node.push(1);
    let pool = node.pool.as_ref().unwrap().client();
    let mut controller = chain::on_demand::runtime::Controller::new(
        &node.importer,
        node._snapshots.clone(),
        pool.clone(),
        node.keys(),
        Arc::new(generator::SystemClock),
        chain::on_demand::runtime::Config::new(node.payer.public_key()),
    )
    .unwrap();
    let micro = controller.execute(chain::on_demand::control::Command::Micro);
    assert!(micro.command.result.is_ok(), "{:?}", micro.command.result);
    drop(controller.retire());
    let captured = node._snapshots.view().unwrap();
    let parent = captured.value.status().tip.unwrap();
    let hash = node.transaction(1).hash();
    assert_eq!(captured.value.location(hash).unwrap(), Some(parent));
    let builder = node
        .importer
        .pow_preparation(node._snapshots.clone(), Default::default())
        .unwrap();
    let prepared = builder
        .start(
            chain::pow::preparation::Request {
                parent: key,
                miner: node.keys().info().keys.candidate,
                beneficiary: node.payer.public_key(),
                release_info: 0,
            },
            Arc::new(generator::SystemClock),
        )
        .unwrap()
        .wait()
        .unwrap()
        .result
        .unwrap();
    let mut header = prepared.header;
    ae_consensus::on_demand::seal(&mut header);
    let mut ticket = node
        .importer
        .import_created_key(header, u64::MAX - 600_000, None)
        .unwrap();
    let mut result = None;
    until(|| {
        result = ticket.try_result();
        result.is_some()
    });
    assert!(result.unwrap().is_ok());
    let current = node.db.view().unwrap();
    assert!(!current.is_canonical(parent).unwrap());
    assert!(current.is_canonical(key).unwrap());
    assert_eq!(current.location(hash).unwrap(), None);
    let before = pool.inspect(hash).unwrap().wait().unwrap().value;
    assert!(matches!(
        pool.candidate_at_canonical(
            captured.value.clone(),
            parent,
            1_000_000,
            Default::default(),
            Default::default(),
        )
        .unwrap()
        .wait(),
        Err(pool::worker::Error::Service(pool::Failure::Repository(
            repo::Error::Conflict
        )))
    ));
    let failure = pool::FailedTransaction {
        hash,
        reason: "tx_nonce_already_used_for_account".into(),
        tuple: false,
    };
    assert_eq!(
        pool.record_failures_at(parent, vec![failure.clone()])
            .unwrap()
            .wait()
            .unwrap(),
        vec![false]
    );
    let after = pool.inspect(hash).unwrap().wait().unwrap().value;
    assert_eq!(before.expires, after.expires);
    assert_eq!(after.failures, 0);
    // A canonical ancestor remains a valid packing parent. Historical reads
    // retain their existing behavior independently of this production fence.
    assert_eq!(
        pool.candidate_at_canonical(
            captured.value.clone(),
            key,
            1_000_000,
            Default::default(),
            Default::default(),
        )
        .unwrap()
        .wait()
        .unwrap()
        .transactions
        .iter()
        .map(|tx| tx.hash())
        .collect::<Vec<_>>(),
        vec![hash]
    );
    assert_eq!(
        pool.record_failures_at(current.status().tip.unwrap(), vec![failure])
            .unwrap()
            .wait()
            .unwrap(),
        vec![true]
    );
}

#[test]
fn sustained_funded_local_production_retains_transactions_after_key_depth() {
    funded_production(false);
}

#[test]
fn sustained_cuckoo_funded_local_production_retains_transactions_after_key_depth() {
    funded_production(true);
}

fn funded_production(cuckoo: bool) {
    for strict in [false, true] {
        // This isolated 15-bit chain targets 100 ms blocks. Using the
        // mainnet three-minute rate makes sustained retargeting outgrow the
        // bounded test deadline even while the solver progresses normally.
        let node = Node::with_cuckoo_rate(
            cuckoo,
            Default::default(),
            ae_consensus::target::MineRate::Integer(100.into()),
        );
        let mut config = node.config();
        config.strictly_follow_top = strict;
        let mut mining = producer::mining::Config::new(node.payer.public_key());
        if cuckoo {
            mining.edge_bits = ae_consensus::cuckoo::EdgeBits::new(15).unwrap();
            mining.instances[0].repeats = 64;
            mining.instances[0].worker.solver.memory_bytes = 16 * 1024 * 1024;
        }
        let worker = producer::Worker::spawn_with_mining(
            &node.importer,
            node.generator(),
            node.keys(),
            config,
            producer::SystemClock,
            producer::mining::Inputs {
                snapshots: node._snapshots.clone(),
                config: mining,
                clock: Arc::new(generator::SystemClock),
            },
        )
        .unwrap();
        let client = worker.client();
        let mut recent = VecDeque::new();
        for nonce in 1..=24 {
            node.push(nonce);
            let hash = node.transaction(nonce).hash();
            let deadline = Instant::now() + Duration::from_secs(10);
            loop {
                for output in outputs(&client) {
                    let message = match &output.completion {
                        producer::Completion::Admitted { hash, result, .. } => {
                            Some(format!("micro {hash:?} {result:?}"))
                        }
                        producer::Completion::Mining(done) => match done.as_ref() {
                            producer::mining::Completion::Admitted { hash, result, .. } => {
                                Some(format!("key {hash:?} {result:?}"))
                            }
                            _ => None,
                        },
                        _ => None,
                    };
                    if let Some(message) = message {
                        recent.push_back(message);
                        if recent.len() > 16 {
                            recent.pop_front();
                        }
                    }
                }
                let view = node.db.view().unwrap();
                let top = view.require_block(view.status().tip.unwrap()).unwrap();
                if let Some(location) = view.location(hash).unwrap() {
                    let micro = view.require_block(location).unwrap();
                    if top.header().common().height >= micro.header().common().height + 4 {
                        break;
                    }
                }
                assert!(
                    Instant::now() < deadline && client.status().failure.is_none(),
                    "strict={strict} nonce={nonce} tip={:?}; producer={:?}; generator={:?}; pool={:?}; recent={recent:?}",
                    top.header(),
                    client.status(),
                    node.generator().status(),
                    node.pool.as_ref().unwrap().client().info()
                );
                std::thread::sleep(Duration::from_millis(2));
            }
        }
        let mut report = worker.shutdown().unwrap();
        until(|| report.poll());
        assert!(report.status.failure.is_none(), "{:?}", report.status);
        let view = node.db.view().unwrap();
        for nonce in 1..=24 {
            assert!(
                view.location(node.transaction(nonce).hash())
                    .unwrap()
                    .is_some()
            );
        }
    }
}
