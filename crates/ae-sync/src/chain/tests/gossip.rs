use super::*;
use ae_chain::{
    block::Light,
    gossip::{self, Fragment, Precheck, PreparationError, Settings},
};
fn settings() -> Settings {
    Settings {
        now_ms: NOW,
        micro_cycle_ms: 3000,
        gossip_depth: 5,
    }
}

#[tokio::test]
async fn light_block_from_missing_or_local_pool_transaction_executes_and_commits() {
    for local in [false, true] {
        let node = crate::test_support::Node::new();
        let network = NetworkProfile::mainnet();
        let importer = Importer::new(
            node.db.clone(),
            fixtures::execution(&network),
            fixtures::rules(node.db.view().unwrap().identity().genesis),
            Default::default(),
        )
        .unwrap();
        let blocks = fixtures::blocks(&network);
        let Block::Micro(micro) = &blocks[1] else {
            panic!()
        };
        let light = Light::from_micro(micro);
        assert_eq!(
            gossip::precheck_stored(&node.db.view().unwrap(), &light.header, settings()),
            Err(PreparationError::Gossip(gossip::Error::PreviousKeyMissing))
        );
        within(
            importer
                .import_block(blocks[0].encode().unwrap(), NOW)
                .unwrap()
                .wait(),
        )
        .await
        .unwrap();
        if local {
            node.client()
                .push(
                    Arc::new(micro.transactions[0].clone()),
                    ae_mempool::pool::Event::Created,
                    false,
                )
                .unwrap()
                .wait()
                .unwrap();
        }
        let stored = node.db.pool_view().unwrap();
        assert_eq!(
            gossip::precheck_stored(stored.chain(), &light.header, settings()).unwrap(),
            Precheck::Assemble
        );
        let fragment = Fragment::lookup::<PreparationError>(light.clone(), |h| {
            stored
                .transaction(Hash256(h.try_into().unwrap()))
                .map_err(Into::into)
        })
        .unwrap();
        assert_eq!(fragment.missing().count(), usize::from(!local));
        let filled = fragment
            .fill(if local {
                vec![]
            } else {
                micro.transactions.clone()
            })
            .unwrap();
        assert_eq!(&filled, micro);
        drop(stored);
        let report = within(
            importer
                .import_block(Block::Micro(filled).encode().unwrap(), NOW)
                .unwrap()
                .wait(),
        )
        .await
        .unwrap();
        assert_eq!(report.accepted.len(), 1);
        assert!(matches!(
            report.accepted[0].outcome,
            Outcome::Committed { revision: 3 }
        ));
        let stored = node.db.pool_view().unwrap();
        assert_eq!(stored.chain().status().tip, Some(blocks[1].hash().unwrap()));
        assert_eq!(
            stored
                .transaction(micro.transactions[0].hash())
                .unwrap()
                .unwrap(),
            micro.transactions[0]
        );
        assert_eq!(
            gossip::precheck_stored(stored.chain(), &light.header, settings()).unwrap(),
            Precheck::Known
        );
        // Known headers do not authorize replacing a body that fails its root.
        let mut corrupt = micro.clone();
        corrupt.transactions.clear();
        drop(stored);
        let failure = within(
            importer
                .import_block(Block::Micro(corrupt).encode().unwrap(), NOW)
                .unwrap()
                .wait(),
        )
        .await
        .unwrap_err();
        assert!(matches!(
            failure.error,
            Error::Validation {
                operational: false,
                ..
            }
        ));
        assert_eq!(node.db.view().unwrap().status().revision, 3);
        importer.stop();
        importer.join().await;
    }
}
#[tokio::test]
async fn standalone_gossip_import_uses_gossip_policy_and_shared_job_quota() {
    let mut config = Config {
        jobs: 1,
        ..Default::default()
    };
    config.ledger.policy.gossip_depth = 0;
    let (_temp, importer) = setup(config);
    let blocks = fixtures::blocks(&NetworkProfile::mainnet());
    let ticket = importer
        .import_block(blocks[0].encode().unwrap(), NOW)
        .unwrap();
    assert_eq!(importer.available().0, 0);
    assert!(matches!(
        importer.import_block(blocks[0].encode().unwrap(), NOW),
        Err(Error::Busy)
    ));
    within(ticket.wait()).await.unwrap();
    for block in &blocks[1..3] {
        within(
            importer
                .import_block(block.encode().unwrap(), NOW)
                .unwrap()
                .wait(),
        )
        .await
        .unwrap();
    }
    assert_eq!(importer.available(), (1, 128 << 20));
    let Block::Micro(mut stale) = blocks[1].clone() else {
        panic!()
    };
    stale.header.time += 1;
    let error = within(
        importer
            .import_block(Block::Micro(stale).encode().unwrap(), NOW)
            .unwrap()
            .wait(),
    )
    .await
    .unwrap_err();
    assert!(matches!(error.error, Error::Policy { height: 1, top: 2 }));
    assert_eq!(importer.context.db.view().unwrap().status().revision, 4);
    importer.stop();
    importer.join().await;
    assert!(matches!(
        importer.import_block(vec![], NOW),
        Err(Error::Closed)
    ));
}
#[tokio::test]
async fn standalone_gossip_uncertain_commit_quarantines_generation_import_too() {
    let (_temp, mut importer) = setup(Default::default());
    Arc::get_mut(&mut importer.context).unwrap().commit_hook = Some(Arc::new(|db, update| {
        db.commit(update)?;
        Err(repository::Error::Backend(
            "lost gossip acknowledgment".into(),
        ))
    }));
    let blocks = fixtures::blocks(&NetworkProfile::mainnet());
    let error = within(
        importer
            .import_block(blocks[0].encode().unwrap(), NOW)
            .unwrap()
            .wait(),
    )
    .await
    .unwrap_err();
    assert_eq!(
        error.error,
        Error::CommitUncertain {
            hash: blocks[0].hash().unwrap(),
            error: repository::Error::Backend("lost gossip acknowledgment".into())
        }
    );
    assert_eq!(importer.recovery_reason(), Some(error.error));
    assert_eq!(
        importer.context.db.view().unwrap().status().tip,
        Some(blocks[0].hash().unwrap())
    );
    assert!(matches!(
        importer.import(
            packet(&blocks[2], &[blocks[1].clone()], Direction::Backward),
            blocks[2].hash().unwrap(),
            Direction::Backward,
            NOW
        ),
        Err(Error::RecoveryRequired)
    ));
    importer.stop();
    importer.join().await;
}

#[tokio::test]
async fn resilience_lost_acknowledgment_quarantines_all_shared_import_paths() {
    use ae_chain::resilience::{Config, Event};
    for panic in [false, true] {
        let (_temp, mut importer) = setup(Default::default());
        Arc::get_mut(&mut importer.context).unwrap().policy_hook =
            Some(Arc::new(move |db, event, config| {
                db.update_resilience(event, config)?;
                if panic {
                    panic!("policy worker after publication");
                }
                Err(repository::Error::Backend(
                    "policy acknowledgment lost".into(),
                ))
            }));
        let config = Config {
            depth: 1,
            from_start: false,
        };
        let error = within(importer.policy(Event::Synced, config))
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            Error::WorkerPanicked | Error::PolicyUncertain { .. }
        ));
        assert!(
            importer
                .context
                .db
                .view()
                .unwrap()
                .resilience()
                .state
                .synchronized()
        );
        assert_eq!(importer.recovery_reason(), Some(error.clone()));
        let blocks = fixtures::blocks(&NetworkProfile::mainnet());
        assert!(matches!(
            importer.import_block(blocks[0].encode().unwrap(), NOW),
            Err(Error::RecoveryRequired)
        ));
        assert!(matches!(
            importer.import(
                packet(&blocks[0], &[], Direction::Backward),
                blocks[0].hash().unwrap(),
                Direction::Backward,
                NOW
            ),
            Err(Error::RecoveryRequired)
        ));
        assert_eq!(
            within(importer.policy(Event::ConfigChanged, config)).await,
            Err(Error::RecoveryRequired)
        );
        assert_eq!(importer.recovery_reason(), Some(error));
        importer.stop();
        importer.join().await;
    }
}

#[tokio::test]
async fn captured_height_reloads_between_light_check_and_admission_without_partial_commit() {
    use ae_chain::gossip::height::{Binding, Numeric, ReadError};
    use std::sync::atomic::AtomicUsize;
    let mode = Arc::new(AtomicUsize::new(0));
    let calls = Arc::new(AtomicUsize::new(0));
    let selected = mode.clone();
    let count = calls.clone();
    let source = Binding::new(Arc::new(move || {
        count.fetch_add(1, Ordering::SeqCst);
        match selected.load(Ordering::SeqCst) {
            0 => Ok(Numeric::from(5)),
            1 => Ok(Numeric::integer((-1).into())),
            2 => Err(ReadError::Arithmetic),
            _ => Err(ReadError::Expansion("selected setup failure".into())),
        }
    }));
    let (_temp, importer) = setup(Config {
        gossip_height: Some(source.clone()),
        ..Default::default()
    });
    let blocks = fixtures::blocks(&NetworkProfile::mainnet());
    within(
        importer
            .import_block(blocks[0].encode().unwrap(), NOW)
            .unwrap()
            .wait(),
    )
    .await
    .unwrap();
    calls.store(0, Ordering::SeqCst);
    let view = importer.context.db.view().unwrap();
    let before = view.status();
    let roots = view.require_record(before.tip.unwrap()).unwrap().roots;
    assert_eq!(
        gossip::precheck_stored_with_height(&view, &blocks[1].header(), settings(), Some(&source)),
        Ok(Precheck::Assemble)
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    drop(view);
    for state in [1, 2, 3] {
        mode.store(state, Ordering::SeqCst);
        let failure = within(
            importer
                .import_block(blocks[1].encode().unwrap(), NOW)
                .unwrap()
                .wait(),
        )
        .await
        .unwrap_err();
        match state {
            1 => assert!(matches!(failure.error, Error::Policy { height: 1, top: 1 })),
            2 => assert_eq!(failure.error, Error::GossipHeight(ReadError::Arithmetic)),
            _ => assert_eq!(
                failure.error,
                Error::GossipHeight(ReadError::Expansion("selected setup failure".into()))
            ),
        }
        let view = importer.context.db.view().unwrap();
        assert_eq!(view.status(), before);
        assert_eq!(
            view.require_record(before.tip.unwrap()).unwrap().roots,
            roots
        );
        assert_eq!(importer.recovery_reason(), None);
    }
    assert_eq!(calls.load(Ordering::SeqCst), 4);
    mode.store(0, Ordering::SeqCst);
    within(
        importer
            .import_block(blocks[1].encode().unwrap(), NOW)
            .unwrap()
            .wait(),
    )
    .await
    .unwrap();
    mode.store(2, Ordering::SeqCst);
    let read_count = calls.load(Ordering::SeqCst);
    assert_eq!(
        gossip::precheck_stored_with_height(
            &importer.context.db.view().unwrap(),
            &blocks[1].header(),
            settings(),
            Some(&source)
        ),
        Ok(Precheck::Known)
    );
    within(
        importer
            .import_block(blocks[1].encode().unwrap(), NOW)
            .unwrap()
            .wait(),
    )
    .await
    .unwrap();
    // Generation import is Sync: its separate resilience policy never reads
    // the failing gossip callback, including the already-known micro prefix.
    within(
        importer
            .import(
                packet(&blocks[2], &[blocks[1].clone()], Direction::Backward),
                blocks[2].hash().unwrap(),
                Direction::Backward,
                NOW,
            )
            .unwrap()
            .wait(),
    )
    .await
    .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), read_count);
    assert_eq!(
        importer.context.db.view().unwrap().status().tip,
        Some(blocks[2].hash().unwrap())
    );
    importer.stop();
    importer.join().await;
}

#[tokio::test]
async fn final_height_read_waits_for_pow_context_and_skips_known_and_sync() {
    use ae_chain::gossip::height::{Binding, ReadError};
    use std::sync::atomic::AtomicUsize;
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let source = Binding::new(Arc::new(move || {
        count.fetch_add(1, Ordering::SeqCst);
        Err(ReadError::Arithmetic)
    }));
    let (_temp, importer) = setup(Default::default());
    let network = NetworkProfile::mainnet();
    let owned = fixtures::execution(&network);
    let blocks = fixtures::blocks(&network);
    let mut rules = fixtures::rules(importer.context.db.view().unwrap().identity().genesis);
    rules.admission.now_ms = NOW;
    let view = importer.context.db.view().unwrap();
    let before = view.status();
    let mut checkpoint = rules.clone();
    checkpoint.checkpoints.insert(1, Hash256::ZERO);
    let error = owned
        .with_config(|config| {
            ledger::prepare_observed_with_height(
                &view,
                &blocks[0],
                config,
                &checkpoint,
                Default::default(),
                None,
                Some(&source),
            )
        })
        .err()
        .unwrap();
    assert!(matches!(error, ledger::InsertError::Key(e)
        if matches!(*e, ae_chain::key::Error::Header(ae_consensus::headers::Error::Checkpoint))));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(importer.context.db.view().unwrap().status(), before);
    drop(view);
    within(
        importer
            .import_block(blocks[0].encode().unwrap(), NOW)
            .unwrap()
            .wait(),
    )
    .await
    .unwrap();
    let view = importer.context.db.view().unwrap();
    let before = view.status();
    let roots = view.require_record(before.tip.unwrap()).unwrap().roots;
    let mut invalid = Vec::new();
    for mode in 0..4 {
        let Block::Micro(mut m) = blocks[1].clone() else {
            panic!()
        };
        match mode {
            0 => m.header.common.previous_hash = [71; 32],
            1 => m.header.common.previous_key_hash = [72; 32],
            2 => m.header.common.height += 1,
            _ => m.header.signature = [0; 64],
        }
        invalid.push(Block::Micro(m));
    }
    for (index, block) in invalid.iter().enumerate() {
        let error = owned
            .with_config(|config| {
                ledger::prepare_observed_with_height(
                    &view,
                    block,
                    config,
                    &rules,
                    Default::default(),
                    None,
                    Some(&source),
                )
            })
            .err()
            .unwrap();
        if index <= 1 {
            assert!(matches!(error, ledger::InsertError::Repository(_)));
        } else {
            assert!(matches!(error, ledger::InsertError::Micro(e)
                if matches!(*e, ae_chain::execution::Error::Header(_))));
        }
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
    let error = owned
        .with_config(|config| {
            ledger::prepare_observed_with_height(
                &view,
                &blocks[1],
                config,
                &rules,
                Default::default(),
                None,
                Some(&source),
            )
        })
        .err()
        .unwrap();
    assert!(matches!(
        error,
        ledger::InsertError::GossipHeight(ReadError::Arithmetic)
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let duplicate = owned
        .with_config(|config| {
            ledger::prepare_observed_with_height(
                &view,
                &blocks[0],
                config,
                &rules,
                Default::default(),
                None,
                Some(&source),
            )
        })
        .err()
        .unwrap();
    assert!(matches!(
        duplicate,
        ledger::InsertError::Repository(repository::Error::AlreadyPresent)
    ));
    let mut sync = ledger::Limits::default();
    sync.policy.origin = ledger::Origin::Sync;
    let update = owned
        .with_config(|config| {
            ledger::prepare_observed_with_height(
                &view,
                &blocks[1],
                config,
                &rules,
                sync,
                None,
                Some(&source),
            )
        })
        .unwrap();
    drop(update); // Successful preparation alone never publishes.
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(view.status(), before);
    assert_eq!(
        view.require_record(before.tip.unwrap()).unwrap().roots,
        roots
    );
    drop(view);
    importer.stop();
    importer.join().await;
}
