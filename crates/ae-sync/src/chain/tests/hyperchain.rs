use super::*;
use crate::test_support::hyperchain as fixture;
use std::collections::BTreeSet;

const HC_NOW: u64 = 1_000_000;
struct BeforeInsert {
    inner: Box<dyn super::super::hyperchain::Engine>,
    action: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}
impl super::super::hyperchain::Engine for BeforeInsert {
    fn insert(
        &self,
        block: &Block,
        now: u64,
        admission: super::super::hyperchain::Admission,
        scope: &ae_storage::policy::Scope,
        check: &mut dyn FnMut() -> Result<(), Error>,
        observation: &ae_chain::instrumentation::Insertion,
    ) -> Result<ae_storage::Committed, Error> {
        let action = self.action.lock().unwrap().take();
        if let Some(action) = action {
            action();
        }
        self.inner
            .insert(block, now, admission, scope, check, observation)
    }
}
fn importer(node: &fixture::Node, inputs: fixture::Inputs, config: Config) -> Importer {
    Importer::new_hyperchain(node.db.clone(), node.config.clone(), inputs, config).unwrap()
}

#[tokio::test]
async fn native_finalized_chains_import_in_both_generation_directions() {
    for index in 0..7 {
        for forward in [false, true] {
            let node = fixture::Node::new(index);
            let inputs = fixture::Inputs::default();
            let importer = importer(&node, inputs.clone(), Default::default());
            let (timings, _binding) = super::timing::Timings::bind(node.db.instrumentation());
            let mut leader = node
                .db
                .view()
                .unwrap()
                .require_block(node.config.identity.genesis)
                .unwrap();
            let mut micros = vec![];
            for (i, b) in node.blocks().into_iter().enumerate() {
                if let Block::Micro(_) = b {
                    if forward {
                        let report = within(
                            importer
                                .import(
                                    packet(&leader, std::slice::from_ref(&b), Direction::Forward),
                                    Hash256::ZERO,
                                    Direction::Forward,
                                    HC_NOW,
                                )
                                .unwrap()
                                .wait(),
                        )
                        .await
                        .unwrap();
                        assert_eq!(report.accepted.len(), 1);
                        node.check(i);
                    } else {
                        micros.push(b);
                    }
                } else {
                    let bytes = packet(&b, &micros, Direction::Backward);
                    let report = within(
                        importer
                            .import(
                                bytes.clone(),
                                b.hash().unwrap(),
                                Direction::Backward,
                                HC_NOW,
                            )
                            .unwrap()
                            .wait(),
                    )
                    .await
                    .unwrap();
                    assert_eq!(report.accepted.len(), micros.len() + 1);
                    node.check(i);
                    let duplicate = within(
                        importer
                            .import(bytes, b.hash().unwrap(), Direction::Backward, HC_NOW)
                            .unwrap()
                            .wait(),
                    )
                    .await
                    .unwrap();
                    assert!(
                        duplicate
                            .accepted
                            .iter()
                            .all(|a| a.outcome == Outcome::Present)
                    );
                    let view = node.db.view().unwrap();
                    assert_eq!(
                        view.hyperchain_event(view.status().revision)
                            .unwrap()
                            .unwrap()
                            .context
                            .origin,
                        ae_chain::publication::Origin::Synced
                    );
                    micros.clear();
                    leader = b;
                }
            }
            assert_eq!(inputs.reads.lock().unwrap().len(), 14); // Initial snapshot + 13 new blocks.
            use super::timing::Trace;
            use ae_chain::instrumentation::Stage;
            use ae_chain::publication::Kind;
            let expected: Vec<_> = node
                .blocks()
                .iter()
                .flat_map(|block| match block {
                    Block::Key(_) => vec![
                        Trace::Started(Stage::Insert(Kind::Key)),
                        Trace::Finished(Stage::Insert(Kind::Key), true),
                    ],
                    Block::Micro(_) => vec![
                        Trace::Started(Stage::Insert(Kind::Micro)),
                        Trace::Started(Stage::MicroTransactions),
                        Trace::Finished(Stage::MicroTransactions, true),
                        Trace::Finished(Stage::Insert(Kind::Micro), true),
                    ],
                })
                .collect();
            assert_eq!(timings.take(), expected);
            importer.stop();
            importer.join().await;
        }
    }
}

#[tokio::test]
async fn hc_timing_distinguishes_strict_rejection_late_root_rejection_and_key_rejection() {
    use super::timing::{Timings, Trace};
    use ae_chain::instrumentation::Stage;
    use ae_chain::publication::Kind;
    for mode in 0..3 {
        let node = fixture::Node::new(0);
        let importer = importer(&node, Default::default(), Default::default());
        let all = node.blocks();
        if mode == 2 {
            within(
                importer
                    .import_created_block(all[0].encode().unwrap(), HC_NOW)
                    .unwrap()
                    .wait(),
            )
            .await
            .unwrap();
        }
        let (timings, _binding) = Timings::bind(node.db.instrumentation());
        let mut bad = all[usize::from(mode == 2)].clone();
        let original = bad.header().signature_bytes().unwrap();
        // These deterministic signing seeds belong to hc_finalized_vectors.
        let signer = (12..=14)
            .map(fixture::conductor::signer)
            .find(|key| {
                let signature = key.sign(&original).0;
                match &bad {
                    Block::Micro(m) => m.header.signature == signature,
                    Block::Key(k) => k.seal[..16]
                        .iter()
                        .flat_map(|n| n.to_be_bytes())
                        .eq(signature),
                }
            })
            .unwrap();
        match &mut bad {
            Block::Micro(m) => {
                if mode == 1 {
                    assert!(!m.transactions.is_empty());
                    m.transactions[0] = ae_tx::SignedTransaction::new(
                        m.transactions[0].transaction().clone(),
                        vec![],
                    );
                    let encoded: Vec<_> = m
                        .transactions
                        .iter()
                        .map(ae_tx::SignedTransaction::encode)
                        .collect();
                    m.header.transactions_hash =
                        ae_trie::transaction_root(encoded.iter().map(Vec::as_slice))
                            .unwrap()
                            .0;
                } else {
                    m.header.common.state_hash = [47; 32];
                }
                m.header.signature = signer
                    .sign(&Header::Micro(m.header.clone()).signature_bytes().unwrap())
                    .0;
            }
            Block::Key(k) => {
                k.common.state_hash = [47; 32];
                let signature = signer
                    .sign(&Header::Key(k.clone()).signature_bytes().unwrap())
                    .0;
                for (word, bytes) in k.seal[..16].iter_mut().zip(signature.chunks_exact(4)) {
                    *word = u32::from_be_bytes(bytes.try_into().unwrap());
                }
            }
        }
        let before = node.db.view().unwrap().status();
        let failure = within(
            importer
                .import_created_block(bad.encode().unwrap(), HC_NOW)
                .unwrap()
                .wait(),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(
                failure.error,
                Error::Validation {
                    operational: false,
                    ..
                }
            ),
            "{failure:?}"
        );
        let insert = Stage::Insert(if mode == 2 { Kind::Key } else { Kind::Micro });
        let mut expected = vec![Trace::Started(insert)];
        if mode != 2 {
            expected.extend([
                Trace::Started(Stage::MicroTransactions),
                Trace::Finished(Stage::MicroTransactions, mode == 0),
            ]);
        }
        expected.push(Trace::Finished(insert, false));
        assert_eq!(timings.take(), expected, "mode {mode}");
        assert_eq!(node.db.view().unwrap().status(), before);
        importer.stop();
        importer.join().await;
    }
}

#[tokio::test]
async fn hc_gossip_created_and_duplicate_admission_share_the_durable_owner() {
    let node = fixture::Node::new(6);
    let inputs = fixture::Inputs::default();
    let importer = importer(
        &node,
        inputs.clone(),
        Config {
            jobs: 1,
            ..Default::default()
        },
    );
    assert!(
        Importer::new_hyperchain(
            node.db.clone(),
            node.config.clone(),
            fixture::Inputs::default(),
            Default::default()
        )
        .is_err()
    );
    let genesis = node
        .db
        .view()
        .unwrap()
        .require_block(node.config.identity.genesis)
        .unwrap();
    assert_eq!(
        within(
            importer
                .import_block(genesis.encode().unwrap(), HC_NOW)
                .unwrap()
                .wait()
        )
        .await
        .unwrap()
        .accepted[0]
            .outcome,
        Outcome::Present
    );
    for (i, b) in node.blocks().into_iter().enumerate() {
        let source = node.db.events();
        let cursor = source.cursor();
        let ticket = if i % 2 == 0 {
            importer.import_created_block(b.encode().unwrap(), HC_NOW)
        } else {
            importer.import_block(b.encode().unwrap(), HC_NOW)
        }
        .unwrap();
        assert_eq!(importer.available().0, 0);
        assert!(matches!(
            importer.import_block(b.encode().unwrap(), HC_NOW),
            Err(Error::Busy)
        ));
        within(ticket.wait()).await.unwrap();
        node.check(i);
        let view = node.db.view().unwrap();
        let expected = if i % 2 == 0 {
            ae_chain::publication::Origin::Created
        } else {
            ae_chain::publication::Origin::Received
        };
        let journal = view
            .hyperchain_event(view.status().revision)
            .unwrap()
            .unwrap();
        assert_eq!(journal.context.origin, expected);
        let events = source.after(&cursor, 1).unwrap();
        assert_eq!(events.records.len(), 1);
        assert_eq!(
            events.records[0]
                .effects()
                .filter(|e| matches!(e, ae_chain::publication::Effect::Consensus { .. }))
                .count(),
            journal.events.len()
        );
        if let Block::Micro(mut corrupt) = b.clone()
            && !corrupt.transactions.is_empty()
        {
            corrupt.transactions.clear();
            let failure = within(
                importer
                    .import_block(Block::Micro(corrupt).encode().unwrap(), HC_NOW)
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
            assert_eq!(node.db.view().unwrap().status(), view.status());
        }
    }
    importer.stop();
    importer.join().await;
}

#[tokio::test]
async fn hc_parent_snapshot_failures_and_policy_conflicts_recapture_before_retry() {
    let node = fixture::Node::new(0);
    let inputs = fixture::Inputs::default();
    let importer = importer(&node, inputs.clone(), Default::default());
    let first = node.blocks()[0].clone();
    inputs.fail.store(true, Ordering::Release);
    let failure = within(
        importer
            .import_block(first.encode().unwrap(), HC_NOW)
            .unwrap()
            .wait(),
    )
    .await
    .unwrap_err();
    assert!(matches!(
        failure.error,
        Error::Validation {
            operational: true,
            ..
        }
    ));
    assert_eq!(node.db.view().unwrap().status().revision, 1);
    assert!(!importer.recovery_required());
    inputs.fail.store(false, Ordering::Release);
    let db = node.db.clone();
    inputs.hook(move || {
        db.update_resilience(
            ae_chain::resilience::Event::Start,
            ae_chain::resilience::Config {
                depth: 1,
                from_start: true,
            },
        )
        .unwrap();
    });
    within(
        importer
            .import_block(first.encode().unwrap(), HC_NOW)
            .unwrap()
            .wait(),
    )
    .await
    .unwrap();
    node.check(0);
    let reads = inputs.reads.lock().unwrap().clone();
    assert_eq!(reads.len(), 4);
    assert_eq!(reads[2].0, 1);
    assert_eq!(reads[3].0, 1);
    assert!(reads[3].1 > reads[2].1);
    importer.stop();
    importer.join().await;
}

#[tokio::test]
async fn hc_cancelled_capture_cannot_publish_or_consume_the_next_host_snapshot() {
    let node = fixture::Node::new(0);
    let inputs = fixture::Inputs::default();
    let importer = importer(
        &node,
        inputs.clone(),
        Config {
            jobs: 1,
            ..Default::default()
        },
    );
    let (entered, ready) = tokio::sync::oneshot::channel();
    let (release, resume) = std::sync::mpsc::channel();
    inputs.hook(move || {
        let _ = entered.send(());
        resume.recv_timeout(Duration::from_secs(10)).unwrap();
    });
    let first = node.blocks()[0].clone();
    let ticket = importer
        .import_block(first.encode().unwrap(), HC_NOW)
        .unwrap();
    within(ready).await.unwrap();
    drop(ticket);
    release.send(()).unwrap();
    within(async {
        while importer.available().0 == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert_eq!(node.db.view().unwrap().status().revision, 1);
    within(
        importer
            .import_block(first.encode().unwrap(), HC_NOW)
            .unwrap()
            .wait(),
    )
    .await
    .unwrap();
    node.check(0);
    assert_eq!(inputs.reads.lock().unwrap().len(), 3);
    importer.stop();
    importer.join().await;
}

#[tokio::test]
async fn hc_parent_policy_replacement_closes_the_old_importer_during_capture() {
    let node = fixture::Node::new(0);
    let inputs = fixture::Inputs::default();
    let policy = crate::resilience::Owner::new(node.db.clone(), Default::default()).unwrap();
    let child = policy.start().unwrap();
    let importer = importer(&node, inputs.clone(), Default::default());
    let (entered, ready) = tokio::sync::oneshot::channel();
    let (release, resume) = std::sync::mpsc::channel();
    inputs.hook(move || {
        let _ = entered.send(());
        resume.recv_timeout(Duration::from_secs(10)).unwrap();
    });
    let first = node.blocks()[0].clone();
    let ticket = importer
        .import_block(first.encode().unwrap(), HC_NOW)
        .unwrap();
    within(ready).await.unwrap();
    child.shutdown().unwrap();
    drop(policy);
    let next = crate::resilience::Owner::new(node.db.clone(), Default::default()).unwrap();
    let child = next.start().unwrap();
    assert!(node.db.policy_ready());
    release.send(()).unwrap();
    let failure = within(ticket.wait()).await.unwrap_err();
    assert_eq!(failure.error, Error::Closed);
    assert_eq!(node.db.view().unwrap().status().revision, 1);
    assert_eq!(importer.check_open(), Err(Error::Closed));
    importer.stop();
    importer.join().await;
    drop(importer);
    let fresh = super::hyperchain::importer(&node, inputs, Default::default());
    within(
        fresh
            .import_block(first.encode().unwrap(), HC_NOW)
            .unwrap()
            .wait(),
    )
    .await
    .unwrap();
    node.check(0);
    fresh.stop();
    fresh.join().await;
    child.shutdown().unwrap();
}

#[tokio::test]
async fn hc_forward_key_validation_and_backward_structure_fail_before_any_prefix() {
    let node = fixture::Node::new(0);
    let importer = importer(&node, Default::default(), Default::default());
    let blocks = node.blocks();
    let Block::Key(mut invalid) = blocks[1].clone() else {
        panic!()
    };
    invalid.common.state_hash = [1; 32];
    let failure = within(
        importer
            .import(
                packet(
                    &Block::Key(invalid),
                    &[blocks[0].clone()],
                    Direction::Forward,
                ),
                Hash256::ZERO,
                Direction::Forward,
                HC_NOW,
            )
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
    assert!(failure.progress.unwrap().accepted.is_empty());
    let failure = within(
        importer
            .import(
                packet(&blocks[1], &[blocks[2].clone()], Direction::Backward),
                blocks[1].hash().unwrap(),
                Direction::Backward,
                HC_NOW,
            )
            .unwrap()
            .wait(),
    )
    .await
    .unwrap_err();
    assert_eq!(
        failure.error,
        Error::Generation(generation::Error::NonConsecutive)
    );
    assert!(failure.progress.unwrap().accepted.is_empty());
    assert_eq!(node.db.view().unwrap().status().revision, 1);
    importer.stop();
    importer.join().await;
}

#[tokio::test]
async fn hc_duplicate_between_admission_and_owner_capture_retries_to_present() {
    let node = fixture::Node::new(0);
    let mut importer = importer(&node, Default::default(), Default::default());
    let context = Arc::get_mut(&mut importer.context).unwrap();
    let strategy::Strategy::Hyperchain(hc) = &mut context.strategy else {
        panic!()
    };
    // Move the real engine into a one-shot race adapter, without replacing
    // preparation, publication or the storage owner's acknowledgement path.
    let inner = std::mem::replace(&mut hc.engine, Box::new(Empty));
    let db = node.db.clone();
    let config = node.config.clone();
    let b = node.blocks()[0].clone();
    let first = b.clone();
    hc.engine = Box::new(BeforeInsert {
        inner,
        action: Mutex::new(Some(Box::new(move || {
            let view = db.view().unwrap();
            let mut state = view.hyperchain_checkpoint().unwrap().state;
            let mut host = fixture::Parent::default();
            let update =
                repository::prepare_hyperchain(&view, &b, &config, HC_NOW, &mut state, &mut host)
                    .unwrap();
            db.commit(update).unwrap();
        }))),
    });
    let report = within(
        importer
            .import_block(first.encode().unwrap(), HC_NOW)
            .unwrap()
            .wait(),
    )
    .await
    .unwrap();
    assert_eq!(report.accepted[0].outcome, Outcome::Present);
    node.check(0);
    assert_eq!(node.db.view().unwrap().status().revision, 2);
    importer.stop();
    importer.join().await;
}

#[tokio::test]
async fn hc_invalid_finalized_generation_retains_only_the_acknowledged_micro_prefix() {
    let node = fixture::Node::new(6);
    let importer = importer(&node, Default::default(), Default::default());
    for b in node.blocks().into_iter().take(4) {
        within(
            importer
                .import_block(b.encode().unwrap(), HC_NOW)
                .unwrap()
                .wait(),
        )
        .await
        .unwrap();
    }
    let probe = &fixture::DATA["rows"][6]["rows"][4]["fork_probe"];
    let micro = fixture::block(&probe["micro"]);
    let key = Block::decode(
        &hex::decode(probe["key_block"].as_str().unwrap()).unwrap(),
        node.db.view().unwrap().config().block(),
    )
    .unwrap();
    let revision = node.db.view().unwrap().status().revision;
    let failure = within(
        importer
            .import(
                packet(&key, std::slice::from_ref(&micro), Direction::Backward),
                key.hash().unwrap(),
                Direction::Backward,
                HC_NOW,
            )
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
    let accepted = failure.progress.unwrap().accepted;
    assert_eq!(accepted.len(), 1);
    assert_eq!(accepted[0].hash, micro.hash().unwrap());
    assert!(matches!(accepted[0].outcome, Outcome::Committed { .. }));
    let view = node.db.view().unwrap();
    assert_eq!(view.status().revision, revision + 1);
    assert_eq!(view.status().tip, Some(micro.hash().unwrap()));
    assert!(view.block(key.hash().unwrap()).unwrap().is_none());
    view.verify_tip().unwrap();
    let trees = view
        .trees(micro.hash().unwrap(), Default::default())
        .unwrap();
    for row in probe["micro"]["calls"].as_array().unwrap() {
        let id = hex::decode(row["id"].as_str().unwrap())
            .unwrap()
            .try_into()
            .unwrap();
        let call = ae_state::calls::Call::deserialize(
            id,
            &hex::decode(row["encoded"].as_str().unwrap()).unwrap(),
        )
        .unwrap();
        assert_eq!(trees.calls.lookup(&call.contract, id).unwrap(), Some(call));
    }
    assert!(!importer.recovery_required());
    importer.stop();
    importer.join().await;
}
struct Empty;
impl super::super::hyperchain::Engine for Empty {
    fn insert(
        &self,
        _: &Block,
        _: u64,
        _: super::super::hyperchain::Admission,
        _: &ae_storage::policy::Scope,
        _: &mut dyn FnMut() -> Result<(), Error>,
        _: &ae_chain::instrumentation::Insertion,
    ) -> Result<ae_storage::Committed, Error> {
        panic!("unused placeholder")
    }
}

#[tokio::test]
async fn hc_competing_native_branches_keep_side_publications_and_reorganize_the_tip() {
    let corpus: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../ae-hyperchain/tests/fixtures/erlang_hc_durable.json"
    ))
    .unwrap();
    for profile in ["profile", "repeat_profile"] {
        let mut node = fixture::Node::new(0);
        Arc::make_mut(&mut node.config.profile).order = fixture::order(&corpus[profile]);
        let importer = importer(&node, Default::default(), Default::default());
        let mut sides = 0;
        let mut admitted = Vec::new();
        for row in corpus["rows"].as_array().unwrap() {
            let block = fixture::block(row);
            let source = node.db.events();
            let cursor = source.cursor();
            assert_eq!(
                hex::encode(node.db.view().unwrap().status().tip.unwrap().0),
                row["old_tip"]
            );
            let report = within(
                importer
                    .import_block(block.encode().unwrap(), HC_NOW)
                    .unwrap()
                    .wait(),
            )
            .await
            .unwrap();
            assert!(matches!(
                report.accepted[0].outcome,
                Outcome::Committed { .. }
            ));
            let view = node.db.view().unwrap();
            view.verify_tip().unwrap();
            assert_eq!(hex::encode(view.status().tip.unwrap().0), row["new_tip"]);
            let record = view.require_record(block.hash().unwrap()).unwrap();
            assert_eq!(
                record.roots.state.hash().0,
                block.header().common().state_hash
            );
            if row["new_tip"] == row["old_tip"] {
                sides += 1;
            }
            let events = source.after(&cursor, 1).unwrap();
            assert_eq!(events.records.len(), 1);
            let journal = view
                .hyperchain_event(view.status().revision)
                .unwrap()
                .unwrap();
            assert_eq!(
                events.records[0]
                    .effects()
                    .filter(|e| matches!(e, ae_chain::publication::Effect::Consensus { .. }))
                    .count(),
                journal.events.len()
            );
            admitted.push(block);
            check_fork_reports(&importer, &admitted).await;
        }
        assert_eq!(sides, 2);
        importer.stop();
        importer.join().await;
    }
}

async fn check_fork_reports(importer: &Importer, admitted: &[Block]) {
    use repository::forks::{Limits, Request};
    let view = importer.database().view().unwrap();
    let top = view
        .require_header(view.status().tip.unwrap())
        .unwrap()
        .common()
        .height;
    let mut height = top;
    if view.canonical_key(top).unwrap().is_none() {
        assert!(
            matches!(importer.forks(Request::default(), Limits::default(), 0, |r| r).unwrap().wait().await,
            Err(Error::Storage(repository::Error::MissingCanonicalKey(h))) if h == top)
        );
        height -= 1;
    }
    let report = importer
        .forks(
            Request {
                top: Some(height as u32),
                depth: 100,
            },
            Limits::default(),
            0,
            |r| r,
        )
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(report.revision, view.status().revision);
    let expected: BTreeSet<_> = admitted
        .iter()
        .filter(|b| matches!(b, Block::Key(_)) && b.header().common().height <= height)
        .map(|b| b.hash().unwrap())
        .filter(|hash| !view.is_canonical(*hash).unwrap())
        .collect();
    let mut reported = BTreeSet::new();
    for fork in report.forks {
        let mut hash = fork.last;
        let mut micros = 0;
        for i in 0..fork.keys {
            assert!(expected.contains(&hash));
            reported.insert(hash);
            let header = view.require_header(hash).unwrap();
            assert_eq!(header.common().height, fork.height - i as u64);
            micros += admitted.iter().filter(|b| matches!(b, Block::Micro(m) if m.header.common.height == header.common().height && m.header.common.previous_key_hash == hash.0)).count();
            if i + 1 == fork.keys {
                assert_eq!(hash, fork.first);
            }
            hash = Hash256(header.common().previous_key_hash);
        }
        assert!(view.is_canonical(hash).unwrap());
        assert_eq!(micros, fork.micros);
    }
    assert_eq!(reported, expected);
    assert_eq!(view.status(), importer.database().view().unwrap().status());
}

#[test]
fn final_height_read_follows_hc_context_and_preserves_staged_host_custody() {
    use ae_chain::gossip::height::{Binding, ReadError};
    use std::sync::atomic::AtomicUsize;
    fn resign(block: &mut Block, original: &Block) {
        let bytes = original.header().signature_bytes().unwrap();
        let signer = (12..=14)
            .map(fixture::conductor::signer)
            .find(|key| {
                let signature = key.sign(&bytes).0;
                match original {
                    Block::Micro(m) => m.header.signature == signature,
                    Block::Key(k) => k.seal[..16]
                        .iter()
                        .flat_map(|n| n.to_be_bytes())
                        .eq(signature),
                }
            })
            .unwrap();
        let signature = signer.sign(&block.header().signature_bytes().unwrap()).0;
        match block {
            Block::Micro(m) => m.header.signature = signature,
            Block::Key(k) => {
                for (word, bytes) in k.seal[..16].iter_mut().zip(signature.chunks_exact(4)) {
                    *word = u32::from_be_bytes(bytes.try_into().unwrap());
                }
            }
        }
    }
    let node = fixture::Node::new(0);
    let blocks = node.blocks();
    assert!(matches!(blocks[0], Block::Micro(_)));
    assert!(matches!(blocks[1], Block::Key(_)));
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let source = Binding::new(Arc::new(move || {
        count.fetch_add(1, Ordering::SeqCst);
        Err(ReadError::Arithmetic)
    }));
    let initial = node.db.view().unwrap().status();
    let mut state = ae_hyperchain::block::State::default();
    let mut host = fixture::Parent::default();
    let mut bad_signature = blocks[0].clone();
    let Block::Micro(m) = &mut bad_signature else {
        panic!()
    };
    m.header.signature = [0; 64];
    let error = ledger::prepare_hyperchain_observed_with_height(
        &node.db.view().unwrap(),
        &bad_signature,
        &node.config,
        HC_NOW,
        &mut state,
        &mut host,
        None,
        Some(&source),
    )
    .err()
    .unwrap();
    assert!(matches!(error, ledger::HyperchainError::Execution(e)
        if matches!(*e, ae_chain::hyperchain::Error::Micro(_))));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    // A valid signature/context with a bad final state or transaction must
    // reach the getter first. Its failure drops all context-cache/host work.
    for mode in 0..2 {
        let mut block = blocks[0].clone();
        let Block::Micro(m) = &mut block else {
            panic!()
        };
        if mode == 0 {
            m.header.common.state_hash = [47; 32];
        } else {
            assert!(!m.transactions.is_empty());
            m.transactions[0] =
                ae_tx::SignedTransaction::new(m.transactions[0].transaction().clone(), vec![]);
            let encoded: Vec<_> = m
                .transactions
                .iter()
                .map(ae_tx::SignedTransaction::encode)
                .collect();
            m.header.transactions_hash =
                ae_trie::transaction_root(encoded.iter().map(Vec::as_slice))
                    .unwrap()
                    .0;
        }
        resign(&mut block, &blocks[0]);
        state = Default::default();
        host = Default::default();
        let before = (state.clone(), host.clone());
        let error = ledger::prepare_hyperchain_observed_with_height(
            &node.db.view().unwrap(),
            &block,
            &node.config,
            HC_NOW,
            &mut state,
            &mut host,
            None,
            Some(&source),
        )
        .err()
        .unwrap();
        assert!(matches!(
            error,
            ledger::HyperchainError::Common(ledger::InsertError::GossipHeight(
                ReadError::Arithmetic
            ))
        ));
        assert_eq!(calls.load(Ordering::SeqCst), mode + 1);
        assert_eq!((&state, &host), (&before.0, &before.1));
        assert_eq!(node.db.view().unwrap().status(), initial);
        let error = ledger::prepare_hyperchain_observed_with_height(
            &node.db.view().unwrap(),
            &block,
            &node.config,
            HC_NOW,
            &mut state,
            &mut host,
            None,
            None,
        )
        .err()
        .unwrap();
        assert!(matches!(error, ledger::HyperchainError::Execution(e)
            if matches!(*e, ae_chain::hyperchain::Error::StateHash { .. } | ae_chain::hyperchain::Error::Transactions(_))));
    }
    let mut sync = node.config.clone();
    sync.limits.policy.origin = ledger::Origin::Sync;
    state = Default::default();
    host = Default::default();
    let update = ledger::prepare_hyperchain_observed_with_height(
        &node.db.view().unwrap(),
        &blocks[0],
        &sync,
        HC_NOW,
        &mut state,
        &mut host,
        None,
        Some(&source),
    )
    .unwrap();
    node.db.commit(update).unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    let before = node.db.view().unwrap().status();
    for eoe in [false, true] {
        let mut block = blocks[1].clone();
        let Block::Key(k) = &mut block else { panic!() };
        k.target = k.common.height as u32 + 7;
        k.end_of_epoch = eoe;
        resign(&mut block, &blocks[1]);
        let error = ledger::prepare_hyperchain_observed_with_height(
            &node.db.view().unwrap(),
            &block,
            &node.config,
            HC_NOW,
            &mut state,
            &mut host,
            None,
            Some(&source),
        )
        .err()
        .unwrap();
        assert!(matches!(error, ledger::HyperchainError::Execution(e)
            if matches!(*e, ae_chain::hyperchain::Error::WrongTarget | ae_chain::hyperchain::Error::InvalidEndOfEpoch)));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(node.db.view().unwrap().status(), before);
    }
    let error = ledger::prepare_hyperchain_observed_with_height(
        &node.db.view().unwrap(),
        &blocks[1],
        &node.config,
        HC_NOW,
        &mut state,
        &mut host,
        None,
        Some(&source),
    )
    .err()
    .unwrap();
    assert!(matches!(
        error,
        ledger::HyperchainError::Common(ledger::InsertError::GossipHeight(ReadError::Arithmetic))
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    assert_eq!(node.db.view().unwrap().status(), before);
}

#[test]
fn declared_previous_key_is_resolved_before_hc_state_reads() {
    let node = fixture::Node::new(0);
    let initial = node.db.view().unwrap().status();
    for both_missing in [false, true] {
        let mut block = node.blocks()[0].clone();
        let Block::Micro(m) = &mut block else {
            panic!()
        };
        m.header.common.previous_key_hash = [71; 32];
        if both_missing {
            m.header.common.previous_hash = [72; 32];
        }
        let mut state = ae_hyperchain::block::State::default();
        let mut host = fixture::Parent::default();
        let before = (state.clone(), host.clone());
        let observation = ae_chain::instrumentation::Insertion::new(
            &Default::default(),
            ae_chain::publication::Kind::Micro,
        );
        let error = ledger::prepare_hyperchain_observed_with_height(
            &node.db.view().unwrap(),
            &block,
            &node.config,
            HC_NOW,
            &mut state,
            &mut host,
            Some(&observation),
            None,
        )
        .unwrap_err();
        assert!(
            matches!(error,ledger::HyperchainError::Repository(repository::Error::Missing(h)) if h==Hash256([71;32])),
            "{error:?}"
        );
        assert!(observation.missing_context());
        assert_eq!((&state, &host), (&before.0, &before.1));
        assert_eq!(node.db.view().unwrap().status(), initial);
    }
}

#[path = "hyperchain_context_order.rs"]
mod context_order;

#[path = "hyperchain_strict_parent.rs"]
mod strict_parent;

#[path = "hyperchain_repair.rs"]
mod repair;
