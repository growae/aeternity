use super::*;
use ae_types::Hash256;

struct OneCandidate {
    calls: AtomicU64,
    next: Arc<PreparationGate>,
}
impl generator::Clock for OneCandidate {
    fn unix_millis(&self) -> i128 {
        // One preparation reads calculation time and final header time. Hold
        // subsequent preparations so these ordering tests do not race an
        // unbounded sequence of immediate on-demand key blocks.
        if self.calls.fetch_add(1, Ordering::SeqCst) >= 2 {
            generator::Clock::unix_millis(self.next.as_ref());
        }
        generator::Clock::unix_millis(&generator::SystemClock)
    }
}
type KeyResult = (Hash256, Result<chain::Report, chain::Failure>);
struct Case {
    node: Node,
    worker: Option<producer::Worker>,
    client: producer::Client,
    commit: Arc<PreparationGate>,
    next: Arc<PreparationGate>,
    entered: Arc<AtomicU64>,
    ticks: Arc<AtomicU64>,
    retained: Vec<Arc<producer::Output>>,
    key: Option<KeyResult>,
    micro: Option<(Hash256, u64)>,
}
fn gate() -> Arc<PreparationGate> {
    Arc::new(PreparationGate(
        std::sync::Mutex::new(false),
        std::sync::Condvar::new(),
    ))
}
impl Case {
    fn new(cuckoo: bool, strict: bool, pressure: bool, uncertain: Option<bool>) -> Self {
        let mut node = Node::with_cuckoo(cuckoo);
        let commit = gate();
        let entered = Arc::new(AtomicU64::new(0));
        let wait = commit.clone();
        let count = entered.clone();
        Arc::get_mut(&mut node.importer.context)
            .unwrap()
            .commit_hook = Some(Arc::new(move |db, update| {
            count.fetch_add(1, Ordering::SeqCst);
            generator::Clock::unix_millis(wait.as_ref());
            if let Some(published) = uncertain {
                if published {
                    db.commit(update)?;
                }
                return Err(repo::Error::Backend(
                    "controlled local admission acknowledgement".into(),
                ));
            }
            db.commit(update)
        }));
        let next = gate();
        let ticks = Arc::new(AtomicU64::new(0));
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
            producer::Config {
                strictly_follow_top: strict,
                outputs: if pressure { 2 } else { 16 },
                ..node.config()
            },
            Ticks(ticks.clone()),
            producer::mining::Inputs {
                snapshots: node._snapshots.clone(),
                config: mining,
                clock: Arc::new(OneCandidate {
                    calls: AtomicU64::new(0),
                    next: next.clone(),
                }),
            },
        )
        .unwrap();
        let client = worker.client();
        let mut case = Self {
            node,
            worker: Some(worker),
            client,
            commit,
            next,
            entered,
            ticks,
            retained: vec![],
            key: None,
            micro: None,
        };
        until(|| {
            case.drain(pressure);
            case.entered.load(Ordering::SeqCst) == 1
                && case.client.status().mining.unwrap().pending_admission
        });
        case
    }
    fn drain(&mut self, hold_proof: bool) {
        for output in outputs(&self.client) {
            match &output.completion {
                producer::Completion::Mining(c) => match c.as_ref() {
                    producer::mining::Completion::Searched { selected: true, .. } if hold_proof => {
                        self.retained.push(output.clone())
                    }
                    producer::mining::Completion::Admitted { hash, result, .. } => {
                        self.key = Some((*hash, result.clone()));
                        if !self.retained.is_empty() {
                            self.retained.push(output.clone());
                        }
                    }
                    _ => (),
                },
                producer::Completion::Admitted {
                    hash,
                    result: Ok(result),
                    ..
                } => {
                    if let chain::Outcome::Committed { revision } = result.accepted[0].outcome {
                        self.micro = Some((*hash, revision));
                    }
                }
                _ => (),
            }
        }
        assert!(
            self.client.status().failure.is_none(),
            "{:?}",
            self.client.status()
        );
    }
    fn step(&mut self) {
        let before = self.ticks.load(Ordering::SeqCst);
        until(|| {
            self.drain(false);
            self.ticks.load(Ordering::SeqCst) >= before + 8
        });
    }
    fn controls(&self, strict: bool) -> Vec<producer::control::Ticket> {
        [
            producer::control::Command::Start(producer::control::Options {
                strictly_follow_top: Some(!strict),
            }),
            producer::control::Command::Stop,
        ]
        .into_iter()
        .map(|c| self.client.control(c).unwrap())
        .collect()
    }
    fn finish(&mut self) -> producer::Report {
        self.client.request_shutdown();
        self.commit.open();
        self.next.open();
        self.retained.clear();
        let mut report = self.worker.take().unwrap().shutdown().unwrap();
        until(|| report.poll());
        assert!(report.status.failure.is_none(), "{:?}", report.status);
        report
    }
}
impl Drop for Case {
    fn drop(&mut self) {
        self.commit.open();
        self.next.open();
        if let Some(worker) = self.worker.take() {
            let mut report = worker.shutdown().unwrap();
            until(|| report.poll());
        }
    }
}

#[test]
fn local_key_admission_finishes_before_micro_signing_and_consecutive_controls() {
    let native: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../../../tests/fixtures/erlang_local_admission.json"
    ))
    .unwrap();
    for cuckoo in [false, true] {
        for strict in [false, true] {
            for controls in [false, true] {
                let action = if controls { "controls" } else { "micro" };
                let expected = native["cases"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|r| r["action"] == action && r["strict"] == strict)
                    .unwrap();
                assert_eq!(expected["queued_while_blocked"], true);
                assert_eq!(expected["early_reply"], false);
                let effects = expected["effects"].as_array().unwrap();
                let exit = effects
                    .iter()
                    .position(|v| *v == serde_json::json!(["key_insert", "exit"]))
                    .unwrap();
                let after = if controls {
                    serde_json::json!("stop_generator")
                } else {
                    serde_json::json!(["sign", "enter"])
                };
                assert!(exit < effects.iter().position(|v| v == &after).unwrap());
                let mut case = Case::new(cuckoo, strict, false, None);
                case.node.push(1);
                let tickets = if controls {
                    case.controls(strict)
                } else {
                    vec![]
                };
                case.step();
                assert_eq!(case.client.status().signatures, 0);
                assert!(case.client.status().local_key_active);
                assert_eq!(case.client.control_options().unwrap(), None);
                assert_eq!(
                    case.client.candidate_key(case.client.status().top).unwrap(),
                    None
                );
                if cuckoo && !controls {
                    let sealed = solution(
                        &case.node.importer,
                        case.node._snapshots.clone(),
                        case.node.keys().info().keys.candidate,
                        case.node.payer.public_key(),
                    );
                    assert!(
                        case.client
                            .submit_stratum(
                                &case.node.importer.stratum_admitter(),
                                &sealed,
                                u64::MAX - 600_000
                            )
                            .unwrap()
                            .is_none()
                    );
                    assert_eq!(case.entered.load(Ordering::SeqCst), 1);
                }
                assert!(
                    tickets.iter().all(|t| t.try_result().unwrap().is_none()),
                    "explicit control overtook accepted local key admission"
                );
                assert!(
                    case.node
                        .db
                        .view()
                        .unwrap()
                        .canonical_key(2)
                        .unwrap()
                        .is_none()
                );
                case.commit.open();
                until(|| {
                    case.drain(false);
                    case.key.is_some()
                });
                let (hash, result) = case.key.as_ref().unwrap();
                let hash = *hash;
                let chain::Outcome::Committed { revision } =
                    result.as_ref().unwrap().accepted[0].outcome
                else {
                    panic!()
                };
                assert_eq!(
                    case.node.db.view().unwrap().canonical_key(2).unwrap(),
                    Some(hash)
                );
                if controls {
                    until(|| {
                        case.drain(false);
                        tickets.iter().all(|t| t.try_result().unwrap().is_some())
                    });
                    for t in &tickets {
                        let completed = t.try_result().unwrap().unwrap();
                        let applied = completed.result.as_ref().unwrap();
                        assert!(applied.observed_revision >= revision);
                        assert_eq!(applied.options.strict(), strict);
                    }
                    assert_eq!(
                        case.client.status().leader,
                        expected["leader"].as_bool().unwrap()
                    );
                    assert!(!case.client.status().enabled);
                } else {
                    until(|| {
                        case.drain(false);
                        case.micro.is_some()
                    });
                    let (micro, after) = case.micro.unwrap();
                    assert!(after > revision);
                    let Block::Micro(block) =
                        case.node.db.view().unwrap().require_block(micro).unwrap()
                    else {
                        panic!()
                    };
                    assert_eq!(block.header.common.previous_hash, hash.0);
                    assert_eq!(block.transactions, vec![case.node.transaction(1)]);
                }
                case.finish();
            }
        }
    }
}

#[test]
fn selected_local_key_solution_precedes_a_later_ready_micro_candidate() {
    // Native handle_mining_reply_ calls handle_mined_block before returning
    // to the mailbox that contains a later candidate_block notification.
    // Hold the proof output to make both inputs ready at the Rust boundary.
    for strict in [false, true] {
        let mut node = Node::new();
        let commit = gate();
        let wait = commit.clone();
        let (first, observed) = std::sync::mpsc::sync_channel(1);
        let inserted = Arc::new(AtomicU64::new(0));
        let count = inserted.clone();
        Arc::get_mut(&mut node.importer.context)
            .unwrap()
            .commit_hook = Some(Arc::new(move |db, update| {
            let result = db.commit(update)?;
            if count.fetch_add(1, Ordering::SeqCst) == 0 {
                let view = db.view()?;
                let block = view.require_block(view.status().tip.unwrap())?;
                first.send(block).unwrap();
                generator::Clock::unix_millis(wait.as_ref());
            }
            Ok(result)
        }));
        let ticks = Arc::new(AtomicU64::new(0));
        let worker = producer::Worker::spawn_with_mining(
            &node.importer,
            node.generator(),
            node.keys(),
            producer::Config {
                strictly_follow_top: strict,
                outputs: 1,
                ..node.config()
            },
            Ticks(ticks.clone()),
            producer::mining::Inputs {
                snapshots: node._snapshots.clone(),
                config: producer::mining::Config::new(node.payer.public_key()),
                clock: Arc::new(generator::SystemClock),
            },
        )
        .unwrap();
        // Release the blocked importer before Worker drops, including failure.
        let _release = OpenPreparation(commit.clone());
        let client = worker.client();
        let mut proof = None;
        until(|| {
            for output in outputs(&client) {
                if matches!(&output.completion, producer::Completion::Mining(c)
                    if matches!(c.as_ref(), producer::mining::Completion::Searched { selected: true, .. }))
                {
                    proof = Some(output);
                }
            }
            proof.is_some()
        });
        let before = node.db.view().unwrap().status();
        node.push(1);
        let after = ticks.load(Ordering::SeqCst);
        until(|| {
            node.generator()
                .candidate()
                .is_some_and(|c| c.prepared().value.candidate.block().transactions.len() == 1)
                && node.generator().front().is_none()
                && ticks.load(Ordering::SeqCst) >= after + 3
        });
        assert_eq!(client.status().signatures, 0);
        assert_eq!(node.db.view().unwrap().status(), before);
        drop(proof);
        let first = observed.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(
            matches!(first, Block::Key(_)),
            "strict={strict}: micro signing overtook an observed key solution"
        );
        assert_eq!(client.status().signatures, 0);
        client.request_shutdown();
        commit.open();
        let mut report = worker.shutdown().unwrap();
        until(|| report.poll());
        assert!(report.status.failure.is_none(), "{:?}", report.status);
    }
}

#[test]
fn accepted_micro_operation_defers_fresh_key_dispatch() {
    for strict in [false, true] {
        for insertion in [false, true] {
            let mut node = Node::new();
            let commit = gate();
            let inserted = Arc::new(AtomicU64::new(0));
            if insertion {
                let wait = commit.clone();
                let count = inserted.clone();
                Arc::get_mut(&mut node.importer.context)
                    .unwrap()
                    .commit_hook = Some(Arc::new(move |db, update| {
                    count.fetch_add(1, Ordering::SeqCst);
                    generator::Clock::unix_millis(wait.as_ref());
                    db.commit(update)
                }));
            }
            let prepare = gate();
            let ticks = Arc::new(AtomicU64::new(0));
            let worker = producer::Worker::spawn_with_mining(
                &node.importer,
                node.generator(),
                node.keys(),
                producer::Config {
                    strictly_follow_top: strict,
                    ..node.config()
                },
                Ticks(ticks.clone()),
                producer::mining::Inputs {
                    snapshots: node._snapshots.clone(),
                    config: producer::mining::Config::new(node.payer.public_key()),
                    clock: prepare.clone(),
                },
            )
            .unwrap();
            let _release_prepare = OpenPreparation(prepare.clone());
            let _release_commit = OpenPreparation(commit.clone());
            let client = worker.client();
            until(|| client.status().mining.unwrap().preparing.is_some());
            let mut signer = if insertion {
                ReleaseSigner(None)
            } else {
                let (entered, release) = keys::pause(&node.keys());
                let guard = ReleaseSigner(Some(release));
                entered.recv_timeout(Duration::from_secs(5)).unwrap();
                guard
            };
            node.push(1);
            until(|| {
                drop(outputs(&client));
                client.status().signatures == 1
                    && client.status().pending
                    && (!insertion || inserted.load(Ordering::SeqCst) == 1)
            });
            prepare.open();
            let after = ticks.load(Ordering::SeqCst);
            until(|| {
                drop(outputs(&client));
                client.status().mining.unwrap().preparing.is_none()
                    && ticks.load(Ordering::SeqCst) >= after + 8
            });
            let mining = client.status().mining.unwrap();
            assert_eq!(
                mining.workers.iter().map(|w| w.submitted).sum::<u64>(),
                0,
                "strict={strict} insertion={insertion}: fresh mining overtook an accepted micro operation"
            );
            signer.open();
            commit.open();
            let mut micro = None;
            let mut key_parent = None;
            until(|| {
                for output in outputs(&client) {
                    match &output.completion {
                        producer::Completion::Admitted { hash, result, .. } if micro.is_none() => {
                            assert!(result.is_ok(), "{result:?}");
                            micro = Some(*hash);
                        }
                        producer::Completion::Mining(done) => {
                            if let producer::mining::Completion::Searched { candidate, .. } =
                                done.as_ref()
                                && key_parent.is_none()
                            {
                                key_parent = Some(candidate.request.parent);
                            }
                        }
                        _ => (),
                    }
                }
                micro.is_some() && key_parent.is_some()
            });
            assert_eq!(key_parent, micro);
            let mut report = worker.shutdown().unwrap();
            until(|| report.poll());
            assert!(report.status.failure.is_none(), "{:?}", report.status);
        }
    }
}

#[test]
fn local_admission_controls_progress_with_retained_proof_and_result_outputs() {
    for strict in [false, true] {
        let mut case = Case::new(false, strict, true, None);
        assert_eq!(case.retained.len(), 1);
        let tickets = case.controls(strict);
        case.step();
        assert!(tickets.iter().all(|t| t.try_result().unwrap().is_none()));
        case.commit.open();
        until(|| {
            case.drain(false);
            case.key.is_some() && tickets.iter().all(|t| t.try_result().unwrap().is_some())
        });
        assert_eq!(case.retained.len(), 2);
        let result = case.key.as_ref().unwrap().1.as_ref().unwrap();
        let chain::Outcome::Committed { revision } = result.accepted[0].outcome else {
            panic!()
        };
        for ticket in &tickets {
            assert!(
                ticket
                    .try_result()
                    .unwrap()
                    .unwrap()
                    .result
                    .as_ref()
                    .unwrap()
                    .observed_revision
                    >= revision
            );
        }
        assert!(!case.client.status().enabled);
        assert!(!case.client.status().local_key_active);
        assert_eq!(case.entered.load(Ordering::SeqCst), 1);
        case.finish();
    }
}

#[test]
fn uncertain_local_admission_keeps_its_error_and_controls_observe_durable_state() {
    for published in [false, true] {
        let mut case = Case::new(false, true, false, Some(published));
        let before = case.node.db.events().info().status.revision;
        let tickets = case.controls(true);
        case.step();
        assert!(tickets.iter().all(|t| t.try_result().unwrap().is_none()));
        case.commit.open();
        until(|| {
            case.drain(false);
            case.key.is_some() && tickets.iter().all(|t| t.try_result().unwrap().is_some())
        });
        let (hash, result) = case.key.as_ref().unwrap();
        assert!(
            matches!(result.as_ref().unwrap_err().error, chain::Error::CommitUncertain { hash: failed, .. } if failed == *hash)
        );
        assert!(case.node.importer.recovery_required());
        let after = case.node.db.events().info().status.revision;
        assert_eq!(after > before, published);
        assert_eq!(
            case.node.db.view().unwrap().canonical_key(2).unwrap(),
            published.then_some(*hash)
        );
        for ticket in &tickets {
            assert!(
                ticket
                    .try_result()
                    .unwrap()
                    .unwrap()
                    .result
                    .as_ref()
                    .unwrap()
                    .observed_revision
                    >= after
            );
        }
        assert_eq!(case.entered.load(Ordering::SeqCst), 1);
        case.finish();
    }
}

#[test]
fn shutdown_retains_the_original_local_admission_and_closes_queued_controls() {
    for pressure in [false, true] {
        let mut case = Case::new(false, true, pressure, None);
        let tickets = case.controls(true);
        case.step();
        assert!(tickets.iter().all(|t| t.try_result().unwrap().is_none()));
        case.client.request_shutdown();
        let mut report = case.worker.take().unwrap().shutdown().unwrap();
        assert!(!report.poll());
        assert!(report.status.local_key_active);
        for ticket in &tickets {
            assert_eq!(
                ticket.try_result().unwrap().unwrap().result,
                Err(producer::Error::Closed)
            );
        }
        case.commit.open();
        case.next.open();
        until(|| report.poll());
        let results: Vec<_> = report
            .completions
            .iter()
            .filter_map(|c| match c {
                producer::Completion::Mining(c) => match c.as_ref() {
                    producer::mining::Completion::Admitted { hash, result, .. } => {
                        Some((*hash, result))
                    }
                    _ => None,
                },
                _ => None,
            })
            .collect();
        assert_eq!(results.len(), 1);
        assert!(results[0].1.is_ok(), "{:?}", results[0].1);
        assert_eq!(
            case.node.db.view().unwrap().canonical_key(2).unwrap(),
            Some(results[0].0)
        );
        let count = report.completions.len();
        for _ in 0..4 {
            assert!(report.poll());
        }
        assert_eq!(report.completions.len(), count);
        assert_eq!(case.entered.load(Ordering::SeqCst), 1);
        assert!(!report.status.local_key_active);
        assert!(report.status.failure.is_none());
    }
}
