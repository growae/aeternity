use super::*;
use ae_consensus::cuckoo::{self, solver};
use ae_stratum::{candidate::Sealed, ingress::Solution, nonce::Nonce};
use ae_types::Hash256;

const WALL: u64 = u64::MAX - 600_000;

pub(super) fn solution(
    importer: &chain::Importer<Otp26>,
    snapshots: snapshots::Owner,
    miner: AccountPublicKey,
    beneficiary: AccountPublicKey,
) -> Sealed {
    let prepared = importer
        .stratum_builder(snapshots, Default::default())
        .unwrap()
        .start(
            chain::pow::preparation::Request {
                parent: importer.database().view().unwrap().status().tip.unwrap(),
                miner,
                beneficiary,
                release_info: 0,
            },
            Arc::new(generator::SystemClock),
        )
        .unwrap()
        .wait()
        .unwrap();
    let prepared = chain::pow::stratum::Prepared::from_completion(prepared).unwrap();
    let candidate = prepared.candidate();
    let end = Instant::now() + Duration::from_secs(20);
    for nonce in 0..4096 {
        let result = solver::solve(
            solver::Input {
                hash: candidate.hash(),
                nonce,
                target: ae_consensus::target::Target(candidate.header().target),
                edge_bits: 15,
            },
            solver::Limits {
                memory_bytes: 16 * 1024 * 1024,
                work: 200_000_000,
                ..Default::default()
            },
            |_| Instant::now() >= end,
        )
        .unwrap();
        if let Some(proof) = result.solution {
            let sealed = candidate
                .seal(&Solution {
                    nonce: Nonce(nonce),
                    proof: Box::new(proof),
                })
                .unwrap();
            assert!(
                cuckoo::verify_key_seal_with_edge_bits(
                    sealed.header(),
                    cuckoo::EdgeBits::new(15).unwrap()
                )
                .unwrap()
            );
            return sealed;
        }
    }
    panic!("bounded small-graph Cuckoo search exhausted")
}

fn work(node: &Node) -> Sealed {
    solution(
        &node.importer,
        node._snapshots.clone(),
        node.keys().info().keys.candidate,
        node.payer.public_key(),
    )
}
fn start(node: &Node, strict: bool, ticks: &Arc<AtomicU64>) -> producer::Worker {
    let worker = producer::Worker::spawn(
        &node.importer,
        node.generator(),
        node.keys(),
        producer::Config {
            external_key_work: true,
            strictly_follow_top: strict,
            ..node.config()
        },
        Ticks(ticks.clone()),
    )
    .unwrap();
    until(|| {
        drop(outputs(&worker.client()));
        let s = worker.client().status();
        s.leader && s.controls_pending == 0 && !s.promotion_pending
    });
    worker
}
fn commit_gate(node: &mut Node) -> (Arc<PreparationGate>, Arc<AtomicU64>) {
    let gate = Arc::new(PreparationGate(
        std::sync::Mutex::new(false),
        std::sync::Condvar::new(),
    ));
    let entered = Arc::new(AtomicU64::new(0));
    let wait = gate.clone();
    let count = entered.clone();
    Arc::get_mut(&mut node.importer.context)
        .unwrap()
        .commit_hook = Some(Arc::new(move |db, update| {
        count.fetch_add(1, Ordering::SeqCst);
        generator::Clock::unix_millis(wait.as_ref());
        db.commit(update)
    }));
    (gate, entered)
}
fn ticks_after(client: &producer::Client, ticks: &AtomicU64) {
    let before = ticks.load(Ordering::SeqCst);
    until(|| {
        drop(outputs(client));
        assert!(client.status().failure.is_none(), "{:?}", client.status());
        ticks.load(Ordering::SeqCst) >= before + 8
    });
}
fn submitted(
    client: &producer::Client,
    node: &Node,
    sealed: &Sealed,
) -> chain::pow::stratum::Admission {
    let admitter = node.importer.stratum_admitter();
    let mut admission = None;
    until(|| {
        drop(outputs(client));
        admission = client.submit_stratum(&admitter, sealed, WALL).unwrap();
        admission.is_some()
    });
    admission.unwrap()
}
fn micro(client: &producer::Client) -> (Hash256, u64) {
    let mut committed = None;
    until(|| {
        for o in outputs(client) {
            if let producer::Completion::Admitted { hash, result, .. } = &o.completion {
                let result = result.as_ref().unwrap();
                let chain::Outcome::Committed { revision } = result.accepted[0].outcome else {
                    panic!("new microblock must commit")
                };
                committed = Some((*hash, revision));
            }
        }
        assert!(client.status().failure.is_none(), "{:?}", client.status());
        committed.is_some()
    });
    committed.unwrap()
}

#[test]
fn stratum_admission_waits_for_accepted_micro_signature_and_insertion() {
    let native: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../../../tests/fixtures/erlang_micro_scheduling.json"
    ))
    .unwrap();
    for phase in ["sign", "micro_insert"] {
        for strict in [false, true] {
            let expected = native["cases"]
                .as_array()
                .unwrap()
                .iter()
                .find(|r| r["gate"] == phase && r["action"] == "stratum" && r["strict"] == strict)
                .unwrap();
            assert_eq!(expected["queued_while_blocked"], true);
            let effects = expected["effects"].as_array().unwrap();
            assert!(
                effects
                    .iter()
                    .position(|v| *v == serde_json::json!(["micro_insert", "exit"]))
                    .unwrap()
                    < effects.iter().position(|v| v == "key_insert").unwrap()
            );
            let mut node = Node::with_cuckoo(true);
            let sealed = work(&node);
            let (gate, entered) = commit_gate(&mut node);
            if phase == "sign" {
                gate.open();
            }
            let _open = OpenPreparation(gate.clone());
            let ticks = Arc::new(AtomicU64::new(0));
            let worker = start(&node, strict, &ticks);
            let client = worker.client();
            let mut release = if phase == "sign" {
                let (entered, release) = keys::pause(&node.keys());
                let guard = ReleaseSigner(Some(release));
                entered.recv_timeout(Duration::from_secs(5)).unwrap();
                guard
            } else {
                ReleaseSigner(None)
            };
            node.push(1);
            until(|| {
                client.status().signatures == 1
                    && client.status().pending
                    && (phase == "sign" || entered.load(Ordering::SeqCst) == 1)
            });
            let admitter = node.importer.stratum_admitter();
            for _ in 0..4 {
                assert!(
                    client
                        .submit_stratum(&admitter, &sealed, WALL)
                        .unwrap()
                        .is_none()
                );
                ticks_after(&client, &ticks);
            }
            assert!(node.db.view().unwrap().canonical_key(2).unwrap().is_none());
            release.open();
            gate.open();
            let (hash, revision) = micro(&client);
            let Block::Micro(block) = node.db.view().unwrap().require_block(hash).unwrap() else {
                panic!()
            };
            assert_eq!(block.transactions, vec![node.transaction(1)]);
            let mut admitted = submitted(&client, &node, &sealed);
            until(|| admitted.poll().is_some());
            assert_eq!(admitted.solution(), &sealed);
            if strict {
                assert_eq!(
                    admitted.result().unwrap().as_ref().unwrap_err().error,
                    chain::Error::Stale
                );
            } else {
                let result = admitted.result().unwrap().as_ref().unwrap();
                assert!(
                    matches!(result.accepted[0].outcome, chain::Outcome::Committed { revision: after } if after > revision)
                );
                assert_eq!(
                    node.db.view().unwrap().canonical_key(2).unwrap(),
                    Some(sealed.hash())
                );
            }
            let original = admitted.result().cloned();
            let mut report = worker.shutdown().unwrap();
            until(|| report.poll());
            assert!(report.status.failure.is_none());
            assert_eq!(admitted.poll(), original.as_ref());
        }
    }
}

#[test]
fn accepted_stratum_admission_blocks_micro_signing_and_explicit_controls() {
    let native: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../../../tests/fixtures/erlang_stratum_scheduling.json"
    ))
    .unwrap();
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
            let key_exit = effects
                .iter()
                .position(|v| *v == serde_json::json!(["key_insert", "exit"]))
                .unwrap();
            let later = if controls {
                serde_json::json!("stop_generator")
            } else {
                serde_json::json!(["sign", "enter"])
            };
            assert!(key_exit < effects.iter().position(|v| v == &later).unwrap());
            let mut node = Node::with_cuckoo(true);
            let sealed = work(&node);
            let (gate, entered) = commit_gate(&mut node);
            let _open = OpenPreparation(gate.clone());
            let ticks = Arc::new(AtomicU64::new(0));
            let worker = start(&node, strict, &ticks);
            let client = worker.client();
            let mut admitted = submitted(&client, &node, &sealed);
            until(|| entered.load(Ordering::SeqCst) == 1);
            node.push(1);
            ticks_after(&client, &ticks);
            assert_eq!(
                client.status().signatures,
                0,
                "micro signing crossed accepted Stratum admission"
            );
            let tickets: Vec<_> = if controls {
                [
                    producer::control::Command::Start(Default::default()),
                    producer::control::Command::Stop,
                ]
                .into_iter()
                .map(|c| client.control(c).unwrap())
                .collect()
            } else {
                vec![]
            };
            ticks_after(&client, &ticks);
            assert!(tickets.iter().all(|t| t.try_result().unwrap().is_none()));
            gate.open();
            until(|| admitted.poll().is_some());
            let result = admitted.result().unwrap().as_ref().unwrap();
            let chain::Outcome::Committed { revision } = result.accepted[0].outcome else {
                panic!()
            };
            if controls {
                until(|| {
                    drop(outputs(&client));
                    tickets.iter().all(|t| t.try_result().unwrap().is_some())
                });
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
                assert!(!client.status().enabled);
                assert_eq!(
                    client.status().leader,
                    expected["leader"].as_bool().unwrap()
                );
                assert_eq!(client.status().options.strict(), strict);
            } else {
                let (hash, after) = micro(&client);
                assert!(after > revision);
                let Block::Micro(block) = node.db.view().unwrap().require_block(hash).unwrap()
                else {
                    panic!()
                };
                assert_eq!(block.header.common.previous_hash, sealed.hash().0);
                assert_eq!(block.transactions, vec![node.transaction(1)]);
            }
            let mut report = worker.shutdown().unwrap();
            until(|| report.poll());
            assert!(report.status.failure.is_none());
        }
    }
}

#[test]
fn shutdown_retains_stratum_receipt_when_the_external_owner_drops_or_cancels_it() {
    for drop_external in [false, true] {
        let mut node = Node::with_cuckoo(true);
        let sealed = work(&node);
        let (gate, entered) = commit_gate(&mut node);
        let _open = OpenPreparation(gate.clone());
        let ticks = Arc::new(AtomicU64::new(0));
        let worker = start(&node, true, &ticks);
        let client = worker.client();
        let mut admitted = Some(submitted(&client, &node, &sealed));
        until(|| entered.load(Ordering::SeqCst) == 1);
        if drop_external {
            drop(admitted.take());
        } else {
            // Cancellation after the commit boundary is entered cannot prove
            // absence. Both owners must retain the actual completed outcome.
            admitted.as_ref().unwrap().cancel();
        }
        client.request_shutdown();
        let mut report = worker.shutdown().unwrap();
        assert!(!report.poll());
        assert!(report.status.stratum_active);
        gate.open();
        until(|| report.poll());
        let results: Vec<_> = report
            .completions
            .iter()
            .filter_map(|c| match c {
                producer::Completion::Stratum { solution, result } => Some((solution, result)),
                _ => None,
            })
            .collect();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].0.as_ref(), &sealed);
        assert!(results[0].1.is_ok(), "{:?}", results[0].1);
        let result = results[0].1.clone();
        if let Some(admitted) = &mut admitted {
            assert_eq!(admitted.poll(), Some(&result));
        }
        assert_eq!(
            node.db.view().unwrap().canonical_key(2).unwrap(),
            Some(sealed.hash())
        );
        for _ in 0..4 {
            assert!(report.poll());
        }
        assert_eq!(entered.load(Ordering::SeqCst), 1);
        assert_eq!(
            report
                .completions
                .iter()
                .filter(|c| matches!(c, producer::Completion::Stratum { .. }))
                .count(),
            1
        );
        assert!(report.status.failure.is_none());
    }
}

#[test]
fn consecutive_controls_observe_the_accepted_micro_commit_without_a_prefix_stall() {
    for strict in [false, true] {
        let mut node = Node::with_cuckoo(true);
        let (gate, entered) = commit_gate(&mut node);
        let _open = OpenPreparation(gate.clone());
        let ticks = Arc::new(AtomicU64::new(0));
        let worker = start(&node, strict, &ticks);
        let client = worker.client();
        node.push(1);
        until(|| entered.load(Ordering::SeqCst) == 1);
        let tickets: Vec<_> = [
            producer::control::Command::Start(producer::control::Options {
                strictly_follow_top: Some(!strict),
            }),
            producer::control::Command::Stop,
        ]
        .into_iter()
        .map(|c| client.control(c).unwrap())
        .collect();
        ticks_after(&client, &ticks);
        assert!(tickets.iter().all(|t| t.try_result().unwrap().is_none()));
        gate.open();
        let (hash, revision) = micro(&client);
        until(|| {
            drop(outputs(&client));
            tickets.iter().all(|t| t.try_result().unwrap().is_some())
        });
        for ticket in &tickets {
            let done = ticket.try_result().unwrap().unwrap();
            let applied = done.result.as_ref().unwrap();
            assert!(applied.observed_revision >= revision);
            assert_eq!(applied.options.strict(), strict);
        }
        assert_eq!(node.db.view().unwrap().status().tip, Some(hash));
        assert!(!client.status().enabled);
        let mut report = worker.shutdown().unwrap();
        until(|| report.poll());
        assert!(report.status.failure.is_none());
    }
}
