use super::*;
use ae_consensus::cuckoo::{self, solver};
use ae_storage::stratum::mining as journal;
use ae_stratum::{
    candidate::Candidate, ingress::Solution, nonce::Nonce, runtime::pool::Sink, share::Effect,
};
use ae_sync::chain::pow::producer::{self, control};
use std::sync::{Mutex, mpsc};
use std::time::Instant;

struct Pause(Mutex<Option<Wait>>);
struct Clock(Arc<Pause>);
impl producer::Clock for Clock {
    fn now(&self) -> Result<(u64, Instant), producer::Error> {
        let pair = self.0.0.lock().unwrap().take();
        if let Some((entered, release)) = pair {
            entered.send(()).unwrap();
            release.recv_timeout(Duration::from_secs(20)).unwrap();
        }
        producer::Clock::now(&producer::SystemClock)
    }
}
struct Clocks(Arc<Pause>);
impl group::Clocks for Clocks {
    fn generator(&self, _: u64) -> Arc<dyn generator::Clock> {
        Arc::new(generator::SystemClock)
    }
    fn producer(&self, _: u64) -> Box<dyn producer::Clock> {
        Box::new(Clock(self.0.clone()))
    }
    fn second(&self) -> u64 {
        0
    }
}
struct Release(Option<mpsc::Sender<()>>);
impl Release {
    fn open(&mut self) {
        if let Some(s) = self.0.take() {
            let _ = s.send(());
        }
    }
}
impl Drop for Release {
    fn drop(&mut self) {
        self.open();
    }
}

struct RegistrationClocks {
    producer: Arc<Pause>,
    preparation: Arc<super::Gate>,
}
impl group::Clocks for RegistrationClocks {
    fn generator(&self, _: u64) -> Arc<dyn generator::Clock> {
        Arc::new(generator::SystemClock)
    }
    fn producer(&self, _: u64) -> Box<dyn producer::Clock> {
        Box::new(Clock(self.producer.clone()))
    }
    fn preparation(&self, _: u64) -> Arc<dyn generator::Clock> {
        self.preparation.clone()
    }
    fn second(&self) -> u64 {
        0
    }
}

fn prepared(lab: &Lab) -> Prepared {
    let cfg = Configuration::from_value(json!({
        "fork_management":{"network_id":"ae_configured_services"},
        "system":{"dev_mode":true,"custom_prefunded_accs_file":"alloc.json"},
        "chain":{"hard_forks":{"1":0,"6":1},"consensus":{"0":{"type":"pow_cuckoo"}}},
        "mining":{"cuckoo":{"edge_bits":15}}
    }))
    .unwrap();
    let context = Context::new(Directories {
        home: "release".into(),
        data: "data".into(),
        log: "log".into(),
    })
    .unwrap();
    let open = configured::Prepared::load(
        &cfg.resolve(&context).unwrap(),
        None,
        &lab.0,
        &empty(),
        &Specification::from_value(&profile::default_value()).unwrap(),
        Default::default(),
        &6_000_000u64.into(),
        Default::default(),
        Default::default(),
    )
    .unwrap()
    .open("chain", Default::default())
    .unwrap();
    let rules = open.pow_rules(3000, Default::default());
    assert_eq!(rules.admission.edge_bits.get(), 15);
    Prepared::new(open, rules, Default::default(), Default::default()).unwrap()
}
fn solve(candidate: &Candidate) -> Solution {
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
            let solution = Solution {
                nonce: Nonce(nonce),
                proof: Box::new(proof),
            };
            assert!(
                cuckoo::verify_key_seal_with_edge_bits(
                    candidate.seal(&solution).unwrap().header(),
                    cuckoo::EdgeBits::new(15).unwrap()
                )
                .unwrap()
            );
            return solution;
        }
    }
    panic!("bounded small-graph search exhausted")
}

#[tokio::test]
async fn durable_stratum_submission_orders_controls_and_accounts_each_real_solution_once() {
    // Producer unit tests exercise both blocked micro phases. This test pauses
    // the public producer clock to confirm ingress -> journal -> shared queue
    // ordering through the real supervised accounting owner with valid seals.
    for strict in [false, true] {
        for (first, stop, retire) in [
            (true, true, false),
            (false, true, false),
            (true, false, false),
            (false, false, false),
            (true, false, true),
        ] {
            let lab = Lab::new();
            let p = prepared(&lab);
            let db = p.configured().chain().database().clone();
            let mut stratum_config = configuration(&lab);
            stratum_config.transport.session.edge_bits = 15;
            let pause = Arc::new(Pause(Mutex::new(None)));
            let running = root::launch(
                p,
                settings(&lab, stratum_config),
                Arc::new(Clocks(pause.clone())),
                || Ok(Default::default()),
            )
            .unwrap();
            let h = running.handle();
            root_ready(&h, 1).await;
            let start = h
                .control(control::Command::Start(control::Options {
                    strictly_follow_top: Some(strict),
                }))
                .unwrap();
            until(|| {
                drain(&h);
                start.try_result().unwrap().is_some()
            })
            .await;
            drop(start);
            let owner = h.stratum().unwrap();
            let mining = owner.accounting.mining().unwrap();
            until(|| mining.production_status().unwrap().published > 0).await;
            let work = mining.production_status().unwrap().last.unwrap();
            let solution = solve(&work.candidate);
            let sealed = work.candidate.seal(&solution).unwrap();
            let producer = h.production().unwrap().current().unwrap().producer;
            let generation = h.production().unwrap().current().unwrap().id;
            until(|| {
                drain(&h);
                let s = producer.status();
                s.controls_pending == 0 && !s.stratum_active
            })
            .await;
            let revision = producer.status().request_revision;
            let epoch = mining.epoch();
            let (entered, entered_rx) = mpsc::channel();
            let (release, release_rx) = mpsc::channel();
            let mut release = Release(Some(release));
            *pause.0.lock().unwrap() = Some((entered, release_rx));
            entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            let command = if stop {
                control::Command::Stop
            } else {
                control::Command::Start(control::Options {
                    strictly_follow_top: Some(!strict),
                })
            };
            let mut ticket = None;
            if !first {
                ticket = Some(h.control(command).unwrap());
            }
            let receipt = owner
                .accounting
                .submit(&[
                    Effect::SubmitShare {
                        account: "ak_miner".into(),
                        target: work.candidate.work().unwrap().block_target,
                        hash: work.candidate.hash(),
                    },
                    Effect::SubmitSolution {
                        hash: work.candidate.hash(),
                        nonce: solution.nonce,
                        proof: solution.proof.clone(),
                    },
                ])
                .unwrap();
            let id = receipt.id;
            assert_eq!(within(receipt.completion).await.unwrap(), id);
            until(|| producer.status().request_revision == revision + if first { 1 } else { 2 })
                .await;
            let pending = mining.get(id).unwrap().unwrap();
            assert_eq!(pending.state, journal::State::Submitting);
            assert_eq!(pending.attempts, 1);
            if retire {
                producer.request_shutdown();
            } else if first {
                ticket = Some(h.control(command).unwrap());
            }
            assert!(
                ticket
                    .as_ref()
                    .is_none_or(|t| t.try_result().unwrap().is_none())
            );
            release.open();
            until(|| {
                drain(&h);
                ticket
                    .as_ref()
                    .is_none_or(|t| t.try_result().unwrap().is_some())
                    && mining
                        .get(id)
                        .unwrap()
                        .is_some_and(|r| matches!(r.state, journal::State::Done(_)))
            })
            .await;
            let record = mining.get(id).unwrap().unwrap();
            assert_eq!(record.attempts, 1);
            assert_eq!(record.epoch, epoch);
            assert_eq!(record.accounted_key, pending.accounted_key);
            assert_eq!(record.receipt, pending.receipt);
            let completed = ticket.as_ref().map(|t| t.try_result().unwrap().unwrap());
            if let Some(applied) = &completed {
                assert_eq!(applied.result.as_ref().unwrap().options.strict(), strict);
            }
            if (stop && !first) || retire {
                assert!(matches!(
                    record.state,
                    journal::State::Done(journal::Outcome::Rejected {
                        reason: journal::Rejection::Stale,
                        ..
                    })
                ));
                assert!(db.view().unwrap().block(sealed.hash()).unwrap().is_none());
            } else {
                let applied = completed.as_ref().unwrap().result.as_ref().unwrap();
                let journal::State::Done(journal::Outcome::Accepted(journal::Accepted::Committed(
                    committed,
                ))) = record.state
                else {
                    panic!("{:?}", record.state)
                };
                assert_eq!(
                    db.view().unwrap().canonical_key(1).unwrap(),
                    Some(sealed.hash())
                );
                if first {
                    assert!(applied.observed_revision >= committed);
                } else {
                    assert!(applied.observed_revision < committed);
                }
            }
            if retire {
                until(|| {
                    drain(&h);
                    h.production()
                        .unwrap()
                        .current()
                        .is_some_and(|g| g.id != generation)
                        && h.status().ready
                })
                .await;
            }
            assert_eq!(h.status().stratum_starts, 1);
            assert_eq!(mining.epoch(), epoch);
            let exit = running.shutdown().await.unwrap();
            assert_root_joined(&exit);
            assert!(exit.status.failure.is_none(), "{:?}", exit.status);
        }
    }
}

#[tokio::test]
async fn durable_candidate_registration_waits_for_capacity_and_survives_stop_and_replacement() {
    for action in ["publish", "stop", "replace", "capacity"] {
        let lab = Lab::new();
        let p = prepared(&lab);
        let mut config = configuration(&lab);
        config.transport.session.edge_bits = 15;
        let pause = Arc::new(Pause(Mutex::new(None)));
        let (prepared_entered, prepared_rx) = mpsc::channel();
        let (preparation_release, preparation_rx) = mpsc::channel();
        let mut preparation_release = Release(Some(preparation_release));
        let running = root::launch(
            p,
            settings(&lab, config),
            Arc::new(RegistrationClocks {
                producer: pause.clone(),
                preparation: Arc::new(super::Gate(Mutex::new(Some((
                    prepared_entered,
                    preparation_rx,
                ))))),
            }),
            || Ok(Default::default()),
        )
        .unwrap();
        let h = running.handle();
        root_ready(&h, 1).await;
        prepared_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let owner = h.stratum().unwrap();
        let mining = owner.accounting.mining().unwrap();
        let epoch = mining.epoch();
        let group = h.production().unwrap().current().unwrap();
        let producer = group.producer;
        let generation = group.id;
        until(|| {
            drain(&h);
            let s = producer.status();
            s.controls_pending == 0 && !s.promotion_pending
        })
        .await;
        let (entered, entered_rx) = mpsc::channel();
        let (release, release_rx) = mpsc::channel();
        let mut release = Release(Some(release));
        *pause.0.lock().unwrap() = Some((entered, release_rx));
        entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let revision = producer.status().request_revision;
        let mut controls = vec![];
        if action == "stop" {
            controls.push(h.control(control::Command::Stop).unwrap());
        } else if action == "capacity" {
            loop {
                match h.control(control::Command::Start(Default::default())) {
                    Ok(ticket) => controls.push(ticket),
                    Err(root::Error::Control(control::Error::Busy)) => break,
                    Err(error) => panic!("{error:?}"),
                }
                assert!(controls.len() <= 128);
            }
            assert!(!controls.is_empty());
        }
        preparation_release.open();
        until(|| {
            let s = mining.production_status().unwrap();
            s.waiting_registration
                && s.preparing.is_none()
                && if action == "capacity" {
                    s.retries > 0
                } else {
                    producer.status().request_revision == revision + controls.len() as u64 + 1
                }
        })
        .await;
        assert_eq!(mining.production_status().unwrap().published, 0);
        assert_eq!(mining.production_status().unwrap().broadcasts, 0);
        assert!(mining.info().unwrap().active.is_empty());
        if action == "replace" {
            producer.request_shutdown();
        }
        release.open();
        if action == "capacity" {
            until(|| {
                drain(&h);
                controls.iter().all(|t| t.try_result().unwrap().is_some())
            })
            .await;
            // Completed requests still hold credits through their receipts.
            let retries = mining.production_status().unwrap().retries;
            until(|| {
                drain(&h);
                mining.production_status().unwrap().retries > retries
            })
            .await;
            assert_eq!(mining.production_status().unwrap().published, 0);
            assert_eq!(
                producer.status().request_revision,
                revision + controls.len() as u64
            );
            drop(controls.pop());
        }
        until(|| {
            drain(&h);
            mining.production_status().unwrap().published == 1
                && mining.production_status().unwrap().broadcasts == 1
                && (action != "replace"
                    || h.production()
                        .unwrap()
                        .current()
                        .is_some_and(|g| g.id != generation))
        })
        .await;
        if action == "publish" {
            assert_eq!(producer.status().request_revision, revision + 1);
        }
        if action == "stop" {
            assert!(
                controls[0]
                    .try_result()
                    .unwrap()
                    .unwrap()
                    .result
                    .as_ref()
                    .unwrap()
                    .stop_mining
            );
            assert_eq!(producer.status().candidate_revision, 1);
        }
        assert!(!mining.production_status().unwrap().waiting_registration);
        assert_eq!(mining.info().unwrap().active.len(), 1);
        assert_eq!(mining.epoch(), epoch);
        assert_eq!(h.status().stratum_starts, 1);
        drop(controls);
        let report = running.shutdown().await.unwrap();
        assert_root_joined(&report);
        assert!(report.status.failure.is_none(), "{:?}", report.status);
    }
}
