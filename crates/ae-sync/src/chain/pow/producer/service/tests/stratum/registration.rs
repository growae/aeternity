use super::*;
use ae_stratum::candidate::Candidate;
use std::sync::{Mutex, mpsc};

type Wait = (mpsc::Sender<()>, mpsc::Receiver<()>);
struct Pause(Mutex<Option<Wait>>);
struct Clock(Arc<Pause>);
impl producer::Clock for Clock {
    fn now(&self) -> Result<(u64, Instant), producer::Error> {
        if let Some((entered, release)) = self.0.0.lock().unwrap().take() {
            entered.send(()).unwrap();
            release.recv_timeout(Duration::from_secs(10)).unwrap();
        }
        producer::Clock::now(&producer::SystemClock)
    }
}
fn paused(node: &Node, strict: bool) -> (producer::Worker, ReleaseSigner) {
    let pause = Arc::new(Pause(Mutex::new(None)));
    let worker = producer::Worker::spawn(
        &node.importer,
        node.generator(),
        node.keys(),
        producer::Config {
            external_key_work: true,
            strictly_follow_top: strict,
            ..node.config()
        },
        Clock(pause.clone()),
    )
    .unwrap();
    until(|| {
        drop(outputs(&worker.client()));
        let s = worker.client().status();
        s.leader && s.controls_pending == 0 && !s.promotion_pending
    });
    let (entered, entered_rx) = mpsc::channel();
    let (release, release_rx) = mpsc::sync_channel(1);
    *pause.0.lock().unwrap() = Some((entered, release_rx));
    entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    (worker, ReleaseSigner(Some(release)))
}
fn candidate(sealed: &Sealed) -> Candidate {
    let mut header = sealed.header().clone();
    header.nonce = 0;
    header.seal = [0; 42];
    Candidate::new(header).unwrap()
}
fn queued(
    client: &producer::Client,
    node: &Node,
    sealed: &Sealed,
) -> chain::pow::stratum::Admission {
    let mut reply = None;
    until(|| {
        drop(outputs(client));
        reply = client
            .queue_stratum(&node.importer.stratum_admitter(), sealed, WALL)
            .unwrap();
        reply.is_some()
    });
    reply.unwrap()
}

#[test]
fn candidate_completion_cannot_authorize_an_earlier_queued_reply() {
    let native: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../../../../tests/fixtures/erlang_stratum_candidate_order.json"
    ))
    .unwrap();
    // The native capture gates both micro phases with controlled insertion.
    // This public clock gate isolates the same four arrival/policy combinations
    // without changing the selected parent. Real micro commits are separate.
    for row in native["cases"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|r| r["gate"] == "sign")
    {
        let first = row["action"][0] == "candidate";
        let strict = row["strict"].as_bool().unwrap();
        let node = Node::with_cuckoo(true);
        let sealed = work(&node);
        let next = candidate(&sealed);
        let (worker, mut release) = paused(&node, strict);
        let client = worker.client();
        let mut old = next.header().clone();
        old.beneficiary = [7; 32];
        let old = client
            .register_stratum(&Candidate::new(old).unwrap(), 0)
            .unwrap()
            .unwrap();
        let mut registration = None;
        if first {
            registration = client.register_stratum(&next, 0).unwrap();
        }
        let mut reply = client
            .queue_stratum(&node.importer.stratum_admitter(), &sealed, WALL)
            .unwrap()
            .unwrap();
        if !first {
            registration = client.register_stratum(&next, 0).unwrap();
        }
        let registration = registration.unwrap();
        assert!(old.poll().is_none());
        assert!(registration.poll().is_none());
        release.open();
        until(|| {
            drop(outputs(&client));
            reply.poll().is_some() && registration.poll().is_some()
        });
        assert_eq!(old.poll(), Some(Ok(true)));
        assert_eq!(registration.poll(), Some(Ok(true)));
        assert_eq!(
            reply.dispatched(),
            first,
            "later candidate completion authorized an earlier reply"
        );
        assert_eq!(
            row["effects"]
                .as_array()
                .unwrap()
                .iter()
                .any(|e| e == "key_insert"),
            first
        );
        if first {
            assert!(reply.result().unwrap().is_ok());
            assert_eq!(
                node.db.view().unwrap().canonical_key(2).unwrap(),
                Some(sealed.hash())
            );
        } else {
            // Preserve native no-insertion behavior without reproducing its
            // function_clause crash on the controlled unknown-candidate reply.
            assert_eq!(row["outcome"], "function_clause");
            assert_eq!(
                reply.result().unwrap().as_ref().unwrap_err().error,
                chain::Error::Stale
            );
            assert!(node.db.view().unwrap().canonical_key(2).unwrap().is_none());
            let mut fresh = client
                .queue_stratum(&node.importer.stratum_admitter(), &sealed, WALL)
                .unwrap()
                .unwrap();
            until(|| {
                drop(outputs(&client));
                fresh.poll().is_some()
            });
            assert!(fresh.result().unwrap().is_ok());
            assert_eq!(
                node.db.view().unwrap().canonical_key(2).unwrap(),
                Some(sealed.hash())
            );
        }
        let mut report = worker.shutdown().unwrap();
        until(|| report.poll());
        assert!(report.status.failure.is_none());
    }
}

#[test]
fn candidate_registration_waits_for_real_micro_work_and_rejects_its_obsolete_parent() {
    for phase in ["sign", "micro_insert"] {
        let mut node = Node::with_cuckoo(true);
        let candidate = candidate(&work(&node));
        let (gate, entered) = commit_gate(&mut node);
        if phase == "sign" {
            gate.open();
        }
        let _open = OpenPreparation(gate.clone());
        let ticks = Arc::new(AtomicU64::new(0));
        let worker = start(&node, false, &ticks);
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
        let registration = client.register_stratum(&candidate, 0).unwrap().unwrap();
        ticks_after(&client, &ticks);
        assert!(registration.poll().is_none());
        release.open();
        gate.open();
        until(|| {
            drop(outputs(&client));
            registration.poll().is_some() && client.status().top != candidate.parent()
        });
        assert_eq!(registration.poll(), Some(Ok(false)));
        assert_ne!(client.status().top, candidate.parent());
        assert_eq!(client.status().admissions, 1);
        let mut report = worker.shutdown().unwrap();
        until(|| report.poll());
        assert!(report.status.failure.is_none());
    }
}

#[test]
fn registration_receipts_bound_capacity_and_cancellation_cannot_add_authority_later() {
    let node = Node::with_cuckoo(true);
    let sealed = work(&node);
    let candidate = candidate(&sealed);
    let (worker, mut release) = paused(&node, false);
    let client = worker.client();
    let mut tickets = vec![];
    while let Some(ticket) = client.register_stratum(&candidate, 0).unwrap() {
        tickets.push(ticket);
        assert!(tickets.len() <= 128);
    }
    assert!(!tickets.is_empty());
    for ticket in &tickets {
        ticket.cancel();
        assert_eq!(ticket.poll(), Some(Ok(false)));
    }
    release.open();
    until(|| {
        drop(outputs(&client));
        client.status().controls_pending == 0
    });
    assert!(client.register_stratum(&candidate, 0).unwrap().is_none());
    drop(tickets.pop());
    let mut reply = queued(&client, &node, &sealed);
    until(|| {
        drop(outputs(&client));
        reply.poll().is_some()
    });
    assert!(!reply.dispatched());
    assert_eq!(
        reply.result().unwrap().as_ref().unwrap_err().error,
        chain::Error::Stale
    );
    drop(reply);
    let mut fresh = None;
    until(|| {
        drop(outputs(&client));
        fresh = client.register_stratum(&candidate, 0).unwrap();
        fresh.is_some()
    });
    let fresh = fresh.unwrap();
    until(|| {
        drop(outputs(&client));
        fresh.poll().is_some()
    });
    assert_eq!(fresh.poll(), Some(Ok(true)));
    fresh.cancel();
    assert_eq!(fresh.poll(), Some(Ok(true)));
    assert!(
        client
            .queue_stratum(&node.importer.stratum_admitter(), &sealed, WALL)
            .unwrap()
            .is_none()
    );
    drop(fresh);
    let mut reply = queued(&client, &node, &sealed);
    until(|| {
        drop(outputs(&client));
        reply.poll().is_some()
    });
    assert!(reply.result().unwrap().is_ok());
    assert!(tickets.iter().all(|t| t.poll() == Some(Ok(false))));
    let mut report = worker.shutdown().unwrap();
    until(|| report.poll());
    assert!(report.status.failure.is_none());
}

#[test]
fn registration_shutdown_and_stop_retire_only_the_matching_candidate_lifetime() {
    for action in ["stop_first", "stop_last", "shutdown"] {
        let node = Node::with_cuckoo(true);
        let sealed = work(&node);
        let candidate = candidate(&sealed);
        let (worker, mut release) = paused(&node, false);
        let client = worker.client();
        let mut stop = None;
        if action == "stop_first" {
            stop = Some(client.control(control::Command::Stop).unwrap());
        }
        let registration = client.register_stratum(&candidate, 0).unwrap().unwrap();
        if action == "stop_last" {
            stop = Some(client.control(control::Command::Stop).unwrap());
        }
        if action == "shutdown" {
            client.request_shutdown();
        }
        release.open();
        until(|| {
            drop(outputs(&client));
            registration.poll().is_some()
                && stop
                    .as_ref()
                    .is_none_or(|t| t.try_result().unwrap().is_some())
        });
        let expected = match action {
            "stop_first" => Ok(false),
            "stop_last" => Ok(true),
            _ => Err(producer::Error::Closed),
        };
        assert_eq!(registration.poll(), Some(expected));
        if action != "shutdown" {
            let mut old = client
                .queue_stratum(&node.importer.stratum_admitter(), &sealed, WALL)
                .unwrap()
                .unwrap();
            until(|| {
                drop(outputs(&client));
                old.poll().is_some()
            });
            assert!(!old.dispatched());
            assert_eq!(
                old.result().unwrap().as_ref().unwrap_err().error,
                chain::Error::Stale
            );
            let fresh = client
                .register_stratum(&candidate, client.status().candidate_revision)
                .unwrap()
                .unwrap();
            until(|| {
                drop(outputs(&client));
                fresh.poll().is_some()
            });
            assert_eq!(fresh.poll(), Some(Ok(true)));
            let mut reply = client
                .queue_stratum(&node.importer.stratum_admitter(), &sealed, WALL)
                .unwrap()
                .unwrap();
            until(|| {
                drop(outputs(&client));
                reply.poll().is_some()
            });
            assert!(reply.result().unwrap().is_ok());
        }
        let mut report = worker.shutdown().unwrap();
        until(|| report.poll());
        assert!(report.status.failure.is_none());
    }
}
