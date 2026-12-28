use super::*;
use ae_mempool::pool::Location;
use ae_storage::{pinning_agent as journal, pinning_children as durable};
use ae_sync::parent_blocks::{Backend, Config as HttpConfig};
use ae_types::Hash256;
use serde_json::Value;
use std::{fs, path::PathBuf};

#[path = "native_parent/finalization.rs"]
mod finalization;
#[path = "native_parent/history.rs"]
mod history;
#[path = "native_parent/process_recovery.rs"]
mod process_recovery;
#[path = "native_parent/recovery.rs"]
mod recovery;
#[path = "native_parent/reorganization.rs"]
mod reorganization;
#[path = "native_parent/second_pin.rs"]
mod second_pin;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Scenario {
    Proof,
    Accepted,
    Late,
    ParentRecovery,
    ParentReorg,
    ProofReorg,
    FinalizedReorg,
    ReplacementEntropy,
    LiveElection,
    LivePayout,
    FourthPin,
    ThroughPin(u64),
    SecondPin,
    ProcessRecovery,
}

struct Control {
    root: PathBuf,
    sequence: u64,
    deadline: Instant,
}
impl Control {
    fn limit(name: &str) -> usize {
        match name {
            // Both files retain custody snapshots across all epochs.
            "process-resume.json" | "child-result.json" => 4 << 20,
            _ => 1 << 20,
        }
    }
    fn read(&self, name: &str) -> Value {
        let path = self.root.join(name);
        loop {
            assert!(
                Instant::now() < self.deadline,
                "native bridge response {name}"
            );
            match fs::metadata(&path) {
                Ok(meta) => {
                    assert!(meta.is_file() && meta.len() <= Self::limit(name) as u64);
                    return serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
                Err(e) => panic!("{e}"),
            }
            thread::sleep(Duration::from_millis(2));
        }
    }
    fn write(&self, name: &str, value: &Value) {
        let raw = serde_json::to_vec(value).unwrap();
        assert!(raw.len() <= Self::limit(name));
        let target = self.root.join(name);
        assert!(!target.exists());
        let temporary = target.with_extension("partial");
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)
            .unwrap();
        std::io::Write::write_all(&mut file, &raw).unwrap();
        file.sync_all().unwrap();
        drop(file);
        fs::rename(temporary, target).unwrap();
    }
    fn command(&mut self, operation: &str, hash: Option<&str>) -> Value {
        self.sequence += 1;
        assert!(self.sequence <= 50);
        self.write(
            &format!("command-{}.json", self.sequence),
            &json!({"sequence":self.sequence,"operation":operation,"hash":hash}),
        );
        let result = self.read(&format!("reply-{}.json", self.sequence));
        assert_eq!(result["sequence"], self.sequence);
        result
    }
}
// A failed assertion still joins the actual owner before the database is dropped.
struct Owned(Option<Conductor<Otp26>>);
impl Owned {
    fn live(&mut self) -> &mut Conductor<Otp26> {
        self.0.as_mut().unwrap()
    }
    fn join(&mut self) {
        let joined = shutdown(self.0.take().unwrap());
        assert!(joined.pinning.as_ref().is_some_and(Result::is_ok));
    }
}
impl Drop for Owned {
    fn drop(&mut self) {
        if let Some(owner) = self.0.take() {
            drop(owner.shutdown());
        }
    }
}
fn checkpoint(node: &Node) -> journal::Checkpoint {
    node.db.pinning_agent(Default::default()).unwrap().unwrap()
}
fn records(node: &Node) -> Vec<durable::Record> {
    node.db
        .pinning_children()
        .unwrap()
        .records(Default::default())
        .unwrap()
}
fn start_live(node: &Node, endpoint: &parent_pins::Node) -> Owned {
    let backend = Arc::new(
        Backend::new(
            vec![endpoint.clone()],
            HttpConfig {
                request_timeout: Duration::from_secs(2),
                ..Default::default()
            },
        )
        .unwrap(),
    );
    let mut cfg = configuration_at(node, endpoint);
    cfg.parent.hosts = backend.hosts();
    // Ordinary constructor installs actual selected-state parent targets.
    Owned(Some(
        Conductor::start(
            node.db.clone(),
            node.config.clone(),
            [12, 13, 14]
                .into_iter()
                .map(|n| {
                    let k = signer(n);
                    (k.public_key(), k)
                })
                .collect(),
            cfg,
            backend,
        )
        .unwrap(),
    ))
}
struct Drive {
    wall: u64,
    clock: Instant,
    deadline: Instant,
    reports: Vec<pinning::Report>,
}
impl Drive {
    fn step(&mut self, c: &mut Conductor<Otp26>) -> (Progress, Option<production::Completed>) {
        assert!(
            Instant::now() < self.deadline,
            "live parent/child stalled: {:?}",
            c.status()
        );
        let progress = tick(c, &mut self.wall, &mut self.clock);
        assert!(
            c.pinning().unwrap().status().failure.is_none(),
            "{:?}",
            c.pinning().unwrap().status()
        );
        let completed = match c.take_output() {
            Some(Output::Pinning(report)) => {
                assert!(report.error.is_none(), "{report:?}");
                self.reports.push(*report);
                None
            }
            Some(Output::Attempt(done)) => Some(done),
            Some(Output::Stopped(stopped)) => {
                assert!(stopped.admission.as_ref().is_none_or(Result::is_ok));
                None
            }
            None => None,
            Some(other) => panic!("unexpected live owner output {other:?}"),
        };
        (progress, completed)
    }
    fn settle(&mut self, node: &Node, c: &mut Conductor<Otp26>) {
        assert!(!c.status().producing);
        let revision = node.db.view().unwrap().status().revision;
        loop {
            let (_, done) = self.step(c);
            assert!(done.is_none());
            if !c.status().stopping
                && c.pinning().unwrap().status().cursor.revision() >= revision
                && checkpoint(node).pending.is_none()
            {
                break;
            }
        }
    }
    fn key(&mut self, node: &Node, c: &mut Conductor<Otp26>) -> (u64, bool) {
        c.start_production().unwrap();
        self.finish_key(node, c)
    }
    fn finish_key(&mut self, node: &Node, c: &mut Conductor<Otp26>) -> (u64, bool) {
        loop {
            let (_, done) = self.step(c);
            if let Some(done) = done {
                if let production::Outcome::Produced { key, is_eoe, .. } = done.outcome {
                    c.stop_production().unwrap();
                    if is_eoe && process_recovery::waiting_for_reply() {
                        process_recovery::interrupt_before_reply(node, c, self);
                    }
                    self.settle(node, c);
                    let view = node.db.view().unwrap();
                    view.verify_tip().unwrap();
                    let block = view.require_block(key.hash).unwrap();
                    let height = block.header().common().height;
                    assert_eq!(view.canonical_key(height).unwrap(), Some(key.hash));
                    return (height, is_eoe);
                }
            }
        }
    }
}
fn included(node: &Node, record: &durable::Record) -> Hash256 {
    let tx = record.signed().unwrap();
    let view = node.db.view().unwrap();
    view.verify_tip().unwrap();
    let hash = view
        .location(tx.hash())
        .unwrap()
        .expect("child transaction is canonically included");
    assert_eq!(
        view.transaction(tx.hash()).unwrap().unwrap().encode(),
        record.transaction
    );
    assert_eq!(
        node.db.pool_view().unwrap().location(tx.hash()).unwrap(),
        Location::Block(hash)
    );
    hash
}

fn checkpoint_observation(value: &journal::Checkpoint) -> Value {
    assert!(value.pending.is_none());
    json!({"version":value.version,"binding":hex::encode(value.binding.0),
        "consumed":hex::encode(value.consumed.encode()),"completed":value.completed,
        "enabled":value.state.enabled,"pending":null,
        "active":value.state.active.as_ref().map(|active| json!({
            "next_last":active.next_last.to_string(),
            "parent_hash":active.parent_hash.as_ref().map(hex::encode),
            "child_note":active.child_note,"leader":hex::encode(active.leader.0)}))})
}
fn custody_observation(record: &durable::Record) -> Value {
    let Some(durable::Receipt::Submitted(submission)) = &record.receipt else {
        panic!("expected the original successful submission receipt")
    };
    let ae_mempool::pool::PushOutcome::Accepted {
        hash,
        inserted,
        event,
    } = submission.outcome
    else {
        panic!("expected accepted child transaction")
    };
    let signed = record.signed().unwrap();
    assert_eq!(hash, signed.hash());
    json!({"intent_id":hex::encode(record.intent.id().unwrap().0),
        "network":hex::encode(&record.intent.network),
        "parent_chain":format!("{:?}",record.intent.parent_chain),
        "parent_network":hex::encode(&record.intent.parent_network),
        "parent_hash":hex::encode(&record.intent.parent_hash),
        "leader":hex::encode(record.intent.leader.0),
        "kind":match record.intent.kind {
            durable::Kind::Note=>json!({"note":true}),
            durable::Kind::Proof(contract)=>json!({"proof":hex::encode(contract)})},
        "transaction":hex::encode(&record.transaction),"transaction_hash":hex::encode(hash.0),
        "receipt":{"kind":"submitted","chain":hex::encode(submission.chain.encode()),
            "revision":submission.revision,"inserted":inserted,"event":format!("{event:?}")}})
}
fn observation(node: &Node, phase: &str) -> Value {
    let view = node.db.view().unwrap();
    view.verify_tip().unwrap();
    let status = view.status();
    let tip = status.tip.unwrap();
    let record = view.require_record(tip).unwrap();
    json!({"phase":phase,"status":hex::encode(status.encode()),
        "selected_block":hex::encode(view.require_block(tip).unwrap().encode().unwrap()),
        "state_record":hex::encode(record.encode()),
        "state_root":hex::encode(record.roots.state.hash().0),
        "roots":record.roots.array().map(|root|root.map(|h|hex::encode(h.0))),
        "checkpoint":checkpoint_observation(&checkpoint(node)),
        "custody":records(node).iter().map(custody_observation).collect::<Vec<_>>()})
}
fn proof_call(node: &Node, proof: &durable::Record, block: Hash256) -> ae_state::calls::Call {
    let durable::Kind::Proof(target) = proof.intent.kind else {
        panic!("proof target")
    };
    let signed = proof.signed().unwrap();
    let TransactionLeaf::Contract(tx) = signed.transaction().leaf() else {
        panic!("proof call")
    };
    let id = ae_state::calls::call_id(tx.actor().value, tx.nonce(), target);
    let view = node.db.view().unwrap();
    let trees = view.trees(block, Default::default()).unwrap();
    let call = trees.calls.lookup(&target, id.0).unwrap().unwrap();
    assert_eq!(call.return_type, ae_state::calls::ReturnType::Ok);
    assert_eq!(call.caller, tx.actor());
    assert_eq!(&call.nonce, tx.nonce());
    assert_eq!(call.contract, target);
    assert_eq!(
        call.height,
        view.require_header(block).unwrap().common().height.into()
    );
    call
}

#[test]
#[ignore = "requires the pinned original AE parent owners and bounded localhost coordinator"]
fn live_native_ae_parent_inclusion_preserves_child_note_and_proof_across_reopen() {
    exercise(Scenario::Proof);
}

#[test]
#[ignore = "requires the pinned original AE parent owners and bounded localhost coordinator"]
fn live_native_ae_parent_pin_credits_second_epoch_reward_and_survives_reopen() {
    exercise(Scenario::Accepted);
}

#[test]
#[ignore = "requires the pinned original AE parent owners and bounded localhost coordinator"]
fn live_native_ae_parent_late_pin_carries_reward_into_next_epoch() {
    exercise(Scenario::Late);
}

#[test]
#[ignore = "requires the pinned original AE parent owners and bounded localhost coordinator"]
fn live_native_ae_parent_reopen_preserves_pending_and_included_pins() {
    exercise(Scenario::ParentRecovery);
}

#[test]
#[ignore = "requires the pinned original AE parent owners and bounded localhost coordinator"]
fn live_native_ae_parent_reorganization_updates_pin_location_without_duplicate_children() {
    exercise(Scenario::ParentReorg);
}

#[test]
#[ignore = "requires the pinned original AE parent owners and bounded localhost coordinator"]
fn live_native_ae_parent_reorganization_holds_pin_pending_across_proof_reopen_and_finalizes_once() {
    exercise(Scenario::ProofReorg);
}

#[test]
#[ignore = "requires the pinned original AE parent owners and bounded localhost coordinator"]
fn live_native_ae_parent_reorganization_after_reward_preserves_child_and_accepts_next_note() {
    exercise(Scenario::FinalizedReorg);
}

#[test]
#[ignore = "requires the pinned original AE parent owners and bounded localhost coordinator"]
fn live_native_ae_parent_reorganization_uses_replacement_entropy_at_key_nine() {
    exercise(Scenario::ReplacementEntropy);
}

#[test]
#[ignore = "requires the pinned original AE parent owners and bounded localhost coordinator"]
fn live_native_ae_parent_reorganization_keeps_cache_through_key_nine_election() {
    exercise(Scenario::LiveElection);
}

#[test]
#[ignore = "requires the pinned original AE parent with the third pin inclusion command"]
fn live_native_ae_parent_key_twelve_distributes_the_second_pin_after_a_fork() {
    exercise(Scenario::LivePayout);
}

#[test]
#[ignore = "requires the pinned original AE parent with the second fork command"]
fn live_native_ae_parent_fourth_pin_survives_a_fork_after_seed_selection() {
    exercise(Scenario::FourthPin);
}

#[test]
#[ignore = "requires the pinned original AE parent with the fifth pin inclusion command"]
fn live_native_ae_parent_fifth_pin_uses_the_retained_seed_and_pays_the_fourth() {
    exercise(Scenario::ThroughPin(5));
}

#[test]
#[ignore = "requires the pinned original AE parent with the sixth pin inclusion command"]
fn live_native_ae_parent_sixth_pin_advances_the_schedule_and_pays_the_fifth() {
    exercise(Scenario::ThroughPin(6));
}

#[test]
#[ignore = "requires the pinned original AE parent with the seventh pin inclusion command"]
fn live_native_ae_parent_seventh_pin_advances_the_schedule_and_pays_the_sixth() {
    exercise(Scenario::ThroughPin(7));
}

#[test]
#[ignore = "requires the pinned original AE parent with the eighth pin inclusion command"]
fn live_native_ae_parent_eighth_pin_uses_restaked_weights_and_pays_the_seventh() {
    exercise(Scenario::ThroughPin(8));
}

#[test]
#[ignore = "requires the pinned original AE parent through the ninth inclusion"]
fn live_native_ae_parent_ninth_pin_pays_the_eighth_into_a_future_stake_lock() {
    exercise(Scenario::ThroughPin(9));
}

#[test]
#[ignore = "requires the pinned original AE parent through the twelfth inclusion"]
fn live_native_ae_parent_later_pins_activate_the_epoch_thirteen_stake_lock() {
    exercise(Scenario::ThroughPin(12));
}

#[test]
#[ignore = "requires the pinned original AE parent through pin 21"]
fn live_native_ae_parent_later_pins_pay_the_eighteenth_and_cross_key_64() {
    exercise(Scenario::ThroughPin(21));
}

#[test]
#[ignore = "requires the pinned original AE parent through pin 21"]
fn live_native_ae_parent_restart_after_nineteenth_inclusion_preserves_later_payouts() {
    process_recovery::exercise(Scenario::ThroughPin(21));
}

#[test]
#[ignore = "requires the pinned original AE parent through the eighteenth inclusion"]
fn live_native_ae_parent_epoch_nineteen_uses_the_first_stake_above_u64() {
    exercise(Scenario::ThroughPin(18));
}

#[test]
#[ignore = "requires the pinned original AE parent through the eighteenth inclusion"]
fn live_native_ae_parent_epoch_nineteen_restarts_with_large_validator_weights() {
    process_recovery::exercise(Scenario::ThroughPin(18));
}

#[test]
#[ignore = "requires the pinned original AE parent and an owned disposable child process"]
fn live_native_ae_parent_process_loss_with_sixth_pin_pending_preserves_turnover_and_payout() {
    process_recovery::exercise_pending();
}

#[test]
#[ignore = "requires the pinned original AE parent through the thirteenth inclusion"]
fn live_native_ae_parent_thirteenth_pin_pays_the_twelfth_with_epoch_fourteen_weights() {
    exercise(Scenario::ThroughPin(13));
}

#[test]
#[ignore = "requires the pinned original AE parent through the thirteenth inclusion"]
fn live_native_ae_parent_process_restart_after_thirteenth_inclusion_preserves_epoch_fourteen() {
    process_recovery::exercise(Scenario::ThroughPin(13));
}

#[test]
#[ignore = "requires the pinned original AE parent owners and bounded localhost coordinator"]
fn live_native_ae_parent_second_pin_pays_next_epoch_and_preserves_staking_rewards() {
    exercise(Scenario::SecondPin);
}

#[test]
#[ignore = "requires the pinned original AE parent owners and bounded localhost coordinator"]
fn live_native_ae_parent_process_restart_preserves_pin_custody_and_reward() {
    process_recovery::exercise(Scenario::ProcessRecovery);
}

#[test]
#[ignore = "requires the pinned original AE parent owners and bounded localhost coordinator"]
fn live_native_ae_parent_process_restart_pays_second_pin_and_preserves_staking_rewards() {
    process_recovery::exercise(Scenario::SecondPin);
}

#[test]
#[ignore = "requires the pinned original AE parent and a withheld first POST response"]
fn live_native_ae_parent_process_loss_before_parent_reply_preserves_first_pin_and_rewards() {
    process_recovery::exercise_submission_loss(0, false);
}

#[test]
#[ignore = "requires the original AE parent with dropped transaction lookup connections"]
fn live_native_ae_parent_recovery_retries_only_unanswered_spend_lookups() {
    process_recovery::exercise_submission_loss(2, false);
}

#[test]
#[ignore = "requires the original AE parent to hold the recovery GET during shutdown"]
fn live_native_ae_parent_shutdown_during_recovery_preserves_the_undecided_spend() {
    process_recovery::exercise_submission_loss(3, true);
}

fn exercise(scenario: Scenario) {
    let root = PathBuf::from(std::env::var("AE_NATIVE_PARENT_CONTROL").unwrap());
    assert!(root.is_absolute() && root.is_dir());
    let deadline = Instant::now() + Duration::from_secs(80);
    let mut control = Control {
        root,
        sequence: 0,
        deadline,
    };
    let ready = control.read("ready.json");
    assert_eq!(ready["network"], "parent_network");
    assert_eq!(ready["signer"], hex::encode(signer(99).public_key().0));
    assert_eq!(ready["top"]["status"], 200);
    let parent_height = if matches!(
        scenario,
        Scenario::Accepted
            | Scenario::ParentRecovery
            | Scenario::ParentReorg
            | Scenario::ProofReorg
            | Scenario::FinalizedReorg
            | Scenario::ReplacementEntropy
            | Scenario::LiveElection
            | Scenario::LivePayout
            | Scenario::FourthPin
            | Scenario::ThroughPin(_)
            | Scenario::SecondPin
            | Scenario::ProcessRecovery
    ) {
        8
    } else {
        23
    };
    assert_eq!(ready["top"]["body"]["height"], parent_height);
    let port = ready["port"]
        .as_u64()
        .filter(|p| *p > 0 && *p <= 65535)
        .unwrap();
    let endpoint = parent_pins::Node::new(
        parent_pins::Chain::Aeternity,
        &format!("http://127.0.0.1:{port}"),
        None,
    )
    .unwrap();
    let mut node = Node::at_path(control.root.join("rust-child"), 1);
    let interrupted = process_recovery::recover_submission(&node, &control);
    let mut owner = start_live(&node, &endpoint);
    if scenario != Scenario::Proof {
        finalization::poll_top(owner.live());
    }
    let mut drive = Drive {
        wall: 1000,
        clock: Instant::now(),
        deadline,
        reports: vec![],
    };
    let mut first_eoe = None;
    if let Some(wall) = interrupted {
        drive.wall = wall;
        drive.settle(&node, owner.live());
        process_recovery::check_reconciled(&node, &control);
        first_eoe = Some(3);
    }
    for _ in 0..4 {
        if first_eoe.is_some() {
            break;
        }
        let (height, eoe) = drive.key(&node, owner.live());
        if eoe {
            first_eoe = Some(height);
            break;
        }
    }
    let eoe = first_eoe.expect("actual finalized first child epoch");
    let pending = control.command("snapshot", None);
    assert_eq!(pending["posts"], 1);
    assert_eq!(pending["snapshot"]["lookup"]["body"]["block_height"], -1);
    assert_eq!(pending["snapshot"]["state"], ready["before"]["state"]);
    assert_eq!(pending["snapshot"]["account"], ready["before"]["account"]);
    let post = &pending["posted"][0];
    let raw = hex::decode(post["wire"].as_str().unwrap()).unwrap();
    let parent = SignedTransaction::<Spend>::decode(&raw).unwrap();
    let parent_hash = api::encode(ApiType::TxHash, &parent.hash().0);
    assert_eq!(hex::encode(parent.hash().0), post["hash"]);
    assert_eq!(parent.transaction().sender(), signer(99).public_key());
    assert_eq!(parent.transaction().amount(), &1.into());
    let profile = node
        .db
        .view()
        .unwrap()
        .protocol_profile(&node.config.profile.network, 1, node.config.limits.history)
        .unwrap();
    let fee = Unsigned::from(profile.protocol_at(1).unwrap().minimum_gas_price().max(1))
        .mul_u64(1_000_000);
    assert_eq!(parent.transaction().fee(), &fee);
    assert_eq!(fee.to_u64().unwrap().to_string(), post["fee"]);
    let pin = ae_hyperchain::pin::decode_parent(parent.transaction().payload(), 4096).unwrap();
    assert_eq!(pin.height, BigInt::from(eoe));
    assert_eq!(
        pin.block_hash,
        node.db
            .view()
            .unwrap()
            .canonical_key(eoe)
            .unwrap()
            .unwrap()
            .0
    );
    let saved = checkpoint(&node);
    let active = saved.state.active.as_ref().unwrap();
    assert!(saved.state.enabled && !active.child_note && saved.pending.is_none());
    assert_eq!(active.parent_hash.as_deref(), Some(parent_hash.as_bytes()));
    assert!(records(&node).is_empty());
    assert!(children(&drive.reports).is_empty());
    let mut observations = vec![observation(&node, "parent-pending")];
    let mut parent_restarts = vec![];
    if scenario == Scenario::ParentRecovery {
        parent_restarts.push(recovery::restart(
            &node,
            &mut control,
            &pending["snapshot"],
            &pending["posted"],
            1,
        ));
    }
    let proof_height = u64::try_from(active.next_last.clone()).unwrap();
    assert!(
        eoe + 1 < proof_height,
        "fixture leaves a real restart boundary before proof"
    );
    let mut accepted = control.command("include", post["hash"].as_str());
    let mut actual_parent_height = accepted["included"]["top"]["height"].as_u64().unwrap();
    assert!(actual_parent_height > 0);
    assert_eq!(
        accepted["included"]["lookup"]["body"]["block_height"],
        actual_parent_height
    );
    assert_eq!(accepted["included"]["members"], json!([]));
    let before_balance = ready["before"]["account"]["balance"]
        .as_str()
        .unwrap()
        .parse::<u64>()
        .unwrap();
    let after_balance = accepted["included"]["account"]["balance"]
        .as_str()
        .unwrap()
        .parse::<u64>()
        .unwrap();
    assert_eq!(before_balance - after_balance, fee.to_u64().unwrap());
    assert_eq!(accepted["included"]["account"]["nonce"], 1);
    assert_ne!(accepted["included"]["state"], ready["before"]["state"]);
    if scenario == Scenario::ParentRecovery {
        parent_restarts.push(recovery::restart(
            &node,
            &mut control,
            &accepted["closed"],
            &pending["posted"],
            2,
        ));
    }
    let (note_height, is_eoe) = drive.key(&node, owner.live());
    assert_eq!(note_height, eoe + 1);
    assert!(!is_eoe);
    let saved = checkpoint(&node);
    assert!(saved.state.active.as_ref().unwrap().child_note);
    let note = records(&node);
    assert_eq!(note.len(), 1);
    assert_eq!(note[0].intent.kind, durable::Kind::Note);
    assert_eq!(note[0].intent.parent_hash, parent_hash.as_bytes());
    assert!(matches!(
        note[0].receipt,
        Some(durable::Receipt::Submitted(_))
    ));
    let note_signed = note[0].signed().unwrap();
    assert_eq!(
        node.db
            .pool_view()
            .unwrap()
            .location(note_signed.hash())
            .unwrap(),
        Location::Pool
    );
    observations.push(observation(&node, "note-admitted"));
    let mut parent_reorganization = if scenario == Scenario::ParentReorg {
        let report = reorganization::exercise(&node, owner.live(), &mut control, &parent_hash);
        accepted = report["reincluded"].clone();
        actual_parent_height = accepted["included"]["top"]["height"].as_u64().unwrap();
        report
    } else {
        Value::Null
    };
    let weak = Arc::downgrade(&node.db);
    owner.join();
    node = node.reopen();
    assert!(weak.upgrade().is_none());
    assert_eq!(checkpoint(&node), saved);
    assert_eq!(records(&node), note);
    observations.push(observation(&node, "first-reopen"));
    owner = start_live(&node, &endpoint);
    if scenario != Scenario::Proof {
        finalization::poll_top(owner.live());
    }
    assert_eq!(owner.live().pinning().unwrap().status().state, saved.state);
    drive.settle(&node, owner.live());
    let restored = control.command("snapshot", None);
    assert_eq!(restored["posts"], 1);
    assert_eq!(restored["posted"], pending["posted"]);
    assert_eq!(restored["snapshot"]["lookup"], accepted["closed"]["lookup"]);
    let (height, is_eoe) = drive.key(&node, owner.live());
    assert_eq!(height, proof_height);
    assert!(!is_eoe);
    let both = records(&node);
    assert_eq!(both.len(), 2);
    assert!(both.contains(&note[0]));
    let proof = both
        .iter()
        .find(|r| matches!(r.intent.kind, durable::Kind::Proof(_)))
        .unwrap();
    assert_eq!(proof.intent.parent_hash, parent_hash.as_bytes());
    assert!(matches!(
        proof.receipt,
        Some(durable::Receipt::Submitted(_))
    ));
    let proof_signed = proof.signed().unwrap();
    assert_eq!(
        node.db
            .pool_view()
            .unwrap()
            .location(proof_signed.hash())
            .unwrap(),
        Location::Pool
    );
    let note_block = included(&node, &note[0]);
    assert!(!checkpoint(&node).state.enabled);
    observations.push(observation(&node, "note-included-proof-admitted"));
    // Admit the proof through the ordinary next micro candidate, then retire
    // before its key/next epoch. Finalization scenarios resume after reopen.
    owner.live().start_production().unwrap();
    loop {
        let (progress, completed) = drive.step(owner.live());
        if let Some(completed) = completed {
            assert!(
                matches!(
                    completed.outcome,
                    production::Outcome::Wait(_) | production::Outcome::RetryNotInCache
                ),
                "next key completed before proof micro acceptance: {completed:?}"
            );
        }
        if progress == Progress::Production(production::Progress::Accepted(production::Kind::Micro))
        {
            owner.live().stop_production().unwrap();
            break;
        }
    }
    drive.settle(&node, owner.live());
    let proof_block = included(&node, proof);
    let executed_call = proof_call(&node, proof, proof_block);
    assert_eq!(
        node.db
            .view()
            .unwrap()
            .canonical_key(proof_height + 1)
            .unwrap(),
        None
    );
    assert_eq!(records(&node), both);
    let final_checkpoint = checkpoint(&node);
    let final_status = node.db.view().unwrap().status();
    let final_roots = node
        .db
        .view()
        .unwrap()
        .require_record(final_status.tip.unwrap())
        .unwrap()
        .roots;
    observations.push(observation(&node, "proof-included"));
    let detached = (scenario == Scenario::ProofReorg)
        .then(|| reorganization::detach(&node, owner.live(), &mut control, &parent_hash));
    let weak = Arc::downgrade(&node.db);
    owner.join();
    node = node.reopen();
    assert!(weak.upgrade().is_none());
    assert_eq!(checkpoint(&node), final_checkpoint);
    assert_eq!(records(&node), both);
    assert_eq!(node.db.view().unwrap().status(), final_status);
    assert_eq!(
        node.db
            .view()
            .unwrap()
            .require_record(final_status.tip.unwrap())
            .unwrap()
            .roots,
        final_roots
    );
    assert_eq!(included(&node, &note[0]), note_block);
    assert_eq!(included(&node, proof), proof_block);
    assert_eq!(proof_call(&node, proof, proof_block), executed_call);
    observations.push(observation(&node, "second-reopen"));
    let final_parent = control.command("snapshot", None);
    assert_eq!(final_parent["posts"], 1);
    assert_eq!(final_parent["posted"], pending["posted"]);
    if let Some(detached) = detached {
        let mut reopened = start_live(&node, &endpoint);
        detached.verify_pending(
            &node,
            reopened.live(),
            &control,
            &parent_hash,
            &final_parent,
        );
        let mut report = detached.reinclude(&node, reopened.live(), &mut control, &parent_hash);
        reopened.join();
        assert_eq!(report["reorganization"]["before"], restored["snapshot"]);
        assert_eq!(proof_call(&node, proof, proof_block), executed_call);
        assert_eq!(observation(&node, "second-reopen"), observations[5]);
        actual_parent_height = report["reincluded"]["included"]["top"]["height"]
            .as_u64()
            .unwrap();
        report["observed_parent_heights"] = json!([8, -1, -1, 10]);
        report["pending_after_reopen"] = final_parent;
        parent_reorganization = report;
    } else {
        assert_eq!(final_parent["snapshot"], restored["snapshot"]);
    }
    let result = json!({"ok":true,"parent_transaction":parent_hash,
        "parent_wire":hex::encode(raw),"parent_fee":fee.to_u64().unwrap().to_string(),
        "parent_inclusion_height":actual_parent_height,"first_eoe":eoe,"proof_height":proof_height,
        "note":hex::encode(&note[0].transaction),"proof":hex::encode(&proof.transaction),
        "note_block":hex::encode(note_block.0),"proof_block":hex::encode(proof_block.0),
        "proof_call":hex::encode(executed_call.serialize().unwrap()),
        "proof_return_type":"ok","observations":observations,
        "selected_tip":hex::encode(final_status.tip.unwrap().0),"posts":1,"reopens":2,
        "parent_restarts":parent_restarts,"parent_reorganization":parent_reorganization});
    if scenario == Scenario::ProcessRecovery {
        process_recovery::save(node, &control, &drive, result);
        return;
    }
    let result = if scenario == Scenario::Proof {
        let mut result = result;
        result["history"] = history::write(&node, &control);
        result
    } else {
        finalization::finish(
            node,
            &mut control,
            &endpoint,
            &mut drive,
            scenario,
            &both,
            result,
        )
    };
    if process_recovery::saving_pin().is_some() {
        assert!(result.is_null() && control.root.join("process-resume.json").is_file());
        return;
    }
    control.write("child-result.json", &result);
    assert_eq!(control.command("shutdown", None)["posts"], result["posts"]);
}
