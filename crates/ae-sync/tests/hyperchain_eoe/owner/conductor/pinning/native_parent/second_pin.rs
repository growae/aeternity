use super::*;
use ae_hyperchain::{block::Event, chain::RunEnv, consensus_contract::Contract};
use ae_vm_fate::value::{ObjectPayload, Value as Fate};

#[path = "fifth.rs"]
mod fifth;
#[path = "fourth.rs"]
mod fourth;
#[path = "payout.rs"]
mod payout;
#[path = "validators.rs"]
mod validators;

fn staking(node: &Node, epoch: u64) -> (BigInt, Value) {
    let view = node.db.view().unwrap();
    let status = view.status();
    let tip = status.tip.unwrap();
    let reader = node
        .config
        .reader(view.clone(), node.config.profile.clone())
        .unwrap();
    assert_eq!(
        reader
            .query(
                &RunEnv::Hash(tip.0.to_vec()),
                Contract::Staking,
                b"get_current_epoch",
                vec![],
            )
            .unwrap(),
        Fate::Integer(epoch.into())
    );
    let address = reader.profile.contracts.staking;
    let trees = view.trees(tip, Default::default()).unwrap();
    let account = trees
        .accounts
        .lookup(ae_types::AccountPublicKey(address))
        .unwrap()
        .unwrap();
    let balance = BigInt::from_bytes_be(num_bigint::Sign::Plus, account.balance().as_bytes());
    assert_eq!(node.db.view().unwrap().status(), status);
    (
        balance.clone(),
        json!({"epoch":epoch,"contract":hex::encode(address),"balance":balance.to_string()}),
    )
}

fn reopen(mut node: Node, owner: &mut Owned, phase: &str, result: &mut Value) -> Node {
    let before = observation(&node, phase);
    let weak = Arc::downgrade(&node.db);
    owner.join();
    node = node.reopen();
    assert!(weak.upgrade().is_none());
    assert_eq!(observation(&node, phase), before);
    result["observations"].as_array_mut().unwrap().push(before);
    result["reopens"] = json!(result["reopens"].as_u64().unwrap() + 1);
    node
}

// Read the election contract at the selected child state. A connector
// response alone cannot prove which parent hash step_eoe actually used.
fn seeds(node: &Node) -> (String, Option<String>) {
    let view = node.db.view().unwrap();
    let status = view.status();
    let env = RunEnv::Hash(status.tip.unwrap().0.to_vec());
    let reader = node
        .config
        .reader(view, node.config.profile.clone())
        .unwrap();
    let [fourth, fifth] = [4, 5].map(|epoch| {
        reader
            .epoch_info_for_epoch(&env, Fate::Integer(epoch.into()))
            .unwrap()
            .seed
            .map(|s| String::from_utf8(s).unwrap())
    });
    assert_eq!(node.db.view().unwrap().status(), status);
    (fourth.unwrap(), fifth)
}

fn parent_key(block: &Value, height: u64) -> String {
    assert_eq!(block["height"], height);
    let hash = hex::decode(block["hash"].as_str().unwrap()).unwrap();
    api::encode(ApiType::KeyBlockHash, &hash)
}

pub(super) struct Continuity {
    scenario: Scenario,
    cache: cache::Client,
    eoe: live::Client,
    session: u64,
    payout: repo::hyperchain::journal::Record,
}

impl Continuity {
    pub(super) fn capture(
        owner: &Conductor<Otp26>,
        payout: &repo::hyperchain::journal::Record,
        scenario: Scenario,
    ) -> Self {
        Self {
            scenario,
            cache: owner.parent(),
            eoe: owner.eoe(),
            session: owner.status().session_generation,
            payout: payout.clone(),
        }
    }

    fn check(&self, owner: &Conductor<Otp26>, expected: &str) {
        assert!(self.cache.same_runtime(&owner.parent()) && !self.cache.is_closed());
        assert!(self.eoe.same_runtime(&owner.eoe()) && !self.eoe.is_closed());
        assert_eq!(owner.status().session_generation, self.session);
        // Observe the exact snapshot used by production without causing a fetch.
        let snapshot = self.cache.snapshot();
        assert_eq!(snapshot.cache.top_height(), &15.into());
        let block = snapshot.cache.lookup(&11.into()).unwrap();
        assert_eq!(block.hash, expected.as_bytes());
    }

    fn payouts(&self, node: &Node, second: u64) {
        let view = node.db.view().unwrap();
        let first = self.payout.revision;
        assert_eq!(
            view.canonical_key(6).unwrap(),
            Some(self.payout.context.block.unwrap().hash)
        );
        assert_eq!(
            view.hyperchain_event(first).unwrap().as_ref(),
            Some(&self.payout)
        );
        let mut rewards = vec![];
        for revision in first..=view.status().revision {
            for event in view.hyperchain_event(revision).unwrap().unwrap().events {
                if let Event::PinAccepted { reward, .. } = event {
                    rewards.push((revision, reward));
                }
            }
        }
        assert_eq!(rewards, [(first, 14.into()), (second, 7.into())]);
    }
}

pub(super) fn finish(
    mut node: Node,
    control: &mut Control,
    endpoint: &parent_pins::Node,
    drive: &mut Drive,
    previous: &[durable::Record],
    mut result: Value,
    after_reorganization: Option<(Owned, Option<Continuity>)>,
) -> Value {
    let post = result["finalization"]["next_pin"].clone();
    let second =
        SignedTransaction::<Spend>::decode(&hex::decode(post["wire"].as_str().unwrap()).unwrap())
            .unwrap();
    let parent_hash = api::encode(ApiType::TxHash, &second.hash().0);
    let pin = ae_hyperchain::pin::decode_parent(second.transaction().payload(), 4096).unwrap();
    let (minimum, maximum) =
        ae_hyperchain::block::pin_interval(&node.config.rules.consensus, &pin.epoch);
    assert_eq!((&minimum, &maximum), (&12.into(), &18.into()));
    let reincluded = after_reorganization.is_some();
    let (parent, mut owner, continuity) = if let Some((owner, continuity)) = after_reorganization {
        let parent = result["parent_reorganization"]["reincluded"].clone();
        assert_eq!(parent["included"]["lookup"]["body"]["block_height"], 14);
        assert_eq!(parent["included"]["lookup"]["body"]["hash"], parent_hash);
        (parent, owner, continuity)
    } else {
        let parent = control.command("include-next", Some(post["hash"].as_str().unwrap()));
        assert_eq!(parent["included"]["lookup"]["body"]["block_height"], 13);
        assert_eq!(parent["included"]["lookup"]["body"]["hash"], parent_hash);
        assert_eq!(parent["included"]["account"]["nonce"], 2);
        assert_eq!(parent["included"]["fees"], post["fee"]);
        assert_eq!(parent["included"]["members"], json!([]));
        assert_eq!(parent["closed"]["lookup"], parent["included"]["lookup"]);
        assert_eq!(parent["closed"]["account"], parent["included"]["account"]);
        assert_eq!(parent["closing"]["block"]["height"], 14);
        let balance = |v: &Value| v.as_str().unwrap().parse::<BigInt>().unwrap();
        assert_eq!(
            balance(&parent["before"]["account"]["balance"])
                - balance(&parent["included"]["account"]["balance"]),
            balance(&post["fee"])
        );
        let mut owner = start_live(&node, endpoint);
        finalization::poll_top(owner.live());
        drive.settle(&node, owner.live());
        assert_eq!(drive.key(&node, owner.live()), (7, false));
        (parent, owner, None)
    };
    let noted = records(&node);
    assert_eq!(noted.len(), 3);
    assert!(previous.iter().all(|r| noted.contains(r)));
    let note = noted
        .iter()
        .find(|r| r.intent.parent_hash == parent_hash.as_bytes())
        .unwrap()
        .clone();
    assert_eq!(note.intent.kind, durable::Kind::Note);
    assert_eq!(
        node.db
            .pool_view()
            .unwrap()
            .location(note.signed().unwrap().hash())
            .unwrap(),
        Location::Pool
    );
    if let Some(live) = &continuity {
        let fork = &result["parent_reorganization"]["reorganization"]["entropy"];
        live.check(owner.live(), &parent_key(&fork["11"], 11));
        result["observations"]
            .as_array_mut()
            .unwrap()
            .push(observation(&node, "second-note-admitted-live"));
    } else {
        node = reopen(
            node,
            &mut owner,
            "second-note-admitted-reopened",
            &mut result,
        );
    }
    assert_eq!(records(&node), noted);
    if continuity.is_none() {
        owner = start_live(&node, endpoint);
        finalization::poll_top(owner.live());
        drive.settle(&node, owner.live());
    }
    assert_eq!(drive.key(&node, owner.live()), (8, false));
    let custody = records(&node);
    assert_eq!(custody.len(), 4);
    assert!(noted.iter().all(|r| custody.contains(r)));
    let proof = custody
        .iter()
        .find(|r| {
            r.intent.parent_hash == parent_hash.as_bytes()
                && matches!(r.intent.kind, durable::Kind::Proof(_))
        })
        .unwrap()
        .clone();
    included(&node, &note);
    assert_eq!(
        node.db
            .pool_view()
            .unwrap()
            .location(proof.signed().unwrap().hash())
            .unwrap(),
        Location::Pool
    );
    owner.live().start_production().unwrap();
    loop {
        let (progress, completed) = drive.step(owner.live());
        if let Some(completed) = completed {
            assert!(matches!(
                completed.outcome,
                production::Outcome::Wait(_) | production::Outcome::RetryNotInCache
            ));
        }
        if progress == Progress::Production(production::Progress::Accepted(production::Kind::Micro))
        {
            if continuity.is_none() {
                owner.live().stop_production().unwrap();
            }
            break;
        }
    }
    if continuity.is_none() {
        drive.settle(&node, owner.live());
    }
    let proof_block = included(&node, &proof);
    let call = proof_call(&node, &proof, proof_block);
    assert_eq!(node.db.view().unwrap().canonical_key(9).unwrap(), None);
    let before = finalization::epoch_state(&node, 3, 7, 0);
    let (staking_before_balance, staking_before) = staking(&node, 3);
    if continuity.is_some() {
        // Let the separate pinning worker commit its cursor before observing
        // the proof. Do not tick the conductor past the in-flight micro.
        let revision = node.db.view().unwrap().status().revision;
        let pinning = owner.live().pinning().unwrap();
        while pinning.status().cursor.revision() < revision {
            assert!(Instant::now() < drive.deadline, "proof checkpoint stalled");
            assert!(pinning.status().failure.is_none());
            thread::sleep(Duration::from_millis(1));
        }
        result["observations"]
            .as_array_mut()
            .unwrap()
            .push(observation(&node, "second-proof-included-live"));
    } else {
        node = reopen(
            node,
            &mut owner,
            "second-proof-included-reopened",
            &mut result,
        );
    }
    assert_eq!(records(&node), custody);
    assert_eq!(proof_call(&node, &proof, proof_block), call);
    assert_eq!(staking(&node, 3).1, staking_before);
    if continuity.is_none() {
        owner = start_live(&node, endpoint);
        finalization::poll_top(owner.live());
        drive.settle(&node, owner.live());
    }
    let (fourth, fifth) = seeds(&node);
    assert!(fifth.is_none());
    let expected = if reincluded {
        let report = &result["parent_reorganization"];
        let current = &report["reorganization"]["entropy"];
        let displaced = parent_key(&report["confirmed"]["entropy"]["11"], 11);
        assert_eq!(fourth, parent_key(&current["6"], 6));
        let replacement = parent_key(&current["11"], 11);
        assert_ne!(replacement, displaced);
        replacement
    } else {
        parent_key(&parent["prefix"][1]["block"], 11)
    };
    if let Some(live) = &continuity {
        // Finish the same attempt that admitted the proof and the fork vote.
        // A new attempt would lose its end-of-epoch flag.
        live.check(owner.live(), &expected);
        assert_eq!(drive.finish_key(&node, owner.live()), (9, true));
        live.check(owner.live(), &expected);
    } else {
        assert_eq!(drive.key(&node, owner.live()), (9, false));
    }
    let expected_seeds = (fourth, Some(expected));
    let observed = seeds(&node);
    assert_eq!(observed, expected_seeds);
    if reincluded {
        result["election_seeds"] = json!({"epoch4":observed.0,"epoch5":observed.1});
    }
    let view = node.db.view().unwrap();
    let status = view.status();
    let key_hash = view.canonical_key(9).unwrap().unwrap();
    let Block::Key(key) = view.require_block(key_hash).unwrap() else {
        panic!("key 9")
    };
    let roots = view.require_record(key_hash).unwrap().roots.array();
    if let Some(live) = &continuity {
        assert!(key.end_of_epoch);
        assert_eq!(key.common.previous_hash, proof_block.0);
        assert_eq!(
            key.common.previous_key_hash,
            view.canonical_key(8).unwrap().unwrap().0
        );
        assert_eq!(key.target, 9);
        ae_hyperchain::signing::verify_key(&key).unwrap();
        let reader = node
            .config
            .reader(view.clone(), node.config.profile.clone())
            .unwrap();
        let vote = reader
            .finalize_info(&RunEnv::Hash(proof_block.0.to_vec()))
            .unwrap()
            .unwrap();
        assert_eq!(vote.epoch, Fate::Integer(3.into()));
        assert_eq!(
            vote.fork.as_deref(),
            Some(key.common.previous_key_hash.as_slice())
        );
        assert_eq!(vote.producer, ObjectPayload::Bytes(key.miner.to_vec()));
        live.payouts(&node, status.revision);
    }
    let journal = view.hyperchain_event(status.revision).unwrap().unwrap();
    assert!(journal.events.contains(&Event::PinAccepted {
        reward: 7.into(),
        recipient: ObjectPayload::Bytes(key.beneficiary.to_vec()),
        epoch: Fate::Integer(3.into()),
        height: 9.into(),
    }));
    assert!(!journal.events.contains(&Event::IncorrectPin));
    assert!(!journal.events.contains(&Event::NoPin));
    assert!(
        journal
            .events
            .iter()
            .any(|e| matches!(e, Event::NewEpoch(info) if info.epoch==Fate::Integer(4.into())))
    );
    drop(view);
    let after = finalization::epoch_state(&node, 4, 7, 0);
    assert_eq!(after["pin"], "None");
    let (staking_after_balance, staking_after) = staking(&node, 4);
    let distributed = staking_after_balance - staking_before_balance;
    assert_eq!(distributed, payout::distribution(&node, 9));
    assert_eq!(records(&node), custody);
    let parent_after = control.command("snapshot", None);
    assert_eq!(parent_after["posts"], 3);
    let third = &parent_after["posted"][2];
    assert_eq!(third["nonce"], 3);
    assert_eq!(third["pin"]["epoch"], 3);
    assert_eq!(third["pin"]["height"], 9);
    assert_eq!(third["pin"]["block_hash"], hex::encode(key_hash.0));
    assert_eq!(
        parent_after["snapshot"]["lookup"]["body"]["block_height"],
        -1
    );
    assert_eq!(parent_after["snapshot"]["account"]["nonce"], 2);
    assert_eq!(parent_after["snapshot"]["members"], json!([third["hash"]]));
    node = reopen(
        node,
        &mut owner,
        "third-epoch-finalized-reopened",
        &mut result,
    );
    let reopened = node.db.view().unwrap();
    assert_eq!(reopened.canonical_key(9).unwrap(), Some(key_hash));
    assert_eq!(
        reopened.require_record(key_hash).unwrap().roots.array(),
        roots
    );
    drop(reopened);
    if let Some(live) = &continuity {
        assert!(live.cache.is_closed() && live.eoe.is_closed());
        live.payouts(&node, status.revision);
    }
    assert_eq!(seeds(&node), expected_seeds);
    assert_eq!(finalization::epoch_state(&node, 4, 7, 0), after);
    assert_eq!(staking(&node, 4).1, staking_after);
    assert_eq!(
        node.db
            .view()
            .unwrap()
            .hyperchain_event(status.revision)
            .unwrap(),
        Some(journal.clone())
    );
    assert_eq!(records(&node), custody);
    for record in &custody {
        included(&node, record);
    }
    // Advance the parent only in the longer run. The next child key samples
    // the third transaction's location and admits its note if it is included.
    let advance = continuity
        .as_ref()
        .filter(|live| {
            matches!(
                live.scenario,
                Scenario::LivePayout
                    | Scenario::FourthPin
                    | Scenario::FifthPin
                    | Scenario::SixthPin
                    | Scenario::SeventhPin
                    | Scenario::EighthPin
            )
        })
        .map(|live| {
            (
                payout::include(control, &parent_after),
                (live.scenario != Scenario::LivePayout).then_some((endpoint, live.scenario)),
            )
        });
    owner = start_live(&node, endpoint);
    finalization::poll_top(owner.live());
    drive.settle(&node, owner.live());
    assert_eq!(drive.key(&node, owner.live()), (10, false));
    if let Some(live) = &continuity {
        assert!(!live.cache.same_runtime(&owner.live().parent()));
        assert!(!live.eoe.same_runtime(&owner.live().eoe()));
        live.payouts(&node, status.revision);
    }
    assert_eq!(seeds(&node), expected_seeds);
    if advance.is_none() {
        assert_eq!(records(&node), custody);
        let mut unchanged = control.command("snapshot", None);
        unchanged["sequence"] = parent_after["sequence"].clone();
        assert_eq!(unchanged, parent_after);
    }
    result["observations"]
        .as_array_mut()
        .unwrap()
        .push(observation(&node, "fourth-epoch-key"));
    result["second_pin"] = json!({"parent_transaction":parent_hash,"parent":parent,
        "note":hex::encode(note.transaction),"proof":hex::encode(proof.transaction),
        "proof_block":hex::encode(proof_block.0),"proof_call":hex::encode(call.serialize().unwrap()),
        "minimum_parent_height":minimum.to_string(),"maximum_parent_height":maximum.to_string(),
        "height":9,"key":hex::encode(key_hash.0),"events":format!("{:?}",journal.events),
        "before":before,"after":after,"staking_before":staking_before,"staking_after":staking_after,
        "distributed":distributed.to_string(),"parent_after":parent_after,"next_height":10});
    if continuity.is_some() {
        result["second_pin"]["key_voted_finalization_flag"] = json!(key.end_of_epoch);
    }
    if let Some(parent) = advance {
        return payout::finish(node, owner, control, drive, result, parent, &custody);
    }
    result["posts"] = json!(3);
    result["selected_tip"] = json!(hex::encode(node.db.view().unwrap().status().tip.unwrap().0));
    let weak = Arc::downgrade(&node.db);
    owner.join();
    result["history"] = history::write(&node, control);
    drop(node);
    assert!(weak.upgrade().is_none());
    result
}
