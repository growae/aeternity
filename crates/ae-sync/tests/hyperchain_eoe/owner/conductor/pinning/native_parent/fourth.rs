use super::*;

fn check_seeds(node: &Node, fifth: &str, sixth: &str, seventh: Option<&str>) {
    let view = node.db.view().unwrap();
    let tip = view.status().tip.unwrap();
    let env = RunEnv::Hash(tip.0.to_vec());
    let reader = node
        .config
        .reader(view, node.config.profile.clone())
        .unwrap();
    // The election contract keeps only epochs 5..9 after key 15.
    for (epoch, expected) in [(5, Some(fifth)), (6, Some(sixth)), (7, seventh)] {
        let info = reader
            .epoch_info_for_epoch(&env, Fate::Integer(epoch.into()))
            .unwrap();
        assert_eq!(info.seed.as_deref(), expected.map(str::as_bytes));
    }
}

pub(super) fn pin_name(pin: u64) -> &'static str {
    match pin {
        4 => "fourth",
        5 => "fifth",
        6 => "sixth",
        7 => "seventh",
        8 => "eighth",
        9 => "ninth",
        10 => "tenth",
        11 => "eleventh",
        12 => "twelfth",
        13 => "thirteenth",
        14 => "fourteenth",
        15 => "fifteenth",
        16 => "sixteenth",
        17 => "seventeenth",
        18 => "eighteenth",
        19 => "nineteenth",
        20 => "twentieth",
        21 => "twenty-first",
        22 => "twenty-second",
        _ => unreachable!("fixture pin"),
    }
}

// Once the parent has included a pin, its child note and proof must be
// admitted on successive keys without replacing earlier custody records.
pub(super) fn admit(
    node: &Node,
    owner: &mut Owned,
    drive: &mut Drive,
    previous: &[durable::Record],
    result: &mut Value,
    parent_hash: &str,
    pin: u64,
) -> (Hash256, Vec<durable::Record>, durable::Record) {
    let name = pin_name(pin);
    assert_eq!(previous.len() as u64, 2 * (pin - 1));
    assert_eq!(drive.key(node, owner.live()), (pin * 3 + 1, false));
    let noted = records(node);
    assert_eq!(noted.len(), previous.len() + 1);
    assert!(previous.iter().all(|r| noted.contains(r)));
    let note = noted
        .iter()
        .find(|r| r.intent.parent_hash == parent_hash.as_bytes())
        .unwrap();
    assert_eq!(note.intent.kind, durable::Kind::Note);
    assert_eq!(
        node.db
            .pool_view()
            .unwrap()
            .location(note.signed().unwrap().hash())
            .unwrap(),
        Location::Pool
    );
    result["observations"]
        .as_array_mut()
        .unwrap()
        .push(observation(node, &format!("{name}-note-admitted")));

    assert_eq!(drive.key(node, owner.live()), (pin * 3 + 2, false));
    let note_block = included(node, note);
    let custody = records(node);
    assert_eq!(custody.len(), previous.len() + 2);
    assert!(noted.iter().all(|r| custody.contains(r)));
    let proof = custody
        .iter()
        .find(|r| {
            r.intent.parent_hash == parent_hash.as_bytes()
                && matches!(r.intent.kind, durable::Kind::Proof(_))
        })
        .unwrap();
    assert_eq!(
        node.db
            .pool_view()
            .unwrap()
            .location(proof.signed().unwrap().hash())
            .unwrap(),
        Location::Pool
    );
    let proof = proof.clone();
    (note_block, custody, proof)
}

pub(super) fn finish(
    mut node: Node,
    control: &mut Control,
    endpoint: &parent_pins::Node,
    drive: &mut Drive,
    mut result: Value,
    previous: &[durable::Record],
    scenario: Scenario,
) -> Value {
    let pending = &result["third_pin"]["parent_after"];
    let post = &pending["posted"][3];
    let fourth =
        SignedTransaction::<Spend>::decode(&hex::decode(post["wire"].as_str().unwrap()).unwrap())
            .unwrap();
    let parent_hash = api::encode(ApiType::TxHash, &fourth.hash().0);
    let pin = ae_hyperchain::pin::decode_parent(fourth.transaction().payload(), 4096).unwrap();
    assert_eq!(
        ae_hyperchain::block::pin_interval(&node.config.rules.consensus, &pin.epoch),
        (22.into(), 28.into())
    );
    assert_eq!(pin.height, BigInt::from(12));
    assert_eq!(
        pin.block_hash,
        node.db
            .view()
            .unwrap()
            .canonical_key(12)
            .unwrap()
            .unwrap()
            .0
    );
    let fifth = result["election_seeds"]["epoch5"]
        .as_str()
        .unwrap()
        .to_owned();
    let sixth = result["third_pin"]["epoch6_seed"]
        .as_str()
        .unwrap()
        .to_owned();
    let before = observation(&node, "consumed-seed");
    let mut owner = start_live(&node, endpoint);
    finalization::poll_top(owner.live());
    drive.settle(&node, owner.live());
    let cache = owner.live().parent();
    let cached_seed = || {
        cache
            .get_block(16.into(), 1000.into())
            .unwrap()
            .unwrap()
            .hash
    };
    assert_eq!(cached_seed(), sixth.as_bytes());
    let hashes = [
        result["third_pin"]["parent_transaction"].as_str().unwrap(),
        parent_hash.as_str(),
    ];
    let verify = |c: &Conductor<Otp26>, heights: [i64; 2], deadline: Instant| {
        for (i, hash) in hashes.iter().enumerate() {
            let epoch = 3 + i as u64;
            let h = epoch * 3;
            let key = node.db.view().unwrap().canonical_key(h).unwrap().unwrap();
            assert_eq!(
                reorganization::lookup(c, hash, deadline),
                Some(ae_hyperchain::block::Pin {
                    epoch: epoch.into(),
                    child_height: h.into(),
                    child_hash: key.0.to_vec(),
                    parent_height: heights[i].into(),
                })
            );
        }
    };
    verify(owner.live(), [18, -1], control.deadline);
    let parent = control.command("reorg-fourth", Some(post["hash"].as_str().unwrap()));
    assert_eq!(parent["before"], pending["snapshot"]);
    assert_eq!(parent["requeued"]["account"]["nonce"], 2);
    assert_eq!(parent["pending_third"]["body"]["block_height"], -1);
    assert_eq!(parent["requeued"]["lookup"]["body"]["block_height"], -1);
    assert_eq!(parent["included"]["account"]["nonce"], 4);
    assert_eq!(parent["closed"]["top"]["height"], 24);
    let replacement = parent_key(&parent["replacement16"], 16);
    assert_eq!(parent_key(&parent["old16"], 16), sixth);
    assert_ne!(replacement, sixth);
    let seventh = parent_key(&parent["prefix"][0]["block"], 21);
    finalization::poll_top(owner.live());
    assert!(cache.same_runtime(&owner.live().parent()));
    assert_eq!(cached_seed(), replacement.as_bytes());
    verify(owner.live(), [23, 23], control.deadline);
    assert_eq!(observation(&node, "consumed-seed"), before);
    check_seeds(&node, &fifth, &sixth, None);
    payout::check_rewards(&node, 12);

    let (note_block, custody, proof) = admit(
        &node,
        &mut owner,
        drive,
        previous,
        &mut result,
        &parent_hash,
        4,
    );
    let (balance, before_state) = staking(&node, 5);
    assert_eq!(before_state, result["third_pin"]["staking_after"]);
    check_seeds(&node, &fifth, &sixth, None);
    result["observations"]
        .as_array_mut()
        .unwrap()
        .push(observation(&node, "fourth-proof-admitted"));

    assert_eq!(drive.key(&node, owner.live()), (15, true));
    let proof_block = included(&node, &proof);
    let call = proof_call(&node, &proof, proof_block);
    let view = node.db.view().unwrap();
    let status = view.status();
    let hash = view.canonical_key(15).unwrap().unwrap();
    assert_eq!(status.tip, Some(hash));
    let Block::Key(key) = view.require_block(hash).unwrap() else {
        panic!("key 15")
    };
    assert!(key.end_of_epoch);
    assert_eq!(key.common.previous_hash, proof_block.0);
    assert_eq!(
        key.common.previous_key_hash,
        view.canonical_key(14).unwrap().unwrap().0
    );
    let journal = view.hyperchain_event(status.revision).unwrap().unwrap();
    assert!(journal.events.contains(&Event::PinAccepted {
        reward: 7.into(),
        recipient: ObjectPayload::Bytes(key.beneficiary.to_vec()),
        epoch: Fate::Integer(5.into()),
        height: 15.into(),
    }));
    assert!(!journal.events.contains(&Event::IncorrectPin));
    assert!(!journal.events.contains(&Event::NoPin));
    assert!(
        journal
            .events
            .iter()
            .any(|e| matches!(e,Event::NewEpoch(info) if info.epoch==Fate::Integer(6.into())))
    );
    drop(view);
    let after = finalization::epoch_state(&node, 6, 7, 0);
    assert_eq!(after["pin"], "None");
    let (paid, after_state) = staking(&node, 6);
    let distributed = paid - balance;
    assert_eq!(distributed, payout::distribution(&node, 15));
    payout::check_rewards(&node, 15);
    check_seeds(&node, &fifth, &sixth, Some(&seventh));

    let next = control.command("snapshot", None);
    assert_eq!(next["posts"], 5);
    let pending = &next["posted"][4];
    assert_eq!(pending["nonce"], 5);
    assert_eq!(pending["pin"]["epoch"], 5);
    assert_eq!(pending["pin"]["height"], 15);
    assert_eq!(pending["pin"]["block_hash"], hex::encode(hash.0));
    assert_eq!(next["snapshot"]["lookup"]["body"]["block_height"], -1);
    assert_eq!(next["snapshot"]["account"], parent["closed"]["account"]);
    assert_eq!(next["snapshot"]["members"], json!([pending["hash"]]));
    node = reopen(
        node,
        &mut owner,
        "fifth-epoch-finalized-reopened",
        &mut result,
    );
    assert!(cache.is_closed());
    assert_eq!(
        node.db
            .view()
            .unwrap()
            .hyperchain_event(status.revision)
            .unwrap(),
        Some(journal.clone())
    );
    payout::check_rewards(&node, 15);
    check_seeds(&node, &fifth, &sixth, Some(&seventh));
    assert_eq!(staking(&node, 6).1, after_state);
    assert_eq!(records(&node), custody);
    for r in &custody {
        included(&node, r);
    }
    assert_eq!(proof_call(&node, &proof, proof_block), call);
    result["fourth_pin"] = json!({
        "parent":parent, "parent_after":next, "parent_transaction":parent_hash,
        "observed_heights":[[18,-1],[23,23]], "epoch6_seed":sixth,
        "replacement16":replacement,"epoch7_seed":seventh,
        "note_block":hex::encode(note_block.0),"proof_block":hex::encode(proof_block.0),
        "proof_call":hex::encode(call.serialize().unwrap()),"height":15,"key":hex::encode(hash.0),
        "events":format!("{:?}",journal.events),"after":after,
        "staking_before":before_state,"staking_after":after_state,"distributed":distributed.to_string(),
    });
    if matches!(scenario, Scenario::ThroughPin(_)) {
        return fifth::finish(node, control, endpoint, drive, result, &custody, scenario);
    }
    result["posts"] = json!(5);
    result["selected_tip"] = json!(hex::encode(hash.0));
    result["history"] = history::write(&node, control);
    assert_eq!(result["history"]["blocks"], 25);
    assert_eq!(result["history"]["selected_tip"], result["selected_tip"]);
    let weak = Arc::downgrade(&node.db);
    drop(node);
    assert!(weak.upgrade().is_none());
    result
}
