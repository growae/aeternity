use super::*;

// step_eoe pays the preceding three-key epoch. The pin accepted at the
// current boundary belongs to the next payout, even if its amount is equal.
pub(super) fn distribution(node: &Node, height: u64) -> BigInt {
    let pin = if height == 9 { 14 } else { 7 };
    let expected = match height {
        9 => 3_000_005_784_896_000_014u64,
        12 => 3_000_005_785_436_000_007u64,
        15 => 3_000_005_785_628_000_007u64,
        18 | 21 => 3_000_005_796_154_000_007u64,
        24 | 27 => 3_000_005_785_611_000_007u64,
        30 | 36 | 45 | 48 => 3_000_005_775_085_000_007u64,
        33 | 57 => 3_000_005_775_081_000_007u64,
        39 | 54 => 3_000_005_775_075_000_007u64,
        42 | 51 => 3_000_005_775_091_000_007u64,
        60 => 3_000_005_775_081_000_007u64,
        63 => 3_000_005_775_091_000_007u64,
        66 => 3_000_005_775_085_000_007u64,
        _ => unreachable!("fixture payout height"),
    };
    let view = node.db.view().unwrap();
    let coinbase = node.config.rules.fixed_coinbase.to_u64().unwrap();
    let mut total = BigInt::from(pin);
    for h in height - 5..=height - 3 {
        let key = view.canonical_key(h).unwrap().unwrap();
        let fees = view.require_record(key).unwrap().fees.to_u64().unwrap();
        total += coinbase;
        for percent in [10, 70, 20] {
            total += fees * percent / 100;
        }
    }
    assert_eq!(total, BigInt::from(expected));
    total
}

pub(super) fn include(control: &mut Control, pending: &Value) -> Value {
    let post = &pending["posted"][2];
    let parent = control.command("include-third", Some(post["hash"].as_str().unwrap()));
    assert_eq!(parent["before"], pending["snapshot"]);
    assert_eq!(parent["prefix"][0]["block"]["height"], 16);
    assert_eq!(parent["advanced"]["top"]["height"], 18);
    assert_eq!(parent["advanced"]["members"], json!([post["hash"]]));
    assert_eq!(parent["included"]["lookup"]["body"]["block_height"], 18);
    assert_eq!(parent["included"]["account"]["nonce"], 3);
    assert_eq!(parent["included"]["fees"], post["fee"]);
    assert_eq!(parent["included"]["members"], json!([]));
    assert_eq!(parent["closed"]["top"]["height"], 19);
    assert_eq!(parent["closed"]["lookup"], parent["included"]["lookup"]);
    parent
}

fn check_seeds(node: &Node, prior: &Value, sixth: Option<&str>) {
    let (fourth, fifth) = seeds(node);
    assert_eq!(prior["epoch4"], fourth);
    assert_eq!(prior["epoch5"], fifth.unwrap());
    let view = node.db.view().unwrap();
    let tip = view.status().tip.unwrap();
    let reader = node
        .config
        .reader(view, node.config.profile.clone())
        .unwrap();
    let info = reader
        .epoch_info_for_epoch(&RunEnv::Hash(tip.0.to_vec()), Fate::Integer(6.into()))
        .unwrap();
    assert_eq!(info.seed.as_deref(), sixth.map(str::as_bytes));
}

pub(super) fn check_rewards(node: &Node, latest: u64) {
    let view = node.db.view().unwrap();
    let mut rewards = vec![];
    for revision in 1..=view.status().revision {
        let Some(record) = view.hyperchain_event(revision).unwrap() else {
            continue;
        };
        for event in record.events {
            if let Event::PinAccepted {
                height,
                reward,
                epoch,
                recipient,
            } = event
            {
                let h = u64::try_from(height).unwrap();
                assert_eq!(epoch, Fate::Integer((h / 3).into()));
                assert_eq!(
                    view.canonical_key(h).unwrap(),
                    Some(record.context.block.unwrap().hash)
                );
                // The seventh reward goes to the previous producer. The
                // eighth belongs to the restaking leader at the next payout.
                if h >= 24 {
                    let expected = if h == 24 {
                        validators::PRODUCER
                    } else {
                        validators::RESTAKING
                    };
                    assert_eq!(
                        recipient,
                        ObjectPayload::Bytes(hex::decode(expected).unwrap())
                    );
                }
                rewards.push((h, reward));
            }
        }
    }
    let mut expected = vec![(6, 14.into()), (9, 7.into()), (12, 7.into())];
    for height in (15..=latest).step_by(3) {
        expected.push((height, 7.into()));
    }
    assert_eq!(rewards, expected);
}

pub(super) fn finish(
    mut node: Node,
    mut owner: Owned,
    control: &mut Control,
    drive: &mut Drive,
    mut result: Value,
    (parent, continuation): (Value, Option<(&parent_pins::Node, Scenario)>),
    previous: &[durable::Record],
) -> Value {
    let post = &result["second_pin"]["parent_after"]["posted"][2];
    let third =
        SignedTransaction::<Spend>::decode(&hex::decode(post["wire"].as_str().unwrap()).unwrap())
            .unwrap();
    let parent_hash = api::encode(ApiType::TxHash, &third.hash().0);
    assert_eq!(parent["included"]["lookup"]["body"]["hash"], parent_hash);
    let pin = ae_hyperchain::pin::decode_parent(third.transaction().payload(), 4096).unwrap();
    let (min, max) = ae_hyperchain::block::pin_interval(&node.config.rules.consensus, &pin.epoch);
    assert_eq!((min, max), (17.into(), 23.into()));
    assert_eq!(pin.height, BigInt::from(9));
    assert_eq!(
        pin.block_hash,
        node.db.view().unwrap().canonical_key(9).unwrap().unwrap().0
    );
    let prior = result["election_seeds"].clone();
    let sixth = parent_key(&parent["prefix"][0]["block"], 16);
    check_seeds(&node, &prior, None);
    let noted = records(&node);
    assert_eq!(noted.len(), 5);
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

    assert_eq!(drive.key(&node, owner.live()), (11, false));
    let note_block = included(&node, note);
    let custody = records(&node);
    assert_eq!(custody.len(), 6);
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
    let (before, before_state) = staking(&node, 4);
    assert_eq!(before_state, result["second_pin"]["staking_after"]);
    check_seeds(&node, &prior, None);
    result["observations"]
        .as_array_mut()
        .unwrap()
        .push(observation(&node, "third-proof-admitted"));

    assert_eq!(drive.key(&node, owner.live()), (12, true));
    let proof_block = included(&node, proof);
    let call = proof_call(&node, proof, proof_block);
    let view = node.db.view().unwrap();
    let status = view.status();
    let hash = view.canonical_key(12).unwrap().unwrap();
    assert_eq!(status.tip, Some(hash));
    let Block::Key(key) = view.require_block(hash).unwrap() else {
        panic!("key 12")
    };
    assert!(key.end_of_epoch);
    assert_eq!(key.common.previous_hash, proof_block.0);
    assert_eq!(
        key.common.previous_key_hash,
        view.canonical_key(11).unwrap().unwrap().0
    );
    let journal = view.hyperchain_event(status.revision).unwrap().unwrap();
    assert!(journal.events.contains(&Event::PinAccepted {
        reward: 7.into(),
        recipient: ObjectPayload::Bytes(key.beneficiary.to_vec()),
        epoch: Fate::Integer(4.into()),
        height: 12.into(),
    }));
    assert!(!journal.events.contains(&Event::IncorrectPin));
    assert!(!journal.events.contains(&Event::NoPin));
    assert!(
        journal
            .events
            .iter()
            .any(|e| matches!(e,Event::NewEpoch(info) if info.epoch==Fate::Integer(5.into())))
    );
    drop(view);
    let after = finalization::epoch_state(&node, 5, 7, 0);
    assert_eq!(after["pin"], "None");
    let (balance, after_state) = staking(&node, 5);
    let distributed = balance - before;
    assert_eq!(distributed, distribution(&node, 12));
    check_rewards(&node, 12);
    check_seeds(&node, &prior, Some(&sixth));

    let next = control.command("snapshot", None);
    assert_eq!(next["posts"], 4);
    let fourth = &next["posted"][3];
    assert_eq!(fourth["nonce"], 4);
    assert_eq!(fourth["pin"]["epoch"], 4);
    assert_eq!(fourth["pin"]["height"], 12);
    assert_eq!(fourth["pin"]["block_hash"], hex::encode(hash.0));
    assert_eq!(next["snapshot"]["lookup"]["body"]["block_height"], -1);
    assert_eq!(next["snapshot"]["account"], parent["closed"]["account"]);
    assert_eq!(next["snapshot"]["members"], json!([fourth["hash"]]));

    node = reopen(
        node,
        &mut owner,
        "fourth-epoch-finalized-reopened",
        &mut result,
    );
    assert_eq!(
        node.db
            .view()
            .unwrap()
            .hyperchain_event(status.revision)
            .unwrap(),
        Some(journal.clone())
    );
    check_rewards(&node, 12);
    check_seeds(&node, &prior, Some(&sixth));
    assert_eq!(staking(&node, 5).1, after_state);
    assert_eq!(records(&node), custody);
    for record in &custody {
        included(&node, record);
    }
    assert_eq!(proof_call(&node, proof, proof_block), call);
    result["third_pin"] = json!({
        "parent":parent, "parent_transaction":parent_hash, "parent_after":next,
        "note_block":hex::encode(note_block.0), "proof_block":hex::encode(proof_block.0),
        "proof_call":hex::encode(call.serialize().unwrap()), "height":12, "key":hex::encode(hash.0),
        "epoch6_seed":sixth, "events":format!("{:?}",journal.events), "after":after,
        "staking_before":before_state,"staking_after":after_state,"distributed":distributed.to_string()
    });
    if let Some((endpoint, scenario)) = continuation {
        return fourth::finish(node, control, endpoint, drive, result, &custody, scenario);
    }
    result["posts"] = json!(4);
    result["selected_tip"] = json!(hex::encode(hash.0));
    result["history"] = history::write(&node, control);
    assert_eq!(result["history"]["blocks"], 20);
    assert_eq!(result["history"]["selected_tip"], result["selected_tip"]);
    let weak = Arc::downgrade(&node.db);
    drop(node);
    assert!(weak.upgrade().is_none());
    result
}
