use super::*;
use ae_hyperchain::{block::Event, chain::RunEnv, consensus_contract::Contract};
use ae_vm_fate::value::{ObjectPayload, Value as Fate};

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

pub(super) fn finish(
    mut node: Node,
    control: &mut Control,
    endpoint: &parent_pins::Node,
    drive: &mut Drive,
    previous: &[durable::Record],
    mut result: Value,
    after_reorganization: Option<Owned>,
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
    let (parent, mut owner) = if let Some(owner) = after_reorganization {
        let parent = result["parent_reorganization"]["reincluded"].clone();
        assert_eq!(parent["included"]["lookup"]["body"]["block_height"], 14);
        assert_eq!(parent["included"]["lookup"]["body"]["hash"], parent_hash);
        (parent, owner)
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
        (parent, owner)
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
    node = reopen(
        node,
        &mut owner,
        "second-note-admitted-reopened",
        &mut result,
    );
    assert_eq!(records(&node), noted);
    owner = start_live(&node, endpoint);
    finalization::poll_top(owner.live());
    drive.settle(&node, owner.live());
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
            owner.live().stop_production().unwrap();
            break;
        }
    }
    drive.settle(&node, owner.live());
    let proof_block = included(&node, &proof);
    let call = proof_call(&node, &proof, proof_block);
    assert_eq!(node.db.view().unwrap().canonical_key(9).unwrap(), None);
    let before = finalization::epoch_state(&node, 3, 7, 0);
    let (staking_before_balance, staking_before) = staking(&node, 3);
    node = reopen(
        node,
        &mut owner,
        "second-proof-included-reopened",
        &mut result,
    );
    assert_eq!(records(&node), custody);
    assert_eq!(proof_call(&node, &proof, proof_block), call);
    assert_eq!(staking(&node, 3).1, staking_before);
    owner = start_live(&node, endpoint);
    finalization::poll_top(owner.live());
    drive.settle(&node, owner.live());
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
    let expected_seeds = (fourth, Some(expected));
    assert_eq!(drive.key(&node, owner.live()), (9, false));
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
    assert!(distributed > 14.into());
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
    owner = start_live(&node, endpoint);
    finalization::poll_top(owner.live());
    drive.settle(&node, owner.live());
    assert_eq!(drive.key(&node, owner.live()), (10, false));
    assert_eq!(seeds(&node), expected_seeds);
    assert_eq!(records(&node), custody);
    let mut unchanged = control.command("snapshot", None);
    unchanged["sequence"] = parent_after["sequence"].clone();
    assert_eq!(unchanged, parent_after);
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
    result["posts"] = json!(3);
    result["selected_tip"] = json!(hex::encode(node.db.view().unwrap().status().tip.unwrap().0));
    let weak = Arc::downgrade(&node.db);
    owner.join();
    result["history"] = history::write(&node, control);
    drop(node);
    assert!(weak.upgrade().is_none());
    result
}
