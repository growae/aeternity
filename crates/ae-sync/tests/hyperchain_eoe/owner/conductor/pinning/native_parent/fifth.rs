use super::*;
use ae_hyperchain::parent_connector::{Consensus, fetch::Query};

// P16 was replaced after its value had been committed to epoch 6.
// The replacement nominates different leaders for the first two slots.
fn schedule(
    node: &Node,
    original: &str,
    replacement: &str,
    seventh: &str,
    eighth: Option<&str>,
) -> Vec<String> {
    let view = node.db.view().unwrap();
    let env = RunEnv::Hash(view.status().tip.unwrap().0.to_vec());
    let reader = node
        .config
        .reader(view, node.config.profile.clone())
        .unwrap();
    let epoch = |n: u64| {
        reader
            .epoch_info_for_epoch(&env, Fate::Integer(n.into()))
            .unwrap()
    };
    let info = epoch(6);
    assert_eq!(info.seed.as_deref(), Some(original.as_bytes()));
    assert_eq!(info.first, BigInt::from(16));
    assert_eq!(info.length, BigInt::from(3));
    assert_eq!(epoch(7).seed.as_deref(), Some(seventh.as_bytes()));
    assert_eq!(epoch(8).seed.as_deref(), eighth.map(str::as_bytes));
    let validators = info.validators.unwrap();
    let leaders = |seed: &str| {
        reader
            .validator_schedule(
                &env,
                seed.as_bytes().to_vec(),
                validators.clone(),
                Fate::Integer(info.length.clone()),
            )
            .unwrap()
            .into_iter()
            .map(|leader| {
                let ObjectPayload::Bytes(key) = leader else {
                    panic!("expected leader account")
                };
                hex::encode(key)
            })
            .collect::<Vec<_>>()
    };
    let selected = leaders(original);
    let displaced = leaders(replacement);
    assert_eq!(selected.len(), 3);
    assert_eq!(displaced.len(), 3);
    assert_ne!(selected[0], displaced[0]);
    assert_ne!(selected[1], displaced[1]);
    assert_eq!(selected[2], displaced[2]);
    selected
}

fn check_leaders(node: &Node, expected: &[String]) {
    let view = node.db.view().unwrap();
    for (i, account) in expected.iter().enumerate() {
        let height = 16 + i as u64;
        let hash = view.canonical_key(height).unwrap().unwrap();
        let Block::Key(key) = view.require_block(hash).unwrap() else {
            panic!("missing epoch-6 key")
        };
        assert_eq!(&hex::encode(key.miner), account);
        assert_eq!(key.miner, key.beneficiary);
        assert_eq!(key.end_of_epoch, height == 18);
        assert_eq!(
            key.common.previous_key_hash,
            view.canonical_key(height - 1).unwrap().unwrap().0
        );
    }
}

pub(super) fn finish(
    mut node: Node,
    control: &mut Control,
    endpoint: &parent_pins::Node,
    drive: &mut Drive,
    mut result: Value,
    previous: &[durable::Record],
) -> Value {
    let prior = &result["fourth_pin"];
    let original = prior["epoch6_seed"].as_str().unwrap().to_owned();
    let replacement = prior["replacement16"].as_str().unwrap().to_owned();
    let seventh = prior["epoch7_seed"].as_str().unwrap().to_owned();
    let selected = schedule(&node, &original, &replacement, &seventh, None);
    let pending = &prior["parent_after"];
    let post = &pending["posted"][4];
    let signed =
        SignedTransaction::<Spend>::decode(&hex::decode(post["wire"].as_str().unwrap()).unwrap())
            .unwrap();
    let parent_hash = api::encode(ApiType::TxHash, &signed.hash().0);
    let pin = ae_hyperchain::pin::decode_parent(signed.transaction().payload(), 4096).unwrap();
    assert_eq!(pin.epoch, BigInt::from(5));
    assert_eq!(pin.height, BigInt::from(15));
    assert_eq!(
        pin.block_hash,
        node.db
            .view()
            .unwrap()
            .canonical_key(15)
            .unwrap()
            .unwrap()
            .0
    );
    assert_eq!(
        ae_hyperchain::block::pin_interval(&node.config.rules.consensus, &pin.epoch),
        (27.into(), 33.into())
    );
    let parent = control.command("include-fifth", Some(post["hash"].as_str().unwrap()));
    assert_eq!(parent["before"], pending["snapshot"]);
    assert_eq!(parent["advanced"]["members"], json!([post["hash"]]));
    assert_eq!(parent["included"]["lookup"]["body"]["hash"], parent_hash);
    assert_eq!(parent["included"]["lookup"]["body"]["block_height"], 28);
    assert_eq!(parent["included"]["account"]["nonce"], 5);
    assert_eq!(parent["included"]["fees"], post["fee"]);
    assert_eq!(parent["closed"]["lookup"], parent["included"]["lookup"]);
    assert_eq!(parent["closed"]["top"]["height"], 29);
    assert_eq!(parent["closed"]["members"], json!([]));
    let eighth = parent_key(&parent["prefix"][1]["block"], 26);

    let mut owner = start_live(&node, endpoint);
    finalization::poll_top(owner.live());
    drive.settle(&node, owner.live());
    let Consensus::Block { block, .. } = owner
        .live()
        .connector()
        .fetch(Query::Height(16.into()))
        .unwrap()
    else {
        panic!("replacement parent key")
    };
    assert_eq!(block.hash, replacement.as_bytes());
    assert_eq!(
        reorganization::lookup(owner.live(), &parent_hash, control.deadline),
        Some(ae_hyperchain::block::Pin {
            epoch: pin.epoch,
            child_height: pin.height,
            child_hash: pin.block_hash,
            parent_height: 28.into()
        })
    );
    let (note_block, custody, proof) = fourth::admit(
        &node,
        &mut owner,
        drive,
        previous,
        &mut result,
        &parent_hash,
        5,
    );
    check_leaders(&node, &selected[..2]);
    let (before, before_state) = staking(&node, 6);
    assert_eq!(before_state, result["fourth_pin"]["staking_after"]);
    result["observations"]
        .as_array_mut()
        .unwrap()
        .push(observation(&node, "fifth-proof-admitted"));

    assert_eq!(drive.key(&node, owner.live()), (18, true));
    check_leaders(&node, &selected);
    let proof_block = included(&node, &proof);
    let call = proof_call(&node, &proof, proof_block);
    let view = node.db.view().unwrap();
    let status = view.status();
    let hash = view.canonical_key(18).unwrap().unwrap();
    assert_eq!(status.tip, Some(hash));
    let Block::Key(key) = view.require_block(hash).unwrap() else {
        panic!("key 18")
    };
    assert_eq!(key.common.previous_hash, proof_block.0);
    let vote = node
        .config
        .reader(view.clone(), node.config.profile.clone())
        .unwrap()
        .finalize_info(&RunEnv::Hash(proof_block.0.to_vec()))
        .unwrap()
        .unwrap();
    assert_eq!(vote.epoch, Fate::Integer(6.into()));
    assert_eq!(vote.parent_hash, original.as_bytes());
    assert_eq!(
        vote.fork.as_deref(),
        Some(key.common.previous_key_hash.as_slice())
    );
    assert_eq!(vote.epoch_length, Some(Fate::Integer(3.into())));
    assert_eq!(vote.producer, ObjectPayload::Bytes(key.miner.to_vec()));
    let journal = view.hyperchain_event(status.revision).unwrap().unwrap();
    assert!(journal.events.contains(&Event::PinAccepted {
        reward: 7.into(),
        recipient: ObjectPayload::Bytes(key.beneficiary.to_vec()),
        epoch: Fate::Integer(6.into()),
        height: 18.into(),
    }));
    assert!(!journal.events.contains(&Event::IncorrectPin));
    assert!(!journal.events.contains(&Event::NoPin));
    assert!(journal.events.iter().any(|event|matches!(event,Event::NewEpoch(info) if info.epoch==Fate::Integer(7.into()) && info.seed.as_deref()==Some(seventh.as_bytes()))));
    drop(view);
    let after = finalization::epoch_state(&node, 7, 7, 0);
    assert_eq!(after["pin"], "None");
    let (balance, after_state) = staking(&node, 7);
    let distributed = balance - before;
    assert_eq!(distributed, payout::distribution(&node, 18));
    payout::check_rewards(&node, 18);
    assert_eq!(
        schedule(&node, &original, &replacement, &seventh, Some(&eighth)),
        selected
    );

    let next = control.command("snapshot", None);
    assert_eq!(next["posts"], 6);
    let post = &next["posted"][5];
    assert_eq!(post["nonce"], 6);
    assert_eq!(post["pin"]["epoch"], 6);
    assert_eq!(post["pin"]["height"], 18);
    assert_eq!(post["pin"]["block_hash"], hex::encode(hash.0));
    assert_eq!(next["snapshot"]["lookup"]["body"]["block_height"], -1);
    assert_eq!(next["snapshot"]["account"], parent["closed"]["account"]);
    assert_eq!(next["snapshot"]["members"], json!([post["hash"]]));
    node = reopen(
        node,
        &mut owner,
        "sixth-epoch-finalized-reopened",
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
    payout::check_rewards(&node, 18);
    check_leaders(&node, &selected);
    assert_eq!(
        schedule(&node, &original, &replacement, &seventh, Some(&eighth)),
        selected
    );
    assert_eq!(staking(&node, 7).1, after_state);
    assert_eq!(records(&node), custody);
    for record in &custody {
        included(&node, record);
    }
    assert_eq!(proof_call(&node, &proof, proof_block), call);
    result["fifth_pin"] = json!({
        "parent":parent,"parent_after":next,"parent_transaction":parent_hash,
        "epoch6_seed":original,"replacement16":replacement,"epoch7_seed":seventh,"epoch8_seed":eighth,
        "leaders":selected,"note_block":hex::encode(note_block.0),"proof_block":hex::encode(proof_block.0),
        "proof_call":hex::encode(call.serialize().unwrap()),"height":18,"key":hex::encode(hash.0),
        "events":format!("{:?}",journal.events),"after":after,"staking_before":before_state,
        "staking_after":after_state,"distributed":distributed.to_string(),
    });
    result["posts"] = json!(6);
    result["selected_tip"] = json!(hex::encode(hash.0));
    result["history"] = history::write(&node, control);
    assert_eq!(result["history"]["blocks"], 30);
    assert_eq!(result["history"]["selected_tip"], result["selected_tip"]);
    let weak = Arc::downgrade(&node.db);
    drop(node);
    assert!(weak.upgrade().is_none());
    result
}
