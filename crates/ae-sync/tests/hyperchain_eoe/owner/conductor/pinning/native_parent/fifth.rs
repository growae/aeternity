use super::*;
use ae_hyperchain::parent_connector::{Consensus, fetch::Query};

fn schedule(
    node: &Node,
    number: u64,
    original: &str,
    replacement: Option<&str>,
    next: &str,
    upcoming: Option<&str>,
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
    let info = epoch(number);
    assert_eq!(info.seed.as_deref(), Some(original.as_bytes()));
    assert_eq!(info.first, BigInt::from(3 * number - 2));
    assert_eq!(info.length, BigInt::from(3));
    assert_eq!(epoch(number + 1).seed.as_deref(), Some(next.as_bytes()));
    assert_eq!(
        epoch(number + 2).seed.as_deref(),
        upcoming.map(str::as_bytes)
    );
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
    assert_eq!(selected.len(), 3);
    if let Some(replacement) = replacement {
        // P16 was replaced after its value had been committed to epoch 6.
        let displaced = leaders(replacement);
        assert_eq!(displaced.len(), 3);
        assert_ne!(selected[0], displaced[0]);
        assert_ne!(selected[1], displaced[1]);
        assert_eq!(selected[2], displaced[2]);
    }
    selected
}

fn check_leaders(node: &Node, first: u64, expected: &[String]) {
    let view = node.db.view().unwrap();
    for (i, account) in expected.iter().enumerate() {
        let height = first + i as u64;
        let hash = view.canonical_key(height).unwrap().unwrap();
        let Block::Key(key) = view.require_block(hash).unwrap() else {
            panic!("missing key {height}")
        };
        assert_eq!(&hex::encode(key.miner), account);
        assert_eq!(key.miner, key.beneficiary);
        assert_eq!(key.end_of_epoch, height == first + 2);
        assert_eq!(
            key.common.previous_key_hash,
            view.canonical_key(height - 1).unwrap().unwrap().0
        );
    }
}

// Reopen the child at each boundary before continuing with the same live parent.
fn advance(
    mut node: Node,
    control: &mut Control,
    endpoint: &parent_pins::Node,
    drive: &mut Drive,
    result: &mut Value,
    previous: &[durable::Record],
    number: u64,
) -> (Node, Vec<durable::Record>) {
    let prior_name = format!("{}_pin", fourth::pin_name(number - 1));
    let name = fourth::pin_name(number);
    let reloaded = format!("{}-epoch-finalized-reopened", fourth::pin_name(number + 1));
    let inclusion = number * 5 + 3;
    let epoch = number + 1;
    let height = 3 * epoch;
    let first = height - 2;
    let prior = &result[&prior_name];
    let seed = |n: u64| prior[format!("epoch{n}_seed")].as_str().unwrap().to_owned();
    let original = seed(epoch);
    let replacement = (number == 5).then(|| prior["replacement16"].as_str().unwrap().to_owned());
    let next_seed = seed(epoch + 1);
    let selected = schedule(
        &node,
        epoch,
        &original,
        replacement.as_deref(),
        &next_seed,
        None,
    );
    if number == 6 {
        assert_eq!(
            selected,
            [
                validators::RECIPIENT,
                validators::PRODUCER,
                validators::PRODUCER
            ]
        );
        validators::check(&node, 7);
    } else if number == 7 {
        assert_eq!(prior["epoch8_leaders"], json!(selected));
        validators::check(&node, 8);
    } else if number >= 8 {
        assert_eq!(prior[format!("epoch{epoch}_leaders")], json!(selected));
        assert_eq!(selected, [validators::RESTAKING; 3]);
        validators::check(&node, epoch);
    }
    let pending = &prior["parent_after"];
    let post = &pending["posted"][number as usize - 1];
    let signed =
        SignedTransaction::<Spend>::decode(&hex::decode(post["wire"].as_str().unwrap()).unwrap())
            .unwrap();
    let parent_hash = api::encode(ApiType::TxHash, &signed.hash().0);
    let pin = ae_hyperchain::pin::decode_parent(signed.transaction().payload(), 4096).unwrap();
    assert_eq!(pin.epoch, BigInt::from(number));
    assert_eq!(pin.height, BigInt::from(3 * number));
    assert_eq!(
        pin.block_hash,
        node.db
            .view()
            .unwrap()
            .canonical_key(3 * number)
            .unwrap()
            .unwrap()
            .0
    );
    assert_eq!(
        ae_hyperchain::block::pin_interval(&node.config.rules.consensus, &pin.epoch),
        ((inclusion - 1).into(), (inclusion + 5).into())
    );
    let sequence = 2 * number + 6;
    let parent = if matches!(number, 13 | 18 | 19) && control.sequence == sequence {
        // The original process already observed parent inclusion. Read its
        // command receipt once and independently fetch the pin below.
        assert_eq!(
            control.read(&format!("command-{sequence}.json")),
            json!({
                "sequence":sequence,"operation":format!("include-{name}"),"hash":post["hash"]
            })
        );
        let parent = control.read(&format!("reply-{sequence}.json"));
        assert_eq!(parent["sequence"], sequence);
        parent
    } else {
        control.command(
            &format!("include-{name}"),
            Some(post["hash"].as_str().unwrap()),
        )
    };
    assert_eq!(parent["before"], pending["snapshot"]);
    assert_eq!(parent["advanced"]["members"], json!([post["hash"]]));
    assert_eq!(parent["included"]["lookup"]["body"]["hash"], parent_hash);
    assert_eq!(
        parent["included"]["lookup"]["body"]["block_height"],
        inclusion
    );
    assert_eq!(parent["included"]["account"]["nonce"], number);
    assert_eq!(parent["included"]["fees"], post["fee"]);
    assert_eq!(parent["closed"]["lookup"], parent["included"]["lookup"]);
    assert_eq!(parent["closed"]["top"]["height"], inclusion + 1);
    assert_eq!(parent["closed"]["members"], json!([]));
    let upcoming = parent_key(&parent["prefix"][1]["block"], inclusion - 2);

    let mut owner = start_live(&node, endpoint);
    finalization::poll_top(owner.live());
    drive.settle(&node, owner.live());
    if let Some(replacement) = &replacement {
        let Consensus::Block { block, .. } = owner
            .live()
            .connector()
            .fetch(Query::Height(16.into()))
            .unwrap()
        else {
            panic!("replacement parent key")
        };
        assert_eq!(block.hash, replacement.as_bytes());
    }
    assert_eq!(
        reorganization::lookup(owner.live(), &parent_hash, control.deadline),
        Some(ae_hyperchain::block::Pin {
            epoch: pin.epoch,
            child_height: pin.height,
            child_hash: pin.block_hash,
            parent_height: inclusion.into()
        })
    );
    let (note_block, custody, proof) = fourth::admit(
        &node,
        &mut owner,
        drive,
        previous,
        result,
        &parent_hash,
        number,
    );
    check_leaders(&node, first, &selected[..2]);
    // At key 19 the producer differs from the last leader. Both child
    // transactions must use the last leader selected for this epoch.
    let note = custody
        .iter()
        .find(|r| {
            r.intent.parent_hash == parent_hash.as_bytes() && r.intent.kind == durable::Kind::Note
        })
        .unwrap();
    assert_eq!(hex::encode(note.intent.leader.0), selected[2]);
    assert_eq!(proof.intent.leader, note.intent.leader);
    let (before, before_state) = staking(&node, epoch);
    assert_eq!(before_state, result[&prior_name]["staking_after"]);
    result["observations"]
        .as_array_mut()
        .unwrap()
        .push(observation(&node, &format!("{name}-proof-admitted")));

    assert_eq!(drive.key(&node, owner.live()), (height, true));
    check_leaders(&node, first, &selected);
    let proof_block = included(&node, &proof);
    let call = proof_call(&node, &proof, proof_block);
    let view = node.db.view().unwrap();
    let status = view.status();
    let hash = view.canonical_key(height).unwrap().unwrap();
    assert_eq!(status.tip, Some(hash));
    let Block::Key(key) = view.require_block(hash).unwrap() else {
        panic!("missing epoch boundary {height}")
    };
    assert_eq!(key.common.previous_hash, proof_block.0);
    let vote = node
        .config
        .reader(view.clone(), node.config.profile.clone())
        .unwrap()
        .finalize_info(&RunEnv::Hash(proof_block.0.to_vec()))
        .unwrap()
        .unwrap();
    assert_eq!(vote.epoch, Fate::Integer(epoch.into()));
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
        epoch: Fate::Integer(epoch.into()),
        height: height.into(),
    }));
    assert!(!journal.events.contains(&Event::IncorrectPin));
    assert!(!journal.events.contains(&Event::NoPin));
    assert!(journal.events.iter().any(|event| matches!(event,
        Event::NewEpoch(info) if info.epoch == Fate::Integer((epoch + 1).into())
            && info.seed.as_deref() == Some(next_seed.as_bytes())
    )));
    drop(view);
    let after = finalization::epoch_state(&node, epoch + 1, 7, 0);
    assert_eq!(after["pin"], "None");
    let (balance, after_state) = staking(&node, epoch + 1);
    if number == 7 {
        assert!(before <= BigInt::from(u64::MAX));
        assert!(balance > BigInt::from(u64::MAX));
        assert_eq!(balance, BigInt::from(21_000_038_502_602_006_049u128));
    } else if number == 8 {
        assert_eq!(before, BigInt::from(21_000_038_502_602_006_049u128));
        assert_eq!(balance, BigInt::from(24_000_044_288_213_006_056u128));
    } else if number == 9 {
        assert_eq!(before, BigInt::from(24_000_044_288_213_006_056u128));
        assert_eq!(balance, BigInt::from(27_000_050_063_298_006_063u128));
    } else if number == 14 {
        assert_eq!(before, BigInt::from(39_000_073_163_630_006_091u128));
        assert_eq!(balance, BigInt::from(42_000_078_938_715_006_098u128));
    } else if number == 13 {
        assert_eq!(before, BigInt::from(36_000_067_388_539_006_084u128));
        assert_eq!(balance, BigInt::from(39_000_073_163_630_006_091u128));
    }
    let distributed = balance - before;
    assert_eq!(distributed, payout::distribution(&node, height));
    let check = |node: &Node| {
        payout::check_rewards(node, height);
        assert_eq!(
            schedule(
                node,
                epoch,
                &original,
                replacement.as_deref(),
                &next_seed,
                Some(&upcoming)
            ),
            selected
        );
        if number == 6 {
            assert_eq!(after_state["balance"], "18000032716991006042");
            validators::check(node, 8);
            let leaders = schedule(node, 8, &next_seed, None, &upcoming, None);
            assert_eq!(
                leaders,
                [
                    validators::PRODUCER,
                    validators::RECIPIENT,
                    validators::PRODUCER
                ]
            );
            Some(leaders)
        } else if number >= 7 {
            // The seed selects the next epoch with its locked weights.
            // Today's payout cannot influence that election yet.
            validators::check(node, epoch + 1);
            let leaders = schedule(node, epoch + 1, &next_seed, None, &upcoming, None);
            assert_eq!(leaders, [validators::RESTAKING; 3]);
            Some(leaders)
        } else {
            None
        }
    };
    let next_leaders = check(&node);

    let next = control.command("snapshot", None);
    assert_eq!(next["posts"], epoch);
    let post = &next["posted"][number as usize];
    assert_eq!(post["nonce"], epoch);
    assert_eq!(post["pin"]["epoch"], epoch);
    assert_eq!(post["pin"]["height"], height);
    assert_eq!(post["pin"]["block_hash"], hex::encode(hash.0));
    assert_eq!(next["snapshot"]["lookup"]["body"]["block_height"], -1);
    assert_eq!(next["snapshot"]["account"], parent["closed"]["account"]);
    assert_eq!(next["snapshot"]["members"], json!([post["hash"]]));
    let mut report = json!({
        "parent":parent,"parent_after":next,"parent_transaction":parent_hash,
        "leaders":selected,"note_block":hex::encode(note_block.0),"proof_block":hex::encode(proof_block.0),
        "proof_call":hex::encode(call.serialize().unwrap()),"height":height,"key":hex::encode(hash.0),
        "events":format!("{:?}",journal.events),"after":after,"staking_before":before_state,
        "staking_after":after_state,"distributed":distributed.to_string(),
    });
    if let Some(replacement) = &replacement {
        report["replacement16"] = json!(replacement);
    }
    if let Some(leaders) = &next_leaders {
        report[format!("epoch{}_leaders", epoch + 1)] = json!(leaders);
    }
    for (i, seed) in [&original, &next_seed, &upcoming].into_iter().enumerate() {
        report[format!("epoch{}_seed", epoch + i as u64)] = json!(seed);
    }
    result[format!("{name}_pin")] = report;
    result["posts"] = json!(epoch);
    result["selected_tip"] = json!(hex::encode(hash.0));
    if epoch == 6 && process_recovery::interrupting() {
        let saved = checkpoint(&node);
        assert_eq!(owner.live().pinning().unwrap().status().state, saved.state);
        assert!(saved.state.enabled && saved.pending.is_none());
        let active = saved.state.active.unwrap();
        assert!(!active.child_note);
        assert_eq!(active.next_last, BigInt::from(20));
        assert_eq!(hex::encode(active.leader.0), validators::PRODUCER);
        assert_eq!(
            active.parent_hash.as_deref(),
            Some(
                next["snapshot"]["lookup"]["body"]["hash"]
                    .as_str()
                    .unwrap()
                    .as_bytes()
            )
        );
        process_recovery::interrupt(&node, control, drive, result);
    }
    node = reopen(node, &mut owner, &reloaded, result);
    assert_eq!(
        node.db
            .view()
            .unwrap()
            .hyperchain_event(status.revision)
            .unwrap(),
        Some(journal.clone())
    );
    assert_eq!(check(&node), next_leaders);
    check_leaders(&node, first, &selected);
    assert_eq!(staking(&node, epoch + 1).1, after_state);
    if number >= 7 {
        // The next post is still pending. The reopened agent must retain
        // its hash and the new epoch's last leader before any note is sent.
        let pending = SignedTransaction::<Spend>::decode(
            &hex::decode(post["wire"].as_str().unwrap()).unwrap(),
        )
        .unwrap();
        let tx = pending.transaction();
        assert_eq!(tx.sender(), signer(99).public_key());
        assert_eq!(tx.nonce(), &Unsigned::from(epoch));
        assert_eq!(post["hash"], hex::encode(pending.hash().0));
        let pin = ae_hyperchain::pin::decode_parent(tx.payload(), 4096).unwrap();
        assert_eq!(pin.epoch, BigInt::from(epoch));
        assert_eq!(pin.height, BigInt::from(height));
        assert_eq!(pin.block_hash, hash.0);
        let encoded = api::encode(ApiType::TxHash, &pending.hash().0);
        assert_eq!(next["snapshot"]["lookup"]["body"]["hash"], encoded);
        let saved = checkpoint(&node);
        let active = saved.state.active.unwrap();
        assert!(saved.state.enabled && !active.child_note && saved.pending.is_none());
        assert_eq!(active.parent_hash.as_deref(), Some(encoded.as_bytes()));
        assert_eq!(active.next_last, BigInt::from(height + 2));
        assert_eq!(hex::encode(active.leader.0), validators::RESTAKING);
    }
    assert_eq!(records(&node), custody);
    for record in &custody {
        included(&node, record);
    }
    assert_eq!(proof_call(&node, &proof, proof_block), call);
    (node, custody)
}

pub(super) fn finish(
    node: Node,
    control: &mut Control,
    endpoint: &parent_pins::Node,
    drive: &mut Drive,
    mut result: Value,
    previous: &[durable::Record],
    scenario: Scenario,
) -> Value {
    let Scenario::ThroughPin(last @ 5..=21) = scenario else {
        unreachable!("fixture pin")
    };
    let (mut node, mut custody) = advance(node, control, endpoint, drive, &mut result, previous, 5);
    for number in 6..=last {
        if process_recovery::saving_pin() == Some(number) {
            assert_eq!(control.sequence, 2 * number + 5);
            let previous = format!("{}_pin", fourth::pin_name(number - 1));
            let pending = &result[previous]["parent_after"];
            let hash = pending["posted"][number as usize - 1]["hash"]
                .as_str()
                .unwrap();
            let parent =
                control.command(&format!("include-{}", fourth::pin_name(number)), Some(hash));
            assert_eq!(parent["before"], pending["snapshot"]);
            assert_eq!(
                parent["included"]["lookup"]["body"]["block_height"],
                5 * number + 3
            );
            assert_eq!(parent["closed"]["top"]["height"], 5 * number + 4);
            assert_eq!(custody.len(), 2 * (number as usize - 1));
            assert_eq!(records(&node), custody);
            process_recovery::save(node, control, drive, result);
            return Value::Null;
        }
        (node, custody) = advance(
            node,
            control,
            endpoint,
            drive,
            &mut result,
            &custody,
            number,
        );
    }
    close(node, control, result, last)
}

// Replace the ordinary key-18 reopen with recovery from a process that
// died while the sixth parent transaction was still in the mempool.
pub(in super::super) fn resume_pending(
    mut node: Node,
    control: &mut Control,
    endpoint: &parent_pins::Node,
    drive: &mut Drive,
    mut result: Value,
) -> Value {
    assert_eq!(control.sequence, 17);
    let mut custody = records(&node);
    assert_eq!(custody.len(), 10);
    let view = node.db.view().unwrap();
    let status = view.status();
    let tip = view.canonical_key(18).unwrap().unwrap();
    assert_eq!(status.tip, Some(tip));
    assert_eq!(view.canonical_key(19).unwrap(), None);
    let journal = view.hyperchain_event(status.revision).unwrap().unwrap();
    drop(view);
    let fifth = &result["fifth_pin"];
    assert_eq!(fifth["key"], hex::encode(tip.0));
    assert_eq!(fifth["events"], format!("{:?}", journal.events));
    assert_eq!(staking(&node, 7).1, fifth["staking_after"]);
    payout::check_rewards(&node, 18);
    let seed = |n| fifth[format!("epoch{n}_seed")].as_str().unwrap();
    let leaders = schedule(
        &node,
        6,
        seed(6),
        fifth["replacement16"].as_str(),
        seed(7),
        Some(seed(8)),
    );
    assert_eq!(fifth["leaders"], json!(leaders));
    check_leaders(&node, 16, &leaders);
    for record in &custody {
        included(&node, record);
    }
    let proof = custody
        .iter()
        .find(|record| {
            record.intent.parent_hash == fifth["parent_transaction"].as_str().unwrap().as_bytes()
                && matches!(record.intent.kind, durable::Kind::Proof(_))
        })
        .unwrap();
    let proof_block = included(&node, proof);
    assert_eq!(hex::encode(proof_block.0), fifth["proof_block"]);
    assert_eq!(
        hex::encode(proof_call(&node, proof, proof_block).serialize().unwrap()),
        fifth["proof_call"]
    );
    let mut owner = start_live(&node, endpoint);
    let saved = checkpoint(&node);
    assert_eq!(owner.live().pinning().unwrap().status().state, saved.state);
    let hash = saved
        .state
        .active
        .as_ref()
        .unwrap()
        .parent_hash
        .as_ref()
        .unwrap();
    assert_eq!(
        reorganization::lookup(
            owner.live(),
            std::str::from_utf8(hash).unwrap(),
            control.deadline
        ),
        Some(ae_hyperchain::block::Pin {
            epoch: 6.into(),
            child_height: 18.into(),
            child_hash: tip.0.to_vec(),
            parent_height: (-1).into(),
        })
    );
    owner.join();
    assert_eq!(checkpoint(&node), saved);
    assert_eq!(records(&node), custody);
    let mut reopened = result["process_recovery"]["before"].clone();
    reopened["phase"] = json!("sixth-epoch-finalized-reopened");
    assert_eq!(
        observation(&node, "sixth-epoch-finalized-reopened"),
        reopened
    );
    result["observations"]
        .as_array_mut()
        .unwrap()
        .push(reopened);
    assert_eq!(result["reopens"], 6);
    result["reopens"] = json!(7);
    for number in 6..=18 {
        (node, custody) = advance(
            node,
            control,
            endpoint,
            drive,
            &mut result,
            &custody,
            number,
        );
    }
    assert_eq!(custody.len(), 36);
    close(node, control, result, 18)
}

pub(in super::super) fn resume_epoch(
    node: Node,
    control: &mut Control,
    endpoint: &parent_pins::Node,
    drive: &mut Drive,
    mut result: Value,
    last: u64,
) -> Value {
    let first = process_recovery::handoff_pin(last);
    assert_eq!(control.sequence, 2 * first + 6);
    let custody = records(&node);
    assert_eq!(custody.len(), 2 * (first as usize - 1));
    for record in &custody {
        included(&node, record);
    }
    let view = node.db.view().unwrap();
    assert_eq!(view.status().tip, view.canonical_key(3 * first).unwrap());
    assert_eq!(view.canonical_key(3 * first + 1).unwrap(), None);
    drop(view);
    let previous = format!("{}_pin", fourth::pin_name(first - 1));
    assert_eq!(
        staking(&node, first + 1).1,
        result[previous]["staking_after"]
    );
    validators::check(&node, first + 1);
    let (mut node, mut custody) = (node, custody);
    for number in first..=last {
        (node, custody) = advance(
            node,
            control,
            endpoint,
            drive,
            &mut result,
            &custody,
            number,
        );
        assert_eq!(custody.len(), 2 * number as usize);
    }
    close(node, control, result, last)
}

fn close(node: Node, control: &Control, mut result: Value, last: u64) -> Value {
    // Genesis and the first five epochs use 25 blocks. Each further
    // epoch adds three keys and the note and proof microblocks.
    let blocks = (last + 1) * 5;
    assert_eq!(result["reopens"], last + 2);
    result["history"] = history::write(&node, control);
    assert_eq!(result["history"]["blocks"], blocks);
    assert_eq!(result["history"]["selected_tip"], result["selected_tip"]);
    let weak = Arc::downgrade(&node.db);
    drop(node);
    assert!(weak.upgrade().is_none());
    result
}
