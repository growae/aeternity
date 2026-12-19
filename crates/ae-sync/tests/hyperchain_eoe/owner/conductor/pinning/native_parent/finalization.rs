use super::*;
use ae_hyperchain::{block::Event, chain::RunEnv};
use ae_vm_fate::value::{ObjectPayload, Value as Fate};

pub(super) fn poll_top(owner: &mut Conductor<Otp26>) {
    // Use the real connector's top request. A short parent can legitimately
    // lack the speculative future target while supplying finalized entropy.
    owner.connector().check_top().unwrap();
    owner.connector().barrier(Duration::from_secs(5)).unwrap();
    owner.parent().barrier(Duration::from_secs(5)).unwrap();
}

pub(super) fn epoch_state(node: &Node, epoch: u64, current: u64, carried: u64) -> Value {
    let view = node.db.view().unwrap();
    let before = view.status();
    let tip = before.tip.unwrap();
    let reader = node
        .config
        .reader(view.clone(), node.config.profile.clone())
        .unwrap();
    let env = RunEnv::Hash(tip.0.to_vec());
    let info = reader.epoch_info(&env).unwrap();
    assert_eq!(info.epoch, Fate::Integer(epoch.into()));
    let reward = reader.pin_reward(&env).unwrap();
    assert_eq!(reward.base, Fate::Integer(7.into()));
    assert_eq!(reward.current, Fate::Integer(current.into()));
    assert_eq!(reward.carry_over, Fate::Integer(carried.into()));
    let pin = reader.pin_info(&env).unwrap();
    let finalization = reader.finalize_info(&env).unwrap();
    assert_eq!(node.db.view().unwrap().status(), before);
    json!({"epoch":epoch,"first":info.first.to_string(),"last":info.last.to_string(),
        "pin_reward":{"base":7,"current":current,"carry_over":carried},
        "pin":format!("{pin:?}"),"finalization":format!("{finalization:?}")})
}

pub(super) fn finish(
    mut node: Node,
    control: &mut Control,
    endpoint: &parent_pins::Node,
    drive: &mut Drive,
    scenario: Scenario,
    custody: &[durable::Record],
    mut result: Value,
) -> Value {
    let accepted = matches!(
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
            | Scenario::FifthPin
            | Scenario::SixthPin
            | Scenario::SeventhPin
            | Scenario::EighthPin
            | Scenario::SecondPin
            | Scenario::ProcessRecovery
    );
    let before = epoch_state(&node, 2, 14, 7);
    let pin = ae_hyperchain::pin::decode_parent(
        SignedTransaction::<Spend>::decode(
            &hex::decode(result["parent_wire"].as_str().unwrap()).unwrap(),
        )
        .unwrap()
        .transaction()
        .payload(),
        4096,
    )
    .unwrap();
    let (minimum, maximum) =
        ae_hyperchain::block::pin_interval(&node.config.rules.consensus, &pin.epoch);
    assert_eq!((&minimum, &maximum), (&7.into(), &13.into()));
    let inclusion = BigInt::from(result["parent_inclusion_height"].as_u64().unwrap());
    assert_eq!(inclusion >= minimum && inclusion <= maximum, accepted);
    let mut owner = start_live(&node, endpoint);
    poll_top(owner.live());
    drive.settle(&node, owner.live());
    assert_eq!(records(&node), custody);
    let (height, eoe) = drive.key(&node, owner.live());
    assert_eq!(height, 6);
    assert!(
        !eoe,
        "the restarted attempt did not carry a newly finalized micro"
    );
    let view = node.db.view().unwrap();
    let status = view.status();
    let key_hash = view.canonical_key(6).unwrap().unwrap();
    assert_eq!(status.tip, Some(key_hash));
    let Block::Key(key) = view.require_block(key_hash).unwrap() else {
        panic!("EOE key")
    };
    ae_hyperchain::signing::verify_key(&key).unwrap();
    assert_eq!(key.end_of_epoch, eoe);
    let journal = view.hyperchain_event(status.revision).unwrap().unwrap();
    if accepted {
        assert_eq!(
            journal
                .events
                .iter()
                .filter(|event| matches!(event, Event::PinAccepted { .. }))
                .count(),
            1
        );
        assert!(journal.events.contains(&Event::PinAccepted {
            reward: 14.into(),
            recipient: ObjectPayload::Bytes(key.beneficiary.to_vec()),
            epoch: Fate::Integer(2.into()),
            height: 6.into(),
        }));
        assert!(!journal.events.contains(&Event::IncorrectPin));
    } else {
        assert!(journal.events.contains(&Event::IncorrectPin));
        assert!(
            !journal
                .events
                .iter()
                .any(|e| matches!(e, Event::PinAccepted { .. }))
        );
    }
    assert!(!journal.events.contains(&Event::NoPin));
    assert!(
        journal
            .events
            .iter()
            .any(|e| matches!(e, Event::NewEpoch(info) if info.epoch==Fate::Integer(3.into())))
    );
    let reader = node
        .config
        .reader(view.clone(), node.config.profile.clone())
        .unwrap();
    let env = RunEnv::Hash(key_hash.0.to_vec());
    let finalized = reader.finalize_info(&env).unwrap();
    assert_eq!(
        format!("{finalized:?}"),
        before["finalization"].as_str().unwrap()
    );
    let voted = finalized.as_ref().map(|record| {
        json!({
        "epoch":format!("{:?}",record.epoch),
        "producer":format!("{:?}",record.producer),
        "fork_votes":record.votes.as_ref().map(Vec::len),
        "length_votes":record.length_votes.as_ref().map(Vec::len)})
    });
    assert!(reader.pin_info(&env).unwrap().is_none());
    drop((reader, view));
    let after = epoch_state(
        &node,
        3,
        if accepted { 7 } else { 21 },
        if accepted { 0 } else { 14 },
    );
    assert_eq!(records(&node), custody);
    let saved = checkpoint(&node);
    assert!(saved.state.enabled && saved.pending.is_none());
    assert!(!saved.state.active.as_ref().unwrap().child_note);
    let parent = control.command("snapshot", None);
    assert_eq!(parent["posts"], 2);
    let posts = parent["posted"].as_array().unwrap();
    assert_eq!(posts[0]["wire"], result["parent_wire"]);
    assert_eq!(posts[1]["nonce"], 2);
    assert_eq!(posts[1]["pin"]["epoch"], 2);
    assert_eq!(posts[1]["pin"]["height"], 6);
    assert_eq!(posts[1]["pin"]["block_hash"], hex::encode(key_hash.0));
    let next = SignedTransaction::<Spend>::decode(
        &hex::decode(posts[1]["wire"].as_str().unwrap()).unwrap(),
    )
    .unwrap();
    let next_hash = api::encode(ApiType::TxHash, &next.hash().0);
    assert_eq!(
        saved.state.active.as_ref().unwrap().parent_hash.as_deref(),
        Some(next_hash.as_bytes())
    );
    assert_eq!(parent["snapshot"]["lookup"]["body"]["block_height"], -1);
    assert_eq!(parent["snapshot"]["account"]["nonce"], 1);
    assert_eq!(parent["snapshot"]["members"], json!([posts[1]["hash"]]));
    if scenario == Scenario::ParentRecovery {
        let restarted =
            recovery::restart(&node, control, &parent["snapshot"], &parent["posted"], 3);
        result["parent_restarts"]
            .as_array_mut()
            .unwrap()
            .push(restarted);
    }
    let observed = observation(&node, "second-epoch-finalized");
    let weak = Arc::downgrade(&node.db);
    owner.join();
    node = node.reopen();
    assert!(weak.upgrade().is_none());
    assert_eq!(node.db.view().unwrap().status(), status);
    assert_eq!(
        node.db
            .view()
            .unwrap()
            .hyperchain_event(status.revision)
            .unwrap(),
        Some(journal.clone())
    );
    assert_eq!(checkpoint(&node), saved);
    assert_eq!(records(&node), custody);
    assert_eq!(
        epoch_state(
            &node,
            3,
            if accepted { 7 } else { 21 },
            if accepted { 0 } else { 14 }
        ),
        after
    );
    let reopened = observation(&node, "third-reopen");
    let mut comparable = reopened.clone();
    comparable["phase"] = observed["phase"].clone();
    assert_eq!(comparable, observed);
    for record in custody {
        included(&node, record);
    }
    result["observations"]
        .as_array_mut()
        .unwrap()
        .extend([observed, reopened]);
    result["finalization"] = json!({"accepted":accepted,"height":6,"key":hex::encode(key_hash.0),
        "events":format!("{:?}",journal.events),"before":before,"after":after,
        "minimum_parent_height":minimum.to_string(),"maximum_parent_height":maximum.to_string(),
        "parent_after":parent,"next_pin":posts[1],"next_height":7,
        "key_voted_finalization_flag":key.end_of_epoch,"retained_vote_record":voted});
    result["posts"] = json!(2);
    result["reopens"] = json!(3);
    if matches!(
        scenario,
        Scenario::FinalizedReorg
            | Scenario::ReplacementEntropy
            | Scenario::LiveElection
            | Scenario::LivePayout
            | Scenario::FourthPin
            | Scenario::FifthPin
            | Scenario::SixthPin
            | Scenario::SeventhPin
            | Scenario::EighthPin
    ) {
        return reorganization::after_finalization(
            node, control, endpoint, drive, custody, result, scenario,
        );
    }
    if scenario == Scenario::SecondPin {
        return second_pin::finish(node, control, endpoint, drive, custody, result, None);
    }
    owner = start_live(&node, endpoint);
    poll_top(owner.live());
    drive.settle(&node, owner.live());
    assert_eq!(drive.key(&node, owner.live()), (7, false));
    assert_eq!(records(&node), custody);
    let mut final_parent = control.command("snapshot", None);
    assert_ne!(final_parent["sequence"], parent["sequence"]);
    final_parent["sequence"] = parent["sequence"].clone();
    assert_eq!(final_parent, parent);
    let continued = observation(&node, "next-epoch-key");
    let last = node.db.view().unwrap().status();
    let weak = Arc::downgrade(&node.db);
    owner.join();
    result["history"] = history::write(&node, control);
    drop(node);
    assert!(weak.upgrade().is_none());
    result["observations"]
        .as_array_mut()
        .unwrap()
        .push(continued);
    result["selected_tip"] = json!(hex::encode(last.tip.unwrap().0));
    result
}
