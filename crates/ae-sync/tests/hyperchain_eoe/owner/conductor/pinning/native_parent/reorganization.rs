use super::*;

pub(super) fn lookup(
    c: &Conductor<Otp26>,
    hash: &str,
    deadline: Instant,
) -> Option<ae_hyperchain::block::Pin> {
    let mut request = c
        .parent_utilities()
        .unwrap()
        .pin_by_hash(hash.as_bytes())
        .unwrap();
    loop {
        assert!(Instant::now() < deadline, "parent pin lookup stalled");
        if let Some(result) = request.try_result() {
            return result.unwrap();
        }
        thread::sleep(Duration::from_millis(2));
    }
}

pub(super) fn exercise(
    node: &Node,
    c: &Conductor<Otp26>,
    control: &mut Control,
    hash: &str,
) -> Value {
    detach(node, c, control, hash).reinclude(node, c, control, hash)
}

pub(super) struct Detached {
    before: Value,
    expected: ae_hyperchain::block::Pin,
    reorganization: Value,
}

pub(super) fn detach(
    node: &Node,
    c: &Conductor<Otp26>,
    control: &mut Control,
    hash: &str,
) -> Detached {
    let before = observation(node, "parent-reorganization");
    let mut expected = ae_hyperchain::block::Pin {
        epoch: 1.into(),
        child_height: 3.into(),
        child_hash: node
            .db
            .view()
            .unwrap()
            .canonical_key(3)
            .unwrap()
            .unwrap()
            .0
            .to_vec(),
        parent_height: 8.into(),
    };
    assert_eq!(lookup(c, hash, control.deadline), Some(expected.clone()));
    let reorganization = control.command("reorg", None);
    assert_eq!(reorganization["before"]["top"]["height"], 9);
    assert_eq!(reorganization["requeued"]["top"]["height"], 10);
    assert_eq!(
        reorganization["requeued"]["lookup"]["body"]["block_height"],
        -1
    );
    assert_eq!(reorganization["requeued"]["account"]["nonce"], 0);
    assert_eq!(reorganization["old_inclusion_canonical"], false);
    expected.parent_height = (-1).into();
    assert_eq!(lookup(c, hash, control.deadline), Some(expected.clone()));
    assert_eq!(observation(node, "parent-reorganization"), before);
    Detached {
        before,
        expected,
        reorganization,
    }
}

impl Detached {
    pub(super) fn verify_pending(
        &self,
        node: &Node,
        c: &Conductor<Otp26>,
        control: &Control,
        hash: &str,
        reopened: &Value,
    ) {
        assert_eq!(reopened["snapshot"], self.reorganization["requeued"]);
        assert_eq!(
            lookup(c, hash, control.deadline),
            Some(self.expected.clone())
        );
        assert_eq!(observation(node, "parent-reorganization"), self.before);
    }

    pub(super) fn reinclude(
        self,
        node: &Node,
        c: &Conductor<Otp26>,
        control: &mut Control,
        hash: &str,
    ) -> Value {
        let Self {
            before,
            mut expected,
            reorganization,
        } = self;
        let reincluded = control.command("reinclude", None);
        assert_eq!(reincluded["before"], reorganization["requeued"]);
        assert_eq!(reincluded["included"]["top"]["height"], 10);
        assert_eq!(reincluded["closed"]["top"]["height"], 11);
        assert_eq!(reincluded["included"]["lookup"]["body"]["block_height"], 10);
        assert_eq!(reincluded["included"]["lookup"]["body"]["hash"], hash);
        assert_eq!(
            reincluded["included"]["account"],
            reorganization["before"]["account"]
        );
        assert_eq!(
            reincluded["closed"]["account"],
            reorganization["before"]["account"]
        );
        assert_eq!(reincluded["closed"]["members"], json!([]));
        expected.parent_height = 10.into();
        assert_eq!(lookup(c, hash, control.deadline), Some(expected));
        assert_eq!(observation(node, "parent-reorganization"), before);
        json!({"reorganization":reorganization,"reincluded":reincluded,
        "observed_parent_heights":[8,-1,10],"unchanged_child":before})
    }
}

fn check_parent(c: &Conductor<Otp26>, expected: &Value) {
    use ae_hyperchain::parent_connector::{Consensus, fetch::Query};
    for height in [6_u64, 11] {
        let Consensus::Block { block, .. } =
            c.connector().fetch(Query::Height(height.into())).unwrap()
        else {
            panic!("missing parent key at height {height}")
        };
        let key = &expected[height.to_string()];
        assert_eq!(key["height"], height);
        assert_eq!(block.height, height.into());
        let raw = hex::decode(key["hash"].as_str().unwrap()).unwrap();
        assert_eq!(
            block.hash,
            api::encode(ApiType::KeyBlockHash, &raw).as_bytes()
        );
    }
}

pub(super) fn after_finalization(
    mut node: Node,
    control: &mut Control,
    endpoint: &parent_pins::Node,
    drive: &mut Drive,
    custody: &[durable::Record],
    mut result: Value,
    scenario: Scenario,
) -> Value {
    let before = observation(&node, "third-reopen");
    assert_eq!(before, result["observations"][7]);
    let view = node.db.view().unwrap();
    let revision = view.status().revision;
    let journal = view.hyperchain_event(revision).unwrap().unwrap();
    let first = result["parent_transaction"].as_str().unwrap();
    let post = &result["finalization"]["next_pin"];
    let tx =
        SignedTransaction::<Spend>::decode(&hex::decode(post["wire"].as_str().unwrap()).unwrap())
            .unwrap();
    let second = api::encode(ApiType::TxHash, &tx.hash().0);
    let pin = ae_hyperchain::pin::decode_parent(tx.transaction().payload(), 4096).unwrap();
    let (minimum, maximum) =
        ae_hyperchain::block::pin_interval(&node.config.rules.consensus, &pin.epoch);
    assert_eq!((&minimum, &maximum), (&12.into(), &18.into()));
    let keys = [3, 6].map(|h| view.canonical_key(h).unwrap().unwrap().0.to_vec());
    drop(view);
    let verify_pins = |c: &Conductor<Otp26>, heights: [i64; 2], deadline: Instant| {
        for (i, hash) in [first, second.as_str()].into_iter().enumerate() {
            let epoch = i as u64 + 1;
            assert_eq!(
                lookup(c, hash, deadline),
                Some(ae_hyperchain::block::Pin {
                    epoch: epoch.into(),
                    child_height: (epoch * 3).into(),
                    child_hash: keys[i].clone(),
                    parent_height: heights[i].into(),
                })
            );
        }
    };
    // Key 6 used P6. P11 now has two confirmations but is only needed at key 9.
    let confirmed = control.command("confirm", None);
    assert_eq!(confirmed["snapshot"]["top"]["height"], 13);
    let mut owner = start_live(&node, endpoint);
    finalization::poll_top(owner.live());
    check_parent(owner.live(), &confirmed["entropy"]);
    let continue_to_nine = matches!(
        scenario,
        Scenario::ReplacementEntropy
            | Scenario::LiveElection
            | Scenario::LivePayout
            | Scenario::FourthPin
            | Scenario::FifthPin
            | Scenario::SixthPin
            | Scenario::SeventhPin
            | Scenario::EighthPin
    );
    let continuity = matches!(
        scenario,
        Scenario::LiveElection
            | Scenario::LivePayout
            | Scenario::FourthPin
            | Scenario::FifthPin
            | Scenario::SixthPin
            | Scenario::SeventhPin
            | Scenario::EighthPin
    )
    .then(|| second_pin::Continuity::capture(owner.live(), &journal, scenario));
    // Direct connector fetches do not populate the live cache. Pin the
    // same client across the fork and read its previously eligible key.
    let cache = owner.live().parent();
    let cached_eleven = |expected: &Value| {
        let got = cache.get_block(11.into(), 1000.into()).unwrap().unwrap();
        let raw = hex::decode(expected["11"]["hash"].as_str().unwrap()).unwrap();
        assert_eq!(
            got.hash,
            api::encode(ApiType::KeyBlockHash, &raw).as_bytes()
        );
    };
    if continue_to_nine {
        cached_eleven(&confirmed["entropy"]);
    }
    verify_pins(owner.live(), [8, -1], control.deadline);
    let fork = control.command("reorg-finalized", None);
    assert_eq!(fork["before"], confirmed["snapshot"]);
    assert_eq!(fork["requeued"]["top"]["height"], 14);
    assert_eq!(fork["requeued"]["account"]["nonce"], 0);
    assert_eq!(fork["old_inclusion_canonical"], false);
    assert_eq!(fork["entropy"]["6"], confirmed["entropy"]["6"]);
    assert_ne!(
        fork["entropy"]["11"]["hash"],
        confirmed["entropy"]["11"]["hash"]
    );
    finalization::poll_top(owner.live());
    if continue_to_nine {
        assert!(cache.same_runtime(&owner.live().parent()));
        cached_eleven(&fork["entropy"]);
    }
    drop(cache);
    check_parent(owner.live(), &fork["entropy"]);
    verify_pins(owner.live(), [-1, -1], control.deadline);
    assert_eq!(observation(&node, "third-reopen"), before);
    if continuity.is_none() {
        let weak = Arc::downgrade(&node.db);
        owner.join();
        node = node.reopen();
        assert!(weak.upgrade().is_none());
    }
    assert_eq!(observation(&node, "third-reopen"), before);
    assert_eq!(
        finalization::epoch_state(&node, 3, 7, 0),
        result["finalization"]["after"]
    );
    let pending = control.command("snapshot", None);
    assert_eq!(pending["snapshot"], fork["requeued"]);
    assert_eq!(
        pending["posted"],
        result["finalization"]["parent_after"]["posted"]
    );
    if continuity.is_none() {
        owner = start_live(&node, endpoint);
        finalization::poll_top(owner.live());
        check_parent(owner.live(), &fork["entropy"]);
    }
    verify_pins(owner.live(), [-1, -1], control.deadline);
    let included = control.command("reinclude-pins", None);
    assert_eq!(included["before"], fork["requeued"]);
    assert_eq!(included["included"]["top"]["height"], 14);
    assert_eq!(included["included"]["account"]["nonce"], 2);
    assert_eq!(included["included"]["members"], json!([]));
    assert_eq!(included["closed"]["top"]["height"], 15);
    assert_eq!(
        included["closed"]["account"],
        included["included"]["account"]
    );
    verify_pins(owner.live(), [14, 14], control.deadline);
    assert_eq!(observation(&node, "third-reopen"), before);
    // The new inclusion is late for pin 1 but timely for pin 2.
    finalization::poll_top(owner.live());
    drive.settle(&node, owner.live());
    assert_eq!(drive.key(&node, owner.live()), (7, false));
    let noted = records(&node);
    assert_eq!(noted.len(), 3);
    for record in custody {
        assert!(noted.contains(record));
        super::included(&node, record);
    }
    let note = noted
        .iter()
        .find(|r| r.intent.parent_hash == second.as_bytes())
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
    assert_eq!(
        node.db.view().unwrap().hyperchain_event(revision).unwrap(),
        Some(journal)
    );
    let parent_after = control.command("snapshot", None);
    assert_eq!(parent_after["posted"], pending["posted"]);
    assert_eq!(parent_after["snapshot"], included["closed"]);
    if continuity.is_none() {
        result["reopens"] = json!(4);
    }
    result["parent_reorganization"] = json!({"confirmed":confirmed,"reorganization":fork,
        "reincluded":included,"unchanged_child":before,
        "parent_after":parent_after,"second_transaction":second,
        "observed_parent_heights":[[8,-1,-1,14],[-1,-1,-1,14]]});
    let pending_stage = if continuity.is_some() {
        "pending_while_live"
    } else {
        "pending_after_reopen"
    };
    result["parent_reorganization"][pending_stage] = pending;
    if continue_to_nine {
        return second_pin::finish(
            node,
            control,
            endpoint,
            drive,
            custody,
            result,
            Some((owner, continuity)),
        );
    }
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
