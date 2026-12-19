use super::*;
use ae_hyperchain::{
    chain::RunEnv,
    eoe::{
        Host, Mode, State, VoteType,
        coordinator::{Coordinator, ServiceOutput},
        local_host::{self, LocalHost, SelectedTip},
    },
    parent_block::ParentBlock,
    producer,
    signing::Seal,
};
use ae_mempool::hc_votes;
use ae_trie::NodeReader;
use ae_vm_fate::{maps::MapOrder, value::ObjectPayload};

fn results_at<A: NodeReader + Clone, C: NodeReader + Clone>(
    service: &mut Coordinator<A, C>,
    order: &impl MapOrder,
    id: u64,
    trees: Arc<ae_state::Trees<A, C>>,
) -> core::VoteResults {
    service.request_finalize(id, trees, service.now()).unwrap();
    service.run(order, 128).unwrap();
    assert_eq!(service.pending_requests(), 0);
    let mut answer = None;
    while let Some(output) = service.pop_output() {
        match output {
            ServiceOutput::Publication(_) => (),
            ServiceOutput::Finalized { request, replies } => {
                assert_eq!(request, id);
                assert!(answer.replace(*replies).is_none());
            }
            other => panic!("unexpected EOE output {other:?}"),
        }
    }
    answer.expect("fork and length replies")
}

fn exercise(row: &J, profile: &str, commit: bool) {
    let mut node = Node::new(row["corpus_index"].as_u64().unwrap() as usize);
    Arc::make_mut(&mut node.config.profile).order = common::hyperchain::order(&DATA[profile]);
    let order = &node.config.profile.order;
    let owner =
        hyperchain::Owner::start(node.db.clone(), node.config.clone(), Parent::default()).unwrap();
    let blocks = node.blocks();
    for b in blocks.iter().take(4) {
        owner.insert(b, 1_000_000, Origin::Gossip).unwrap();
    }
    let cases = &row["parents"][1]["cases"];
    let spend = &cases[4];
    let lost = &cases[10];
    assert_eq!(spend["name"], "stale_fork");
    assert_eq!(lost["name"], "refresh_lost_fork");
    let leader = signer(13).public_key();
    assert_eq!(hex::encode(leader.0), spend["leader"]);
    let view = node.db.view().unwrap();
    let parent = view.status().tip.unwrap();
    assert_eq!(parent, hash(&spend["parent"]));
    let mut p = build::micro(
        &view,
        &node.config,
        build::Input {
            parent,
            now: spend["now"].as_i64().unwrap().into(),
            limits: Default::default(),
        },
        &mut owner.snapshot().unwrap().1,
        &mut Parent::default(),
    )
    .unwrap();
    let info = p
        .reader
        .epoch_info(&RunEnv::Hash(parent.0.to_vec()))
        .unwrap();
    assert_eq!(info.last, BigInt::from(3));
    let negotiation = producer::Negotiation {
        slot: info.last.clone(),
        info,
        hash: parent.0.to_vec(),
        leader: ObjectPayload::Bytes(leader.0.to_vec()),
    };
    let config = local_host::Config {
        network: node.config.profile.network.clone(),
        election_contract: node.config.profile.contracts.election,
        parent_epoch_length: 5.into(),
        parent_start_height: 1.into(),
        limits: Default::default(),
    };
    let tip = SelectedTip {
        trees: Some(p.candidate.trees().clone()),
        protocol: p.candidate.context().protocol,
        consensus: ae_protocol::ConsensusType::Pos,
    };
    // Only the leader votes automatically. The other validator's delivery
    // order and the virtual clock are controlled independently.
    let local = LocalHost::new(config.clone(), tip.clone(), [(leader, signer(13))].into());
    let voter = signer(14).public_key();
    let mut remote = LocalHost::new(config, tip, [(voter, signer(14))].into());
    let mut service = Coordinator::new(
        local,
        node.config.rules.consensus.child_block_time.clone(),
        Default::default(),
    );
    service
        .insert_parent(ParentBlock {
            hash: seed(1001).to_vec(),
            height: 1.into(),
            previous_hash: Some(seed(1000).to_vec()),
            time: 1_000.into(),
        })
        .unwrap();
    service.negotiate(negotiation.try_into().unwrap()).unwrap();
    service.run(order, 128).unwrap();
    let mut deliver = |service: &mut Coordinator<_, _>, mode: Mode, kind: VoteType| {
        let machine = service.machine(mode);
        let fields = machine
            .client()
            .proposal(machine.height().unwrap())
            .unwrap();
        let tx = remote
            .create_vote(
                voter,
                machine.epoch().unwrap(),
                &mode.type_number(kind),
                &fields,
                Default::default(),
            )
            .unwrap();
        service.admit(tx, hc_votes::Event::Received).unwrap();
        service.run(order, 128).unwrap();
    };
    for mode in [Mode::Fork, Mode::Length] {
        assert_eq!(service.machine(mode).state(), State::Vote);
        deliver(&mut service, mode, VoteType::Vote);
        assert_eq!(service.machine(mode).state(), State::Finalize);
    }
    deliver(&mut service, Mode::Length, VoteType::Commit);
    assert_eq!(service.machine(Mode::Length).state(), State::Complete);
    assert_eq!(service.next_deadline(), Some(4));
    service.advance(3).unwrap();
    let initial = results_at(&mut service, order, 1, p.candidate.trees().clone());
    assert!(matches!(
        &initial,
        [
            Reply::Finalized(Finalized::Signed(_)),
            Reply::Finalized(Finalized::Signed(_))
        ]
    ));
    assert_eq!(service.machine(Mode::Fork).state(), State::Finalize);
    let mut votes = core::Votes::new(&initial, 16 << 20).unwrap();
    let tx = ae_tx::SignedTransaction::decode(&bytes(&spend["transactions"][0])).unwrap();
    let old_nonce = p
        .candidate
        .trees()
        .accounts
        .lookup(leader)
        .unwrap()
        .unwrap()
        .nonce()
        .clone();
    p.candidate.update::<(), _, _>(&[tx], &p.reader).unwrap();
    observe(&p.candidate, leader, &spend["packed"]);
    assert_eq!(
        votes
            .apply::<(), _, _, _, _>(&mut p.candidate, &p.reader)
            .unwrap(),
        core::VoteProgress::Refresh
    );
    assert!(votes.needs_refresh());

    if commit {
        deliver(&mut service, Mode::Fork, VoteType::Commit);
        assert_eq!(service.next_deadline(), None);
    }
    service.advance(4).unwrap();
    service.run(order, 128).unwrap();
    for mode in [Mode::Fork, Mode::Length] {
        assert_eq!(service.machine(mode).state(), State::Complete);
    }
    assert_eq!(service.next_deadline(), None);
    let refreshed = results_at(&mut service, order, 2, p.candidate.trees().clone());
    if commit {
        assert!(matches!(
            &refreshed[0],
            Reply::Finalized(Finalized::Signed(_))
        ));
    } else {
        assert_eq!(refreshed[0], Reply::NoConsensus);
        assert_eq!(lost["refreshes"][0]["results"][0]["error"], "no_consensus");
    }
    assert!(matches!(
        &refreshed[1],
        Reply::Finalized(Finalized::Signed(_))
    ));
    votes.refresh(&refreshed).unwrap();
    for _ in 0..(if commit { 2 } else { 1 }) {
        assert_eq!(
            votes
                .apply::<(), _, _, _, _>(&mut p.candidate, &p.reader)
                .unwrap(),
            core::VoteProgress::Applied
        );
    }
    // aec_conductor retains the *initial* fork success across the retry.
    assert_eq!(votes.outcome(), lost["is_eoe"].as_bool());
    assert_eq!(votes.outcome(), Some(true));
    let micro = p.candidate.signed::<()>(&keys(), leader).unwrap();
    assert_eq!(micro.transactions.len(), if commit { 3 } else { 2 });
    for (i, tx) in micro.transactions.iter().enumerate() {
        assert_eq!(
            tx.transaction().view().nonce(),
            old_nonce.add(&(i as u64 + 1).into())
        );
    }
    let micro = Block::Micro(micro);
    let hash = micro.hash().unwrap();
    owner.insert(&micro, 1_000_000, Origin::Created).unwrap();
    let selected = node.db.view().unwrap();
    let before = selected.status();
    assert_eq!(before.tip, Some(hash));
    let reader = node
        .config
        .reader(selected.clone(), node.config.profile.clone())
        .unwrap();
    let finalized = reader
        .finalize_info(&RunEnv::Hash(hash.0.to_vec()))
        .unwrap()
        .unwrap();
    assert_eq!(
        finalized.epoch_length,
        Some(ae_vm_fate::value::Value::Integer(3.into()))
    );
    assert_eq!(finalized.fork, commit.then(|| parent.0.to_vec()));
    assert_eq!(finalized.producer, ObjectPayload::Bytes(leader.0.to_vec()));

    let Block::Key(template) = &blocks[5] else {
        panic!("expected boundary key")
    };
    let prepared = build::key(
        &selected,
        &node.config,
        build::KeyInput {
            parent: hash,
            production: core::KeyInput {
                miner: leader,
                beneficiary: leader,
                hole: false,
                end_of_epoch: votes.outcome().unwrap(),
                time: template.time,
                release_info: 0,
            },
        },
        &mut owner.snapshot().unwrap().1,
        &mut Parent::default(),
    )
    .unwrap();
    let mut key = prepared.candidate.finish::<()>(template.time).unwrap();
    assert_eq!(key.common.previous_hash, hash.0);
    assert_eq!(key.common.previous_key_hash, parent.0);
    assert_eq!(key.common.height, u64::from(key.target));
    let Seal::Found(seal) = keys().seal(&key).unwrap() else {
        panic!("expected seal")
    };
    key.seal = seal;
    let block = Block::Key(key);
    let boundary = block.hash().unwrap();
    let result = owner.insert(&block, 1_000_000, Origin::Created);
    let after = node.db.view().unwrap();
    if commit {
        result.unwrap();
        assert_eq!(after.status().tip, Some(boundary));
        assert_eq!(after.canonical_key(3).unwrap(), Some(boundary));
    } else {
        let Err(hyperchain::Error::Prepare(reason)) = result else {
            panic!("expected validation failure")
        };
        assert!(
            matches!(*reason,hyperchain::PrepareError::Execution(ref e) if matches!(**e,ae_chain::hyperchain::Error::InvalidEndOfEpoch))
        );
        assert_eq!(after.status(), before);
        assert!(after.block(boundary).unwrap().is_none());
        assert_eq!(after.canonical_key(3).unwrap(), None);
    }
    assert_eq!(after.require_block(hash).unwrap(), micro);
    after.verify_tip().unwrap();
}

#[test]
fn missing_fork_commit_during_nonce_refresh_rejects_the_key_after_the_microblock() {
    for profile in ["profile", "repeat_profile"] {
        exercise(&DATA["rows"][0], profile, false);
    }
}

#[test]
fn fork_commit_before_the_deadline_preserves_both_votes_and_admits_the_key() {
    for profile in ["profile", "repeat_profile"] {
        exercise(&DATA["rows"][0], profile, true);
    }
}
