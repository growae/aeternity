use super::*;
use ae_chain::{
    execution::{Parent, PreviousGeneration},
    key::candidate,
    rewards,
};
use ae_types::AccountPublicKey;

fn setup(directory: &Temp) -> (Database, NetworkProfile, ae_chain::key::Rules, Hash256) {
    let network = NetworkProfile::custom(
        b"repair-on-demand-reward".to_vec(),
        NetworkProfile::uat().activations().to_vec(),
    )
    .unwrap();
    let trees: Trees = Trees {
        accounts: Default::default(),
        contracts: Default::default(),
        calls: Default::default(),
        channels: Default::default(),
        names: Default::default(),
        oracles: Default::default(),
    };
    let Header::Key(mut genesis) = genesis::header(Network::Uat).unwrap() else {
        panic!()
    };
    genesis.target = ae_consensus::on_demand::TAG;
    genesis.common.state_hash = trees.roots().hash().0;
    let hash = Header::Key(genesis.clone()).hash().unwrap();
    let id = Identity::for_algorithm(
        &network,
        hash,
        blake2b_256(b"repair-reward-history"),
        ae_protocol::ConsensusAlgorithm::OnDemand,
    );
    let db = Database::open(&directory.0, id).unwrap();
    db.commit(
        ledger::bootstrap(
            &db.view().unwrap(),
            &network,
            &genesis,
            &trees,
            Default::default(),
        )
        .unwrap(),
    )
    .unwrap();
    let mut rules = rules();
    rules.genesis_hash = hash;
    rules.reward_delay = 2;
    let mut history = rewards::History::new();
    let mut target = hash;
    for height in 1..=3 {
        let view = db.view().unwrap();
        let previous = view.require_header(target).unwrap();
        let Header::Key(key) = &previous else {
            panic!()
        };
        let record = view.require_record(target).unwrap();
        history.insert(
            target,
            rewards::Record {
                header: key.clone(),
                fees: Some(record.fees),
                reported_fraud: Some(record.fraud),
            },
        );
        let state = view.trees(target, Default::default()).unwrap();
        let parent = Parent {
            headers: ae_consensus::headers::Context {
                previous: &previous,
                previous_key: key,
                recent_keys: &[],
            },
            previous_generation: PreviousGeneration::Missing,
            fees: 0.into(),
            reported_fraud: false,
        };
        let config = transactions::Config::primitives(&network);
        let time = genesis.time + height * 1000;
        let candidate = candidate::Candidate::prepare_on_demand(
            &state,
            &parent,
            &history,
            &config,
            &rules,
            candidate::Input {
                miner: AccountPublicKey([71; 32]),
                beneficiary: AccountPublicKey([72; 32]),
                calculation_time: time,
                release_info: 0,
            },
        )
        .unwrap();
        let mut header = candidate
            .finish(
                time,
                ae_consensus::target::Target(ae_consensus::on_demand::TAG),
                &[],
            )
            .unwrap();
        ae_consensus::on_demand::seal(&mut header);
        let block = Block::Key(header);
        target = block.hash().unwrap();
        let update = ledger::prepare(&view, &block, &config, &rules, Default::default()).unwrap();
        drop(view);
        db.commit(update).unwrap();
    }
    (db, network, rules, target)
}

#[test]
fn persisted_selected_reward_key_root_and_descriptor_repair_reopens_normally() {
    for damage in 0..3 {
        let directory = Temp::new();
        let (db, network, rules, target) = setup(&directory);
        let view = db.view().unwrap();
        let id = view.identity().clone();
        let status = view.status();
        assert_eq!(status.tip, Some(target));
        assert_eq!(view.require_header(target).unwrap().common().height, 3);
        let record = view.require_record(target).unwrap();
        let root = record.roots.state.accounts.unwrap();
        let parent = Hash256(view.require_header(target).unwrap().common().previous_hash);
        assert!(!nodes(&db, parent).contains_key(&root));
        let baseline = all(&db);
        match damage {
            0 => db.db.delete(repo::key(repo::NODES, root.0)).unwrap(),
            1 => db
                .db
                .put(repo::key(repo::NODES, root.0), b"broken reward root")
                .unwrap(),
            _ => {
                let mut broken = record;
                broken.roots.state.accounts = Some(Hash256([73; 32]));
                db.db
                    .put(repo::key(repo::RECORDS, target.0), broken.encode())
                    .unwrap();
            }
        }
        drop(view);
        drop(db);
        assert!(Database::open(&directory.0, id.clone()).is_err());
        let mut owner = Maintenance::open(&directory.0, id.clone(), Default::default()).unwrap();
        let plan = repair::prepare(
            &owner.view().unwrap(),
            target,
            &transactions::Config::primitives(&network),
            &rules,
            Default::default(),
        )
        .unwrap();
        let receipt = owner.commit_repair(plan).unwrap();
        assert_eq!(receipt.status, status);
        assert_eq!(all(&owner.database), baseline);
        owner
            .finish(Default::default(), Default::default())
            .unwrap();
        let normal = Database::open(&directory.0, id).unwrap();
        assert_eq!(all(&normal), baseline);
    }
}
