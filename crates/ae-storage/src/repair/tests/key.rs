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
fn key_reward_state_repair_restores_nodes_at_retention_floor_with_parent_below_floor() {
    for corrupt in [false, true] {
        let directory = Temp::new();
        let (mut db, network, rules, target) = setup(&directory);
        let header = db.view().unwrap().require_header(target).unwrap();
        assert_eq!(header.common().height, 3);
        let parent = Hash256(header.common().previous_hash);
        let parent_nodes: BTreeSet<_> = nodes(&db, parent).into_keys().collect();
        let target_nodes = nodes(&db, target);
        let (hash, bytes) = target_nodes
            .iter()
            .find(|(hash, _)| !parent_nodes.contains(*hash))
            .unwrap();
        assert!(db.begin_gc(Default::default()).unwrap());
        assert!(matches!(
            repair::prepare(
                &db.view().unwrap(),
                target,
                &transactions::Config::primitives(&network),
                &rules,
                Default::default(),
            ),
            Err(repair::Failure::Repository(Error::GcActive))
        ));
        db.cancel_gc().unwrap();
        assert!(matches!(
            db.view().unwrap().trees(parent, Default::default()),
            Err(Error::Pruned {
                height: 2,
                floor: 3
            })
        ));
        let baseline = all(&db);
        if corrupt {
            db.db
                .put(repo::key(repo::NODES, hash.0), b"bad reward node")
                .unwrap();
        } else {
            db.db.delete(repo::key(repo::NODES, hash.0)).unwrap();
        }
        let plan = repair::prepare(
            &db.view().unwrap(),
            target,
            &transactions::Config::primitives(&network),
            &rules,
            Default::default(),
        )
        .unwrap();
        db.commit_repair(plan).unwrap();
        assert_eq!(
            db.db.get(repo::key(repo::NODES, hash.0)).unwrap().as_ref(),
            Some(bytes)
        );
        assert_eq!(all(&db), baseline);
        assert_eq!(nodes(&db, target), target_nodes);
        let id = db.view().unwrap().identity().clone();
        drop(db);
        let reopened = Database::open(&directory.0, id).unwrap();
        assert_eq!(all(&reopened), baseline);
        assert_eq!(nodes(&reopened, target), target_nodes);
    }
}
