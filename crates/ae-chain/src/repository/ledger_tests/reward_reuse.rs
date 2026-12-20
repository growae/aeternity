use super::*;
use ae_codec::headers::CommonHeader;
use ae_consensus::on_demand;
use ae_execution::contracts::aevm;
use ae_protocol::{Activation, Protocol};
use ae_state::{accounts::Account, genesis::CONTRIBUTORS_MESSAGES_HASH};
use ae_types::AccountPublicKey;

const DELAY: u8 = 3;
const SUBSIDY: u64 = 1_000_000_000_000_000_000;

fn header(parent: Hash256, branch: u8, height: u8) -> KeyHeader {
    // With no fees the first two Roma subsidies each pay one AE to a
    // different closing beneficiary. Derive the expected root independently.
    let mut accounts = Accounts::new(MemoryStore::default());
    for paid in 1..=height.saturating_sub(DELAY) {
        let owner = AccountPublicKey([branch + paid; 32]);
        accounts
            .enter(&Account::new(owner, SUBSIDY.into()))
            .unwrap();
    }
    let roots = StateRoots {
        accounts: accounts.root_hash(),
        ..Default::default()
    };
    let mut k = KeyHeader {
        common: CommonHeader {
            version: 1,
            height: height.into(),
            previous_hash: parent.0,
            previous_key_hash: parent.0,
            state_hash: roots.hash().0,
        },
        miner: [branch; 32],
        beneficiary: [branch + height; 32],
        target: on_demand::TAG,
        seal: [0; 42],
        nonce: 0,
        time: u64::from(height) * 1000,
        info: None,
        hole: false,
        end_of_epoch: false,
    };
    if height == 0 {
        k.common.previous_hash = CONTRIBUTORS_MESSAGES_HASH;
    } else {
        on_demand::seal(&mut k);
    }
    k
}

fn vm(network: &NetworkProfile) -> aevm::Config {
    aevm::Config {
        control: None,
        environment: aevm::Environment {
            genesis_height: 0,
            key_hash: [0; 32],
            history: Arc::default(),
            beneficiary: AccountPublicKey::ZERO,
            difficulty: 0.into(),
            timestamp_ms: 0.into(),
            block_gas_limit: 6_000_000.into(),
            auth_tx_hash: None,
        },
        network_id: Arc::from(network.network_id()),
        event_context: ae_execution::aevm_chain::EventContext::None,
        float_profile: ae_vm_aevm::gas::FloatProfile::Otp26Word64,
        store_order: ae_vm_aevm::store::OrderProfile::Otp26Word64Jenkins,
    }
}

fn branches(
    network: &NetworkProfile,
) -> (Memory, key_execution::Rules, Vec<Hash256>, Vec<Hash256>) {
    let first = header(Hash256::ZERO, 0, 0);
    let genesis = Header::Key(first.clone()).hash().unwrap();
    let id = Identity::for_algorithm(
        network,
        genesis,
        Hash256::ZERO,
        ConsensusAlgorithm::OnDemand,
    );
    let mut db = Memory::default();
    let kv = Arc::make_mut(&mut db.kv);
    kv.insert(IDENTITY.to_vec(), id.encode());
    kv.insert(STATUS.to_vec(), Status::default().encode());
    let view = View::load(db.clone()).unwrap();
    let empty = Trees::from_roots_lazy(&StateRoots::default(), None, None, MemoryStore::default());
    let init = bootstrap(&view, network, &first, &empty, Limits::default()).unwrap();
    db.apply(init.writes().clone());

    let mut rules = context_rules(genesis, 10_000);
    rules.reward_delay = DELAY.into();
    let plain = transactions::Config::primitives(network);
    let mut extend = |branch, end| {
        let mut path = vec![genesis];
        for height in 1..=end {
            let b = Block::Key(header(*path.last().unwrap(), branch, height));
            let view = View::load(db.clone()).unwrap();
            let plan = prepare(&view, &b, &plain, &rules, Limits::default()).unwrap();
            db.apply(plan.writes().clone());
            path.push(b.hash().unwrap());
        }
        path
    };
    let selected = extend(10, 5);
    let side = extend(20, 4);
    (db, rules, selected, side)
}

#[test]
fn vm_reward_reads_follow_the_candidate_branch_once_per_preparation() {
    let network = NetworkProfile::custom(
        b"ae_reward_reuse".to_vec(),
        vec![Activation {
            height: 0,
            protocol: Protocol::Roma,
        }],
    )
    .unwrap();
    let (mut db, rules, selected, side) = branches(&network);
    let plain = transactions::Config::primitives(&network);
    let candidate = Block::Key(header(side[4], 20, 5));
    let view = View::load(db.clone()).unwrap();
    let expected = prepare(&view, &candidate, &plain, &rules, Limits::default()).unwrap();
    assert_eq!(expected.change().new_tip, selected[5]);

    let machine = vm(&network);
    let mut config = transactions::Config::primitives(&network);
    config.aevm = Some(&machine);
    let attempt = |db: &Memory| {
        let view = View::load(db.clone()).unwrap();
        prepare(&view, &candidate, &config, &rules, Limits::default())
    };
    // Each call rebuilds history, even with the same source ID and revision.
    // Height four also serves as the immediate parent and has other readers.
    let checked = || {
        let trace = ReadTrace::default();
        let mut observed = db.clone();
        observed.reads = Some(trace.clone());
        let actual = attempt(&observed).unwrap();
        assert_eq!(actual.writes(), expected.writes());
        let reads = trace.lock().unwrap();
        let count = |k: Vec<u8>| reads.iter().filter(|r| **r == k).count();
        for height in 1..=3 {
            assert_eq!(count(key(BLOCKS, side[height].0)), 1);
            assert_eq!(count(key(BLOCKS, selected[height].0)), 1);
            assert_eq!(count(key(RECORDS, side[height].0)), 1);
            assert_eq!(count(key(RECORDS, selected[height].0)), 0);
        }
        actual
    };
    checked();
    let update = checked();
    for table in [BLOCKS, RECORDS] {
        let mut missing = db.clone();
        Arc::make_mut(&mut missing.kv).remove(&key(table, side[2].0));
        assert!(matches!(
            attempt(&missing),
            Err(InsertError::Repository(Error::Missing(h))) if h == side[2]
        ));
    }
    let mut swapped = db.clone();
    let other = db.kv[&key(BLOCKS, selected[2].0)].clone();
    Arc::make_mut(&mut swapped.kv).insert(key(BLOCKS, side[2].0), other);
    assert!(matches!(
        attempt(&swapped),
        Err(InsertError::Repository(Error::Corrupt("block identity")))
    ));

    db.apply(update.writes().clone());
    let stored = View::load(db).unwrap();
    let trees = stored
        .trees(candidate.hash().unwrap(), Default::default())
        .unwrap();
    for h in [1, 2] {
        let account = trees
            .accounts
            .lookup(AccountPublicKey([20 + h; 32]))
            .unwrap();
        assert_eq!(account.unwrap().balance(), &Unsigned::from(SUBSIDY));
        assert!(
            trees
                .accounts
                .lookup(AccountPublicKey([10 + h; 32]))
                .unwrap()
                .is_none()
        );
    }
}
