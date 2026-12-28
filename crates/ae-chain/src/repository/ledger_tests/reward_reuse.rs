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
    // The immediate parent also supplies the first reward record.
    let checked = || {
        let trace = ReadTrace::default();
        let mut observed = db.clone();
        observed.reads = Some(trace.clone());
        let actual = attempt(&observed).unwrap();
        assert_eq!(actual.writes(), expected.writes());
        let reads = trace.lock().unwrap();
        let count = |k: Vec<u8>| reads.iter().filter(|r| **r == k).count();
        assert_eq!(count(key(RECORDS, side[4].0)), 1);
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

#[test]
fn selected_micro_body_is_checked_once_per_preparation() {
    let network = NetworkProfile::custom(
        b"ae_tip_reuse".to_vec(),
        vec![Activation {
            height: 0,
            protocol: Protocol::Roma,
        }],
    )
    .unwrap();
    let (mut db, rules, selected, side) = branches(&network);
    let plain = transactions::Config::primitives(&network);
    let machine = vm(&network);
    let mut config = transactions::Config::primitives(&network);
    config.aevm = Some(&machine);

    // Seed a stored two-transaction body using distinct original records.
    // Only its empty child and a competing key enter the admission path.
    let source = View::load(rollback_tests::chain_before_rollback()).unwrap();
    let Block::Micro(mut parent) = source.require_block(source.status().tip.unwrap()).unwrap()
    else {
        panic!()
    };
    let k = require_key(&source, Hash256(parent.header.common.previous_key_hash)).unwrap();
    let Block::Micro(older) = source
        .require_block(Hash256(k.common.previous_hash))
        .unwrap()
    else {
        panic!()
    };
    parent.transactions.extend(older.transactions);
    let transactions: Vec<_> = parent.transactions.iter().map(|tx| tx.encode()).collect();
    let ids: Vec<_> = parent.transactions.iter().map(|tx| tx.hash()).collect();
    assert_eq!(ids.len(), 2);
    assert_ne!(ids[0], ids[1]);
    let view = View::load(db.clone()).unwrap();
    let record = view.require_record(selected[5]).unwrap();
    parent.header.common = CommonHeader {
        version: 1,
        height: 5,
        previous_hash: selected[5].0,
        previous_key_hash: selected[5].0,
        state_hash: record.roots.state.hash().0,
    };
    parent.header.time = 5_001;
    parent.header.transactions_hash =
        ae_trie::transaction_root(transactions.iter().map(Vec::as_slice))
            .unwrap()
            .0;
    let mut child = parent.clone();
    let stored = Block::Micro(parent);
    let tip = stored.hash().unwrap();
    let mut writes = Writes::new();
    store_block(&mut writes, &stored, &record, &ReadConfig::default()).unwrap();
    put(&mut writes, key(CANONICAL, tip.0), vec![]);
    let mut status = view.status();
    status.tip = Some(tip);
    put(&mut writes, STATUS.to_vec(), status.encode());
    db.apply(writes);

    child.header.common.previous_hash = tip.0;
    child.header.time += 3000;
    child.transactions.clear();
    child.header.transactions_hash = Hash256::ZERO.0;
    let next = Block::Micro(child);
    let fork = Block::Key(header(side[4], 20, 5));
    let mut closing = header(tip, 10, 6);
    closing.common.previous_key_hash = selected[5].0;
    on_demand::seal(&mut closing);
    let closing = Block::Key(closing);
    for legacy in [false, true] {
        if legacy {
            Arc::make_mut(&mut db.kv).insert(key(BLOCKS, tip.0), stored.encode().unwrap());
        }
        let trace = ReadTrace::default();
        db.reads = Some(trace.clone());
        let view = View::load(db.clone()).unwrap();
        for (candidate, expected_tip) in [(&next, next.hash().unwrap()), (&fork, tip)] {
            let attempt = |cfg| {
                trace.lock().unwrap().clear();
                let plan = prepare(&view, candidate, cfg, &rules, Limits::default()).unwrap();
                assert_eq!(plan.change().new_tip, expected_tip);
                let reads = trace.lock().unwrap();
                if matches!(candidate, Block::Micro(_)) {
                    // The checked tip and its key are still required, but
                    // no VM can observe earlier generations in an empty child.
                    for h in &selected[..5] {
                        assert!(!reads.contains(&key(BLOCKS, h.0)));
                    }
                }
                let parent_record = key(RECORDS, candidate.header().common().previous_hash);
                assert_eq!(reads.iter().filter(|r| **r == parent_record).count(), 1);
                for tx in &ids {
                    let k = key(TRANSACTIONS, tx.0);
                    assert_eq!(reads.iter().filter(|r| **r == k).count(), 1);
                }
                plan
            };
            let expected = attempt(&plain);
            for _ in 0..2 {
                let actual = attempt(&config);
                assert_eq!(actual.writes(), expected.writes());
                assert_eq!(actual.events(), expected.events());
            }
        }
        // A key after a micro has two distinct inputs. Its immediate
        // parent supplies the state and its key ancestor starts the
        // reward walk. Losing just that ancestor's record must still fail.
        let mut missing_key = db.clone();
        Arc::make_mut(&mut missing_key.kv)
            .remove(&key(RECORDS, selected[5].0))
            .unwrap();
        let missing_key = View::load(missing_key).unwrap();
        assert!(missing_key.require_header(selected[5]).is_ok());
        assert!(missing_key.require_record(tip).is_ok());
        for cfg in [&plain, &config] {
            trace.lock().unwrap().clear();
            let plan = prepare(&view, &closing, cfg, &rules, Limits::default()).unwrap();
            assert_eq!(plan.change().new_tip, closing.hash().unwrap());
            for hash in [tip, selected[5]] {
                let k = key(RECORDS, hash.0);
                assert_eq!(trace.lock().unwrap().iter().filter(|r| **r == k).count(), 1);
            }
            assert!(matches!(
                prepare(&missing_key,&closing,cfg,&rules,Limits::default()),
                Err(InsertError::Repository(Error::Missing(h))) if h==selected[5]
            ));
        }
        // Even with the same tip and revision, verify the new snapshot's
        // state record against the block before opening its trie roots.
        let mut changed = db.clone();
        let mut wrong = view.require_record(tip).unwrap();
        wrong.roots.state.accounts = Some(Hash256([91; 32]));
        Arc::make_mut(&mut changed.kv).insert(key(RECORDS, tip.0), wrong.encode());
        let changed = View::load(changed).unwrap();
        assert!(matches!(
            prepare(&changed, &next, &config, &rules, Limits::default()),
            Err(InsertError::Repository(Error::Corrupt("state binding")))
        ));

        // Same selected hash, source ID and revision, different snapshot.
        // The full body must still be checked before parent state is read.
        let mut broken = db.clone();
        let kv = Arc::make_mut(&mut broken.kv);
        kv.remove(&key(TRANSACTIONS, ids[1].0));
        kv.remove(&key(RECORDS, tip.0));
        let missing = View::load(broken).unwrap();
        assert!(missing.require_header(tip).is_ok());
        for candidate in [&next, &fork] {
            assert!(matches!(
                prepare(&missing, candidate, &config, &rules, Limits::default()),
                Err(InsertError::Repository(Error::Corrupt(
                    "missing transaction"
                )))
            ));
        }
    }
}

#[test]
fn only_direct_primitive_microblocks_omit_the_vm_window() {
    use ae_tx::{
        ContractOperation, ContractTransaction, GaMeta, NameOperation, NameTransaction,
        OracleOperation, OracleTransaction, SignedTransaction, Spend, Transaction, TransactionLeaf,
        Wrapper,
    };
    use ae_types::{Id, IdTag};

    let network = NetworkProfile::custom(
        b"ae_micro_history".to_vec(),
        vec![Activation {
            height: 0,
            protocol: Protocol::Roma,
        }],
    )
    .unwrap();
    let (mut db, _, selected, side) = branches(&network);
    let reads = ReadTrace::default();
    db.reads = Some(reads.clone());
    let view = View::load(db).unwrap();
    let machine = vm(&network);
    let mut config = transactions::Config::primitives(&network);
    config.aevm = Some(&machine);

    let source = View::load(rollback_tests::chain_before_rollback()).unwrap();
    let Block::Micro(micro) = source.require_block(source.status().tip.unwrap()).unwrap() else {
        panic!()
    };
    let load = |path: &[Hash256], txs: &[Transaction], limit| {
        let mut body = micro.clone();
        let parent = *path.last().unwrap();
        let branch = require_key(&view, parent).unwrap();
        body.header.common.height = branch.common.height;
        body.header.common.previous_hash = parent.0;
        body.header.common.previous_key_hash = parent.0;
        body.transactions = txs
            .iter()
            .cloned()
            .map(|tx| SignedTransaction::new(tx, vec![]))
            .collect();
        reads.lock().unwrap().clear();
        RewardHistory::for_execution(&view, &Block::Micro(body), &branch, &config, 3, limit)
            .map(|(window, _)| window)
    };
    let owner = AccountPublicKey([9; 32]);
    let account = Id::new(IdTag::Account, owner.0);
    let txs = [
        Transaction::new(TransactionLeaf::Spend(Spend::new(owner, account).unwrap())),
        Transaction::new(TransactionLeaf::Name(
            NameTransaction::new(owner, NameOperation::Revoke { name: [11; 32] }).unwrap(),
        )),
        Transaction::new(TransactionLeaf::Oracle(
            OracleTransaction::new(owner, OracleOperation::Extend { delta: 10.into() }).unwrap(),
        )),
    ];
    for n in 0..=txs.len() {
        let window = load(&selected, &txs[..n], 6).unwrap();
        assert!(window.headers.is_empty() && window.selected.is_empty());
        assert!(reads.lock().unwrap().is_empty());
    }

    assert!(matches!(
        load(&selected, &txs, 5),
        Err(Error::ResourceLimit)
    ));

    let contract = Transaction::new(TransactionLeaf::Contract(
        ContractTransaction::new(
            account,
            ContractOperation::Call {
                contract: Id::new(IdTag::Contract, [3; 32]),
                abi_version: 1.into(),
                call_data: vec![],
            },
        )
        .unwrap(),
    ));
    let wrapped = txs[0].clone().wrap(
        Wrapper::GaMeta(GaMeta {
            account: owner,
            auth_data: vec![],
            abi_version: 1.into(),
            fee: 1.into(),
            gas: 10.into(),
            gas_price: 1.into(),
            ttl: Some(0.into()),
        }),
        vec![],
    );
    for extra in [contract, wrapped] {
        let mut mixed = txs.to_vec();
        mixed.push(extra);
        assert!(matches!(
            load(&selected, &mixed, 5),
            Err(Error::ResourceLimit)
        ));
        let window = load(&selected, &mixed, 6).unwrap();
        assert_eq!(window.headers.len(), 6);
        assert_eq!(window.selected[&4], selected[4].0);
    }

    let fork = load(&side, &txs, 20).unwrap();
    assert_eq!(fork.selected[&3], selected[3].0);
    assert_eq!(fork.headers[&side[4].0].previous_key, side[3].0);
}

#[test]
fn ordinary_selected_keys_only_load_history_for_rewards() {
    let network = NetworkProfile::custom(
        b"ae_key_history".to_vec(),
        vec![Activation {
            height: 0,
            protocol: Protocol::Roma,
        }],
    )
    .unwrap();
    let (mut db, rules, selected, side) = branches(&network);
    let reads = ReadTrace::default();
    db.reads = Some(reads.clone());
    let view = View::load(db.clone()).unwrap();
    let machine = vm(&network);
    let plain = transactions::Config::primitives(&network);
    let mut config = transactions::Config::primitives(&network);
    config.aevm = Some(&machine);

    let next = header(selected[5], 10, 6);
    let candidate = Block::Key(next.clone());
    let attempt = |cfg| {
        reads.lock().unwrap().clear();
        let plan = prepare(&view, &candidate, cfg, &rules, Limits::default()).unwrap();
        let trace = reads.lock().unwrap().clone();
        (plan, trace)
    };
    let (expected, plain_reads) = attempt(&plain);
    let (actual, vm_reads) = attempt(&config);
    assert_eq!(actual.writes(), expected.writes());
    assert_eq!(actual.events(), expected.events());
    assert_eq!(actual.change().new_tip, candidate.hash().unwrap());
    assert_eq!(vm_reads.len(), plain_reads.len());
    assert_eq!(vm_reads, plain_reads);

    // The record holding the matured generation's fees is still mandatory.
    let mut missing = db.clone();
    Arc::make_mut(&mut missing.kv)
        .remove(&key(RECORDS, selected[3].0))
        .unwrap();
    let missing = View::load(missing).unwrap();
    assert!(matches!(
        prepare(&missing, &candidate, &config, &rules, Limits::default()),
        Err(InsertError::Repository(Error::Missing(h))) if h == selected[3]
    ));

    let window = |k: KeyHeader, limit: usize, checked: bool| {
        let mut input = crate::repository::history::TipView::from(&view);
        if checked {
            input.tip_header().unwrap();
        }
        let branch = require_key(&view, Hash256(k.common.previous_key_hash)).unwrap();
        RewardHistory::for_execution(input, &Block::Key(k), &branch, &config, 3, limit)
            .map(|(vm, _)| vm)
    };
    let empty = window(next.clone(), 7, true).unwrap();
    assert!(empty.headers.is_empty() && empty.selected.is_empty());
    assert!(matches!(
        window(next.clone(), 6, true),
        Err(Error::ResourceLimit)
    ));
    // Unchecked (repair), fork and migration paths retain VM history.
    let retained = |k, checked| {
        let vm = window(k, 32, checked).unwrap();
        assert!(vm.headers.contains_key(&selected[0].0));
        assert_eq!(vm.selected[&3], selected[3].0);
    };
    retained(next.clone(), false);
    retained(header(side[4], 20, 5), true);
    let mut activation = next;
    activation.common.version = 2;
    retained(activation, true);
}
