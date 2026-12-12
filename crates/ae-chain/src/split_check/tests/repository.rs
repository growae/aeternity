use super::*;
use crate::{
    block::Block,
    repository::{Identity, Record, Roots, Status},
};
use ae_codec::headers::{CommonHeader, KeyHeader};
use ae_protocol::NetworkProfile;
use ae_state::{
    StateRoots,
    accounts::{Account, Accounts},
};
use ae_trie::{MemoryStore, NodeReader};
use ae_types::AccountPublicKey;
use std::{
    cell::{Cell, RefCell},
    rc::Rc,
    sync::Arc,
};

#[derive(Clone, Default)]
struct Memory {
    data: Arc<BTreeMap<Vec<u8>, Vec<u8>>>,
    trace: Rc<RefCell<Vec<Vec<u8>>>>,
    copied: Rc<Cell<usize>>,
    fault: Option<Vec<u8>>,
}
impl Memory {
    fn put(&mut self, key: Vec<u8>, value: Vec<u8>) {
        Arc::make_mut(&mut self.data).insert(key, value);
    }
    fn nodes(&mut self, store: &MemoryStore) {
        for (hash, bytes) in store.nodes() {
            self.put(repo::key(repo::NODES, hash.0), bytes.clone());
        }
    }
}
impl NodeReader for Memory {
    fn node(&self, _: &Hash256) -> Result<Option<Vec<u8>>, ae_trie::Error> {
        panic!("unmetered node read")
    }
}
impl Read for Memory {
    fn source_id(&self) -> u64 {
        1
    }
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, repo::Error> {
        self.get_bounded(key, usize::MAX)
    }
    fn get_bounded(&self, key: &[u8], cap: usize) -> Result<Option<Vec<u8>>, repo::Error> {
        self.trace.borrow_mut().push(key.to_vec());
        if self.fault.as_deref() == Some(key) {
            return Err(repo::Error::Backend("controlled read refusal".into()));
        }
        self.data
            .get(key)
            .map(|value| {
                if value.len() > cap {
                    return Err(repo::Error::ResourceLimit);
                }
                self.copied.set(self.copied.get() + value.len());
                Ok(value.clone())
            })
            .transpose()
    }
    fn prefix(&self, _: &[u8], _: usize) -> Result<repo::Entries, repo::Error> {
        panic!("scan")
    }
    fn range(&self, _: &[u8], _: &[u8], _: usize) -> Result<repo::Entries, repo::Error> {
        panic!("scan")
    }
    fn visit_range(
        &self,
        _: &[u8],
        _: &[u8],
        _: usize,
        _: &mut repo::Visitor<'_>,
    ) -> Result<(), repo::Error> {
        panic!("scan")
    }
}
fn key(
    db: &mut Memory,
    height: u64,
    previous: Hash256,
    balance: u64,
    fee: u64,
    contracts: Option<Hash256>,
) -> Hash256 {
    let mut accounts = Accounts::default();
    accounts
        .enter(&Account::new(AccountPublicKey([7; 32]), balance.into()))
        .unwrap();
    db.nodes(accounts.tree().store());
    let record = Record {
        roots: Roots {
            state: StateRoots {
                accounts: accounts.root_hash(),
                contracts,
                ..Default::default()
            },
            names: None,
            oracles: None,
        },
        difficulty: 1.into(),
        fees: fee.into(),
        fraud: false,
        fork: hash(0),
    };
    let block = Block::Key(KeyHeader {
        common: CommonHeader {
            version: 3,
            height,
            previous_hash: previous.0,
            previous_key_hash: previous.0,
            state_hash: record.roots.state.hash().0,
        },
        miner: [0; 32],
        beneficiary: [0; 32],
        target: 0x2100ffff,
        seal: [0; 42],
        nonce: 0,
        time: height,
        info: None,
        hole: false,
        end_of_epoch: false,
    });
    let hash = block.hash().unwrap();
    db.put(repo::key(repo::BLOCKS, hash.0), block.encode().unwrap());
    db.put(repo::key(repo::RECORDS, hash.0), record.encode());
    hash
}
fn fixture(contracts: Option<Hash256>) -> (Memory, Hash256, Hash256) {
    let mut db = Memory::default();
    let genesis = key(&mut db, 0, hash(0), 1, 0, None);
    let actual = key(&mut db, 1, genesis, 77, 25, contracts);
    let decoy = key(&mut db, 1, genesis, 99, 1000, None);
    let next = key(&mut db, 2, actual, 88, 0, None);
    db.put(
        repo::IDENTITY.to_vec(),
        Identity::new(&NetworkProfile::mainnet(), genesis, Hash256::ZERO).encode(),
    );
    db.put(
        repo::STATUS.to_vec(),
        Status {
            revision: 1,
            tip: Some(next),
        }
        .encode(),
    );
    // Synthetic read fixture deliberately distinguishes H from H+1→prev_key.
    // It does not claim these headers passed chain admission.
    db.put(repo::key(repo::KEYS, 1u64.to_be_bytes()), decoy.0.to_vec());
    db.put(repo::key(repo::KEYS, 2u64.to_be_bytes()), next.0.to_vec());
    (db, actual, genesis)
}
fn run(db: &Memory, request: Request, limits: Limits) -> Result<Reply, Error> {
    let view = View::load(db.clone()).unwrap();
    db.trace.borrow_mut().clear();
    db.copied.set(0);
    execute(
        &view,
        &request,
        Rules {
            fortuna_height: Some(0),
            reward_delay: 2,
            fixed_coinbase: None,
        },
        limits,
        || Ok(()),
    )
}
#[test]
fn repository_follows_selected_next_key_and_retains_one_immutable_state() {
    let (mut db, actual, _) = fixture(None);
    let captured = View::load(db.clone()).unwrap();
    let request = Request {
        height: 1,
        operation: Operation::Balance(api::encode(api::ApiType::ContractPubkey, &[7; 32])),
    };
    assert_eq!(
        run(&db, request.clone(), Limits::default()).unwrap(),
        Reply::Amount(77.into())
    );
    Arc::make_mut(&mut db.data).remove(&repo::key(repo::RECORDS, actual.0));
    assert_eq!(
        run(&db, request.clone(), Limits::default()),
        Err(Error::MissingState(actual))
    );
    assert_eq!(
        execute(
            &captured,
            &request,
            Rules {
                fortuna_height: None,
                reward_delay: 2,
                fixed_coinbase: None,
            },
            Limits::default(),
            || Ok(())
        )
        .unwrap(),
        Reply::Amount(77.into())
    );
    let reward = execute(
        &captured,
        &Request {
            height: 3,
            operation: Operation::Rewards,
        },
        Rules {
            fortuna_height: Some(0),
            reward_delay: 2,
            fixed_coinbase: None,
        },
        Limits::default(),
        || Ok(()),
    )
    .unwrap();
    assert_eq!(reward, Reply::Amount(109_000_000_000_000_002u64.into()));
}
#[test]
fn repository_uses_fixed_coinbase_only_when_a_reward_row_reaches_it() {
    let (mut db, actual, _) = fixture(None);
    let large = Unsigned::from_field_bytes(&[1, 0]).unwrap();
    let fixed = Unsigned::from(101);
    let zero = Unsigned::from(0);
    let limits = Limits {
        integer_bytes: 1,
        ..Default::default()
    };
    let read = |db: &Memory, height, operation, value| {
        execute(
            &View::load(db.clone()).unwrap(),
            &Request { height, operation },
            Rules {
                fortuna_height: Some(0),
                reward_delay: 2,
                fixed_coinbase: Some(value),
            },
            limits,
            || Ok(()),
        )
    };
    // Fee25 is split into10 and15, each yielding1. The fixed101 yields11.
    assert_eq!(
        read(&db, 3, Operation::Rewards, &fixed),
        Ok(Reply::Amount(13.into()))
    );
    assert_eq!(
        read(&db, 3, Operation::Rewards, &zero),
        Ok(Reply::Amount(2.into()))
    );
    assert_eq!(
        read(&db, 3, Operation::Rewards, &large),
        Err(Error::ResourceLimit)
    );
    assert_eq!(
        read(&db, 2, Operation::Rewards, &large),
        Ok(Reply::Amount(0.into()))
    );
    assert_eq!(
        read(
            &db,
            1,
            Operation::Balance(api::encode(api::ApiType::AccountPubkey, &[7; 32])),
            &large
        ),
        Ok(Reply::Amount(77.into()))
    );
    // Fee lookup precedes coinbase selection even for an oversized setting.
    Arc::make_mut(&mut db.data).remove(&repo::key(repo::RECORDS, actual.0));
    assert_eq!(
        read(&db, 3, Operation::Rewards, &large),
        Err(Error::MissingFees(actual))
    );
}
#[test]
fn repository_checks_all_state_roots_before_decoding_and_keeps_backend_errors() {
    let (mut db, actual, _) = fixture(Some(hash(99)));
    let request = Request {
        height: 1,
        operation: Operation::Balance("bad".into()),
    };
    assert!(matches!(
        run(&db, request.clone(), Limits::default()),
        Err(Error::Backend(repo::Error::Trie(_)))
    ));
    assert!(
        db.trace
            .borrow()
            .contains(&repo::key(repo::NODES, hash(99).0))
    );
    Arc::make_mut(&mut db.data).remove(&repo::key(repo::RECORDS, actual.0));
    assert_eq!(
        run(&db, request.clone(), Limits::default()),
        Err(Error::MissingState(actual))
    );
    db.fault = Some(repo::key(repo::RECORDS, actual.0));
    assert!(matches!(
        run(&db, request, Limits::default()),
        Err(Error::Backend(repo::Error::Backend(_)))
    ));
}
#[test]
fn repository_point_budgets_reject_before_copy_without_scans_or_partial_results() {
    let (db, _, _) = fixture(None);
    let request = Request {
        height: 1,
        operation: Operation::Balance(api::encode(api::ApiType::AccountPubkey, &[7; 32])),
    };
    let limits = Limits {
        reads: point::Limits {
            read_bytes: 1,
            ..Limits::default().reads
        },
        ..Default::default()
    };
    assert_eq!(run(&db, request.clone(), limits), Err(Error::ResourceLimit));
    assert_eq!(db.copied.get(), 0);
    let limits = Limits {
        reads: point::Limits {
            node_bytes: 1,
            ..Limits::default().reads
        },
        ..Default::default()
    };
    assert_eq!(run(&db, request, limits), Err(Error::ResourceLimit));
}
