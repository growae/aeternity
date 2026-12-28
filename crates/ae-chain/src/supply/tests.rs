use super::*;
use crate::{
    block::Block,
    repository::{Identity, Roots, Status, retention},
};
use ae_codec::headers::{CommonHeader, KeyHeader};
use ae_protocol::NetworkProfile;
use ae_state::{
    StateRoots,
    accounts::{Account, Accounts},
};
use ae_types::AccountPublicKey;
use serde_json::{Value, json};
use std::{collections::BTreeMap, rc::Rc, sync::Arc};

#[derive(Clone, Default)]
struct Memory {
    data: Arc<BTreeMap<Vec<u8>, Vec<u8>>>,
    copied: Rc<Cell<usize>>,
    trace: Rc<RefCell<Vec<Vec<u8>>>>,
}
impl Memory {
    fn put(&mut self, key: Vec<u8>, value: Vec<u8>) {
        Arc::make_mut(&mut self.data).insert(key, value);
    }
    fn remove(&mut self, key: &[u8]) {
        Arc::make_mut(&mut self.data).remove(key);
    }
}
impl NodeReader for Memory {
    fn node(&self, _: &Hash256) -> Result<Option<Vec<u8>>, ae_trie::Error> {
        panic!("unmetered node read")
    }
}
impl Read for Memory {
    fn source_id(&self) -> u64 {
        42
    }
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, repo::Error> {
        self.get_bounded(key, usize::MAX)
    }
    fn get_bounded(&self, key: &[u8], maximum: usize) -> Result<Option<Vec<u8>>, repo::Error> {
        self.trace.borrow_mut().push(key.to_vec());
        self.data
            .get(key)
            .map(|value| {
                if value.len() > maximum {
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
fn number(v: &Value) -> Unsigned {
    Unsigned::from_decimal(&v.to_string()).unwrap()
}
fn rules(row: &Value) -> Rules {
    Rules {
        gc_enabled: row["enabled"].as_bool().unwrap(),
        reward_delay: row["delay"].as_u64().unwrap(),
        fixed_coinbase: (row["family"] == "pos").then(|| number(&row["coinbase"])),
    }
}
fn root(db: &mut Memory, balance: Unsigned, locked: bool) -> Roots {
    let mut accounts = Accounts::default();
    accounts
        .enter(&Account::new(
            AccountPublicKey(if locked { [0; 32] } else { [1; 32] }),
            balance,
        ))
        .unwrap();
    for (hash, bytes) in accounts.tree().store().nodes() {
        db.put(repo::key(repo::NODES, hash.0), bytes.clone());
    }
    Roots {
        state: StateRoots {
            accounts: accounts.root_hash(),
            ..Default::default()
        },
        names: None,
        oracles: None,
    }
}
fn key(db: &mut Memory, roots: &Roots, height: u64, previous: Hash256, fees: Unsigned) -> Hash256 {
    let block = Block::Key(KeyHeader {
        common: CommonHeader {
            version: 6,
            height,
            previous_hash: previous.0,
            previous_key_hash: previous.0,
            state_hash: roots.state.hash().0,
        },
        miner: [0; 32],
        beneficiary: [0; 32],
        target: 0x2100ffff,
        seal: [0; 42],
        nonce: 0,
        time: 0,
        info: None,
        hole: false,
        end_of_epoch: false,
    });
    let hash = block.hash().unwrap();
    db.put(repo::key(repo::BLOCKS, hash.0), block.encode().unwrap());
    db.put(
        repo::key(repo::RECORDS, hash.0),
        Record {
            roots: roots.clone(),
            difficulty: 1.into(),
            fees,
            fraud: false,
            fork: Hash256::ZERO,
        }
        .encode(),
    );
    db.put(repo::key(repo::KEYS, height.to_be_bytes()), hash.0.to_vec());
    hash
}
fn identity(db: &mut Memory, top: Option<Hash256>, family: ConsensusType) -> repo::ReadConfig {
    db.put(
        repo::IDENTITY.to_vec(),
        Identity::for_consensus(
            &NetworkProfile::mainnet(),
            Hash256::ZERO,
            Hash256::ZERO,
            family,
        )
        .encode(),
    );
    db.put(
        repo::STATUS.to_vec(),
        Status {
            revision: u64::from(top.is_some()),
            tip: top,
        }
        .encode(),
    );
    repo::ReadConfig {
        mode: match family {
            ConsensusType::Pow => ae_codec::headers::HeaderMode::ProofOfWork,
            ConsensusType::Pos => ae_codec::headers::HeaderMode::Hyperchain,
        },
        ..Default::default()
    }
}
fn fixture(row: &Value) -> (Memory, repo::ReadConfig) {
    let mut db = Memory::default();
    let height: u128 = row["height"].to_string().parse().unwrap();
    let r = rules(row);
    let family = if r.fixed_coinbase.is_some() {
        ConsensusType::Pos
    } else {
        ConsensusType::Pow
    };
    let floor = row["floor"].as_u64().unwrap();
    if floor > 0 {
        db.put(
            repo::GC_STATE.to_vec(),
            retention::State::default()
                .start(floor, Default::default())
                .unwrap()
                .encode(),
        );
    }
    let Some(h) = u64::try_from(height)
        .ok()
        .filter(|_| row["shape"] != "missing_height")
    else {
        let config = identity(&mut db, None, family);
        return (db, config);
    };
    let roots = root(&mut db, Unsigned::from(h).add(&1000.into()), false);
    let stop = h.saturating_sub(r.reward_delay.saturating_sub(1)).max(1);
    let mut heights = vec![h];
    while *heights.last().unwrap() > stop && r.reward_delay >= 2 {
        let last = *heights.last().unwrap();
        let prev = if row["shape"] == "gaps" {
            match last {
                9 => 5,
                5 => 2,
                2 => 1,
                _ => last - 1,
            }
        } else {
            last - 1
        };
        heights.push(prev);
    }
    let mut hash = Hash256::ZERO;
    for h in heights.into_iter().rev() {
        let fees = if row["shape"] == "large_fees" {
            Unsigned::from_decimal(&(num_bigint::BigUint::from(1u8) << 200usize).to_string())
                .unwrap()
                .add(&h.into())
        } else {
            Unsigned::from(h).mul_u64(17).add(&3.into())
        };
        hash = key(&mut db, &roots, h, hash, fees);
    }
    let config = identity(&mut db, Some(hash), family);
    match row["shape"].as_str().unwrap() {
        "missing_state" => db.remove(&repo::key(repo::RECORDS, hash.0)),
        "bad_state" => db.put(repo::key(repo::RECORDS, hash.0), vec![0]),
        // Native fault probes split state and fee/header calls even though
        // they share records in storage. Compare their final failure class;
        // keep the authenticated state readable when height zero skips fees.
        "missing_header" if h > 0 => db.remove(&repo::key(repo::BLOCKS, hash.0)),
        "missing_fees" if h > 0 => db.put(repo::key(repo::RECORDS, hash.0), vec![0]),
        _ => {}
    }
    (db, config)
}
fn base(height: u64) -> Value {
    json!({"height":height,"delay":3,"family":"pow","coinbase":0,"enabled":false,"floor":0,"shape":"normal"})
}

#[test]
fn supply_peak_memory_fits_default_worker_and_rejects_weight_overflow() {
    let limits = Limits::default();
    let config = repo::ReadConfig::default();
    let weight = limits.retained_weight(&config).unwrap();
    assert!(weight + (1 << 20) < 128 << 20, "weight={weight}");
    assert!(weight < limits.reads.read_bytes);
    let mut unbounded = limits;
    unbounded.reads.node_bytes = usize::MAX;
    assert_eq!(
        unbounded.retained_weight(&config),
        Err(Error::ResourceLimit)
    );
    assert_eq!(
        limits.retained_weight(&repo::ReadConfig {
            max_transactions: usize::MAX,
            ..config
        }),
        Err(Error::ResourceLimit)
    );
}

#[test]
fn original_selected_supply_and_reward_outcomes_match_720_native_cases() {
    let data: Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/erlang_token_supply_chain.json"
    ))
    .unwrap();
    let rows = data["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 720);
    for (index, row) in rows.iter().enumerate() {
        let (db, config) = fixture(row);
        let view = View::load_with_config(db.clone(), config).unwrap();
        let before = db.data.clone();
        let height = row["height"].to_string().parse().unwrap();
        let result = at_height(&view, height, &rules(row), Limits::default(), || Ok(()));
        let native = &row["result"];
        if let Some(expected) = native.get("ok") {
            let result = result.unwrap_or_else(|e| panic!("row {index}: {e:?}"));
            for (name, value) in result.state.fields() {
                assert_eq!(*value, number(&expected[name]), "row {index}: {name}");
            }
            assert_eq!(
                result.pending_rewards,
                number(&expected["pending_rewards"]),
                "row {index}"
            );
            assert_eq!(result.total, number(&expected["total"]), "row {index}");
        } else if let Some(error) = native.get("error") {
            let expected = if error == "garbage_collected" {
                Error::GarbageCollected
            } else {
                assert_eq!(error, "chain_too_short");
                Error::HeightNotAvailable
            };
            assert_eq!(result, Err(expected), "row {index}");
        } else {
            assert!(native.get("exception").is_some());
            assert!(
                matches!(
                    result,
                    Err(Error::MissingState
                        | Error::InvalidObject
                        | Error::InvalidRewardDelay
                        | Error::Backend(_))
                ),
                "row {index}: {result:?}"
            );
        }
        assert_eq!(db.data, before);
    }
}

#[test]
fn supply_checks_cancellation_inside_backing_reads_and_enforces_work_and_decode_budgets() {
    let (db, config) = fixture(&base(5));
    let view = View::load_with_config(db.clone(), config).unwrap();
    let mut checks = 0;
    at_height(&view, 5, &rules(&base(5)), Limits::default(), || {
        checks += 1;
        Ok(())
    })
    .unwrap();
    for stop in 0..checks {
        let mut visited = 0;
        assert_eq!(
            at_height(&view, 5, &rules(&base(5)), Limits::default(), || {
                let current = visited;
                visited += 1;
                if current == stop {
                    Err(Error::Interrupted)
                } else {
                    Ok(())
                }
            }),
            Err(Error::Interrupted)
        );
        assert_eq!(visited, stop + 1);
    }
    for limits in [
        Limits {
            steps: 0,
            ..Default::default()
        },
        Limits {
            reward_headers: 1,
            ..Default::default()
        },
        Limits {
            integer_bytes: 1,
            ..Default::default()
        },
        Limits {
            reads: point::Limits {
                reads: 0,
                ..Limits::default().reads
            },
            ..Default::default()
        },
        Limits {
            reads: point::Limits {
                read_bytes: 1,
                ..Limits::default().reads
            },
            ..Default::default()
        },
        Limits {
            reads: point::Limits {
                rlp: rlp::DecodeLimits {
                    max_items: 1,
                    ..Limits::default().reads.rlp
                },
                ..Limits::default().reads
            },
            ..Default::default()
        },
    ] {
        assert_eq!(
            at_height(&view, 5, &rules(&base(5)), limits, || Ok(())),
            Err(Error::ResourceLimit)
        );
    }
}

#[test]
fn unrelated_missing_trees_and_caches_are_lazy_but_needed_nodes_are_verified() {
    let mut db = Memory::default();
    let mut roots = root(&mut db, 1000.into(), true);
    roots.state.calls = Some(Hash256([91; 32]));
    roots.state.contracts = Some(Hash256([92; 32]));
    roots.state.oracles = Some(Hash256([93; 32]));
    roots.names = Some(Hash256([94; 32]));
    roots.oracles = Some(Hash256([95; 32]));
    let hash = key(&mut db, &roots, 0, Hash256::ZERO, 0.into());
    let config = identity(&mut db, Some(hash), ConsensusType::Pow);
    let view = View::load_with_config(db.clone(), config.clone()).unwrap();
    let reply = at_height(&view, 0, &rules(&base(0)), Limits::default(), || Ok(())).unwrap();
    assert_eq!(reply.state.locked, 1000.into());
    for n in 91..=95 {
        assert!(!db.trace.borrow().contains(&repo::key(repo::NODES, [n; 32])));
    }
    // An ordinary account actually needs contract membership. A missing
    // referenced node now fails; lazy construction never bypasses verification.
    roots.state.accounts = root(&mut db, 1000.into(), false).state.accounts;
    let hash = key(&mut db, &roots, 0, Hash256::ZERO, 0.into());
    identity(&mut db, Some(hash), ConsensusType::Pow);
    let view = View::load_with_config(db, config).unwrap();
    assert!(matches!(
        at_height(&view, 0, &rules(&base(0)), Limits::default(), || Ok(())),
        Err(Error::Backend(repo::Error::Trie(
            ae_trie::Error::MissingNode(_)
        )))
    ));
}

#[test]
fn selected_snapshot_is_stable_and_missing_pow_index_differs_from_hyperchain_gap() {
    for family in [ConsensusType::Pow, ConsensusType::Pos] {
        let mut row = base(5);
        if family == ConsensusType::Pos {
            row["family"] = json!("pos");
        }
        let (mut db, config) = fixture(&row);
        let before = View::load_with_config(db.clone(), config.clone()).unwrap();
        let original = at_height(&before, 5, &rules(&row), Limits::default(), || Ok(())).unwrap();
        db.remove(&repo::key(repo::KEYS, 5u64.to_be_bytes()));
        let after = View::load_with_config(db, config).unwrap();
        assert_eq!(
            at_height(&before, 5, &rules(&row), Limits::default(), || Ok(())).unwrap(),
            original
        );
        assert_eq!(
            at_height(&after, 5, &rules(&row), Limits::default(), || Ok(())),
            Err(if family == ConsensusType::Pow {
                Error::Backend(repo::Error::MissingCanonicalKey(5))
            } else {
                Error::HeightNotAvailable
            })
        );
    }
}

#[test]
fn adjacent_accounts_reuse_missing_contract_and_oracle_prefixes_with_bounded_reads() {
    use ae_trie::{Nibbles, Trie, Value as Leaf};
    let mut db = Memory::default();
    let mut accounts = Accounts::default();
    for i in 1..=256u16 {
        let mut id = [0x12; 32];
        id[30..].copy_from_slice(&i.to_be_bytes());
        accounts
            .enter(&Account::new(AccountPublicKey(id), 3.into()))
            .unwrap();
    }
    // No account owns these keys. Membership checks must leave their
    // payloads alone even though they are not decodable state objects.
    let sparse = |prefix| {
        let mut trie = Trie::default();
        trie.put(&Nibbles::from_bytes(&[prefix; 32]), Leaf::Bytes(vec![7]))
            .unwrap();
        trie
    };
    let contracts = sparse(0xd1);
    let oracles = sparse(0xe2);
    let store = |db: &mut Memory, trie: &Trie| {
        for (hash, value) in trie.store().nodes() {
            db.put(repo::key(repo::NODES, hash.0), value.clone());
        }
    };
    for tree in [accounts.tree(), &contracts, &oracles] {
        store(&mut db, tree);
    }
    let roots = Roots {
        state: StateRoots {
            accounts: accounts.root_hash(),
            contracts: contracts.root_hash(),
            oracles: oracles.root_hash(),
            ..Default::default()
        },
        names: None,
        oracles: None,
    };
    let mut top = Hash256::ZERO;
    for i in 1..=3u64 {
        top = key(&mut db, &roots, 20_694 + i, top, i.into());
    }
    let config = identity(&mut db, Some(top), ConsensusType::Pow);
    let view = View::load_with_config(db.clone(), config).unwrap();
    let query = |limits| at_height(&view, 20_697, &rules(&base(20_697)), limits, || Ok(()));
    db.trace.borrow_mut().clear();
    let mut limits = Limits {
        reward_headers: 3,
        ..Default::default()
    };
    let result = query(limits).unwrap();
    assert_eq!(result.state.accounts, 768.into());
    // 454, 454 and 453 AE plus the three closing fees.
    assert_eq!(
        result.pending_rewards,
        Unsigned::from_decimal("1361000000000000000006").unwrap()
    );
    let trace = db.trace.borrow();
    for key in [
        repo::key(repo::BLOCKS, top.0),
        repo::key(repo::RECORDS, top.0),
        repo::key(repo::NODES, contracts.root_hash().unwrap().0),
        repo::key(repo::NODES, oracles.root_hash().unwrap().0),
    ] {
        assert_eq!(trace.iter().filter(|x| **x == key).count(), 1);
    }
    limits.reads.reads = trace.len();
    drop(trace);
    assert_eq!(query(limits).unwrap(), result);
    assert_eq!(
        query(Limits {
            reward_headers: 2,
            ..limits
        }),
        Err(Error::ResourceLimit)
    );
    limits.reads.reads -= 1;
    assert_eq!(query(limits), Err(Error::ResourceLimit));
}
