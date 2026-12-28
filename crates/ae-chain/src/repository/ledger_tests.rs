use super::*;
use crate::block::DecodeConfig;
use serde_json::{Value as J, json};
use std::{collections::BTreeSet, sync::Arc};
type ReadTrace = Arc<std::sync::Mutex<Vec<Vec<u8>>>>;
#[derive(Clone, Debug, Default)]
struct Memory {
    kv: Arc<BTreeMap<Vec<u8>, Vec<u8>>>,
    reads: Option<ReadTrace>,
}
impl NodeReader for Memory {
    fn node(&self, h: &Hash256) -> Result<Option<Vec<u8>>, ae_trie::Error> {
        Ok(self.kv.get(&key(NODES, h.0)).cloned())
    }
}
impl Read for Memory {
    fn visit_range(
        &self,
        start: &[u8],
        end: &[u8],
        limit: usize,
        visit: &mut Visitor<'_>,
    ) -> Result<(), Error> {
        for (i, (k, v)) in self.kv.range(start.to_vec()..end.to_vec()).enumerate() {
            if i >= limit {
                return Err(Error::ResourceLimit);
            }
            visit(k, v)?;
        }
        Ok(())
    }
    fn range(&self, start: &[u8], end: &[u8], limit: usize) -> Result<Entries, Error> {
        let out: Vec<_> = self
            .kv
            .range(start.to_vec()..end.to_vec())
            .take(limit.saturating_add(1))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        if out.len() > limit {
            Err(Error::ResourceLimit)
        } else {
            Ok(out)
        }
    }
    fn source_id(&self) -> u64 {
        1
    }
    fn get(&self, k: &[u8]) -> Result<Option<Vec<u8>>, Error> {
        if let Some(reads) = &self.reads {
            reads.lock().unwrap().push(k.to_vec());
        }
        Ok(self.kv.get(k).cloned())
    }
    fn prefix(&self, p: &[u8], limit: usize) -> Result<Entries, Error> {
        let a = self
            .kv
            .range(p.to_vec()..)
            .take_while(|(k, _)| k.starts_with(p))
            .take(limit.saturating_add(1))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect::<Vec<_>>();
        if a.len() > limit {
            Err(Error::ResourceLimit)
        } else {
            Ok(a)
        }
    }
}
impl Memory {
    fn apply(&mut self, w: Writes) {
        for (k, v) in w {
            match v {
                Some(v) => {
                    Arc::make_mut(&mut self.kv).insert(k, v);
                }
                None => {
                    Arc::make_mut(&mut self.kv).remove(&k);
                }
            }
        }
    }
}
fn atom(s: &str) -> J {
    json!(["atom", s])
}
fn bin(b: impl AsRef<[u8]>) -> J {
    json!(["binary", hex::encode(b)])
}
fn tuple(v: Vec<J>) -> J {
    json!(["tuple", v])
}
fn h(v: &J) -> Hash256 {
    Hash256(
        hex::decode(v.as_str().unwrap())
            .unwrap()
            .try_into()
            .unwrap(),
    )
}
fn u(v: &J) -> Unsigned {
    Unsigned::from_decimal(v.as_str().unwrap()).unwrap()
}
fn data() -> J {
    serde_json::from_str(include_str!("../../tests/fixtures/erlang_chain_store.json")).unwrap()
}

#[test]
fn bootstrap_ignores_superseded_account_nodes_at_the_exact_commit_budget() {
    use ae_state::{
        accounts::Account,
        genesis::{self, Network},
    };
    let network = NetworkProfile::uat();
    let header = genesis::header(Network::Uat).unwrap();
    let hash = header.hash().unwrap();
    let Header::Key(header) = header else {
        panic!()
    };
    let mut db = Memory::default();
    let kv = Arc::make_mut(&mut db.kv);
    kv.insert(
        IDENTITY.to_vec(),
        Identity::new(&network, hash, Hash256::ZERO).encode(),
    );
    kv.insert(STATUS.to_vec(), Status::default().encode());
    let view = View::load(db.clone()).unwrap();
    let (accounts, roots) = genesis::state(Network::Uat).unwrap();
    let mut trees = Trees {
        accounts,
        calls: Default::default(),
        channels: Default::default(),
        contracts: Default::default(),
        names: Default::default(),
        oracles: Default::default(),
    };
    let baseline = bootstrap(&view, &network, &header, &trees, Limits::default()).unwrap();
    let bytes: usize = baseline
        .writes()
        .iter()
        .map(|(k, v)| k.len() + v.as_ref().map_or(0, Vec::len))
        .sum();
    let (account, amount) = genesis::allocations(Network::Uat).unwrap().pop().unwrap();
    trees
        .accounts
        .enter(&Account::new(account, amount.add(&1u64.into())))
        .unwrap();
    let stale = trees.accounts.root_hash().unwrap();
    trees
        .accounts
        .enter(&Account::new(account, amount))
        .unwrap();
    assert!(trees.accounts.tree().store().nodes().contains_key(&stale));
    assert_eq!(trees.roots(), roots);
    let plan = |commit_bytes| {
        bootstrap(
            &view,
            &network,
            &header,
            &trees,
            Limits {
                commit_bytes,
                ..Default::default()
            },
        )
    };
    let update = plan(bytes).unwrap();
    assert_eq!(update.writes(), baseline.writes());
    assert!(!update.writes().contains_key(&key(NODES, stale.0)));
    assert!(matches!(
        plan(bytes - 1),
        Err(InsertError::Repository(Error::ResourceLimit))
    ));
    db.apply(update.writes().clone());
    let recovered = View::load(db)
        .unwrap()
        .trees(hash, Default::default())
        .unwrap();
    assert_eq!(recovered.roots(), roots);
}

#[test]
fn staged_nodes_include_six_state_roots_and_both_expiry_caches_once() {
    use ae_trie::{Nibbles, Trie};
    let mut trie = Trie::default();
    let mut roots = [None; 8];
    for (i, root) in roots.iter_mut().enumerate() {
        trie.put(&Nibbles::from_bytes(b"k"), Value::Bytes(vec![i as u8 + 1]))
            .unwrap();
        *root = trie.root_hash();
    }
    let state = StateRoots {
        accounts: roots[0],
        calls: roots[1],
        channels: roots[2],
        contracts: roots[3],
        names: roots[4],
        oracles: roots[5],
    };
    let mut writes = Writes::new();
    let trees = Trees::from_roots_lazy(&state, roots[6], roots[7], trie.into_store());
    let bytes = staged_nodes(&mut writes, &trees, memory_node, usize::MAX).unwrap();
    assert_eq!(writes.len(), 8);
    for hash in roots.into_iter().flatten() {
        assert!(writes.contains_key(&key(NODES, hash.0)));
    }
    assert_eq!(
        staged_nodes(&mut writes, &trees, memory_node, 0).unwrap(),
        0
    );
    assert_eq!(
        staged_nodes(&mut Writes::new(), &trees, memory_node, bytes - 1),
        Err(Error::ResourceLimit)
    );
}

#[test]
fn staged_overlay_follows_cached_children_and_stops_before_backing_reads() {
    use ae_trie::{Nibbles, NodeWriter, Trie, scan::inspect_node};
    #[derive(Clone)]
    struct NoReads;
    impl NodeReader for NoReads {
        fn node(&self, _: &Hash256) -> Result<Option<Vec<u8>>, ae_trie::Error> {
            panic!("commit read backing storage");
        }
    }
    let mut trie = Trie::default();
    trie.put(&Nibbles::from_bytes(&[0xa1]), Value::Bytes(vec![1; 48]))
        .unwrap();
    let stale = trie.root_hash().unwrap();
    trie.put(&Nibbles::from_bytes(&[0xaf]), Value::Bytes(vec![2; 48]))
        .unwrap();
    let root = trie.root_hash().unwrap();
    let raw = trie.store().nodes();
    let children = |hash| inspect_node(hash, &raw[&hash], Default::default()).unwrap();
    let branch = children(root)[0];
    let leaves = children(branch);
    assert_eq!(leaves.len(), 2);
    let mut cache = Overlay::new(NoReads, Default::default());
    for hash in [root, branch, leaves[0], stale] {
        cache.put_node(hash, raw[&hash].clone()).unwrap();
    }
    let state = StateRoots {
        accounts: Some(root),
        calls: Some(root),
        ..Default::default()
    };
    let trees = Trees::from_roots_lazy(&state, None, None, cache.clone());
    let mut writes = Writes::new();
    let expected = [root, branch, leaves[0]];
    let bytes = expected.iter().map(|h| 33 + raw[h].len()).sum::<usize>();
    assert_eq!(
        staged_nodes(&mut writes, &trees, Overlay::pending_node, bytes).unwrap(),
        bytes
    );
    assert_eq!(writes.len(), 3);
    for hash in expected {
        assert_eq!(writes[&key(NODES, hash.0)].as_ref().unwrap(), &raw[&hash]);
    }
    let empty = Trees::from_roots_lazy(&StateRoots::default(), None, None, cache);
    assert_eq!(
        staged_nodes(&mut Writes::new(), &empty, Overlay::pending_node, 0).unwrap(),
        0
    );
}

#[test]
fn staged_nodes_follow_divergent_snapshots_without_publishing_stale_nodes() {
    use ae_trie::{Nibbles, Trie};
    let mut flat = Trie::default();
    let mut staged = Trie::new(Overlay::new(MemoryStore::default(), Default::default()));
    for i in 0..256u16 {
        let path = Nibbles::from_bytes(&i.to_be_bytes());
        let value = Value::Bytes(vec![i as u8; 64]);
        flat.put(&path, value.clone()).unwrap();
        staged.put(&path, value).unwrap();
    }
    let parent = staged.root_hash().unwrap();
    assert_eq!(flat.root_hash(), Some(parent));
    for branch in [42u16, 171] {
        let mut sibling = staged.clone();
        let mut reference = flat.clone();
        let path = Nibbles::from_bytes(&branch.to_be_bytes());
        let value = Value::Bytes(vec![branch as u8; 80]);
        reference.put(&path, value.clone()).unwrap();
        sibling.put(&path, value).unwrap();
        assert_eq!(sibling.root_hash(), reference.root_hash());
        let root = sibling.root_hash().unwrap();
        assert_ne!(parent, root);
        assert!(staged.store().pending_node(&root).is_none());
        let state = StateRoots {
            accounts: Some(root),
            ..Default::default()
        };
        let expected = Trees::from_roots_lazy(&state, None, None, reference.into_store());
        let actual = Trees::from_roots_lazy(&state, None, None, sibling.into_store());
        let mut all = Writes::new();
        let limit = staged_nodes(&mut all, &expected, memory_node, usize::MAX).unwrap();
        assert!(all.len() > 256);
        assert!(!all.contains_key(&key(NODES, parent.0)));
        assert!(matches!(
            staged_nodes(
                &mut Writes::new(),
                &actual,
                Overlay::pending_node,
                limit - 1
            ),
            Err(Error::ResourceLimit)
        ));
        let mut writes = Writes::new();
        assert_eq!(
            staged_nodes(&mut writes, &actual, Overlay::pending_node, limit).unwrap(),
            limit
        );
        assert_eq!(writes, all);
    }
    assert_eq!(staged.root_hash(), Some(parent));
}

fn seal_view(block: &Block, record: Vec<u8>) -> View<Memory> {
    let hash = block.hash().unwrap();
    let mut db = Memory::default();
    let values = Arc::make_mut(&mut db.kv);
    values.insert(
        IDENTITY.to_vec(),
        Identity::new(&NetworkProfile::mainnet(), hash, Hash256::ZERO).encode(),
    );
    values.insert(STATUS.to_vec(), Status::default().encode());
    values.insert(key(BLOCKS, hash.0), record);
    View::load(db).unwrap()
}
#[test]
fn native_zero_seal_presence_survives_records_without_changing_canonical_bytes() {
    let rows: J = serde_json::from_str(include_str!(
        "../../tests/fixtures/erlang_key_seal_presence.json"
    ))
    .unwrap();
    let config = ReadConfig::default();
    for row in rows.as_array().unwrap() {
        let wire = hex::decode(row["wire"].as_str().unwrap()).unwrap();
        let block = Block::decode(&wire, config.block()).unwrap();
        let hash = block.hash().unwrap();
        assert_eq!(hex::encode_upper(hash.0), row["hash"]);
        let v2 = blocks::encode_with_presence(&block, &config, true).unwrap();
        for (bytes, present) in [
            (wire.clone(), None),
            (blocks::encode(&block, &config).unwrap(), None),
            (v2.clone(), Some(true)),
        ] {
            let view = seal_view(&block, bytes);
            let record = view.header_record(hash).unwrap().unwrap();
            assert_eq!(record.header, block.header());
            assert_eq!(record.seal_present, present);
            assert_eq!(view.require_block(hash).unwrap().encode().unwrap(), wire);
            let stream = view
                .stream_block(hash, 1 << 20, &mut || Ok::<_, Error>(()))
                .unwrap()
                .unwrap();
            assert_eq!(stream.header(), &block.header());
            stream
                .for_each(&mut || Ok::<_, Error>(()), |_| panic!("key transaction"))
                .unwrap();
        }
        let config = ReadConfig {
            max_block_bytes: v2.len() - 1,
            ..config.clone()
        };
        assert_eq!(
            blocks::encode_with_presence(&block, &config, true),
            Err(Error::ResourceLimit)
        );
        let view = seal_view(&block, v2);
        let view = View::load_with_config(view.source().clone(), config).unwrap();
        assert_eq!(view.header_record(hash), Err(Error::ResourceLimit));
        assert!(matches!(view.block(hash), Err(Error::ResourceLimit)));
        assert!(matches!(
            view.stream_block(hash, 1 << 20, &mut || Ok::<_, Error>(())),
            Err(Error::ResourceLimit)
        ));
    }
    assert_eq!(rows.as_array().unwrap().len(), 24);
}
#[test]
fn malformed_seal_presence_records_fail_all_read_paths() {
    let rows: J = serde_json::from_str(include_str!(
        "../../tests/fixtures/erlang_key_seal_presence.json"
    ))
    .unwrap();
    let config = ReadConfig::default();
    let block = Block::decode(
        &hex::decode(rows[0]["wire"].as_str().unwrap()).unwrap(),
        config.block(),
    )
    .unwrap();
    let record = |block: &Block, version: u8, flag: Option<Value>| {
        let mut fields = vec![
            Value::Bytes(block.header().encode().unwrap()),
            Value::List(vec![]),
            Value::Bytes(vec![]),
        ];
        if let Some(flag) = flag {
            fields.push(flag);
        }
        let mut bytes = b"\0aeblock".to_vec();
        bytes.push(version);
        bytes.extend(Value::List(fields).encode());
        bytes
    };
    let mut invalid = vec![];
    for flag in [
        None,
        Some(Value::Bytes(vec![])),
        Some(Value::Bytes(vec![2])),
        Some(Value::List(vec![])),
    ] {
        invalid.push((block.clone(), record(&block, 2, flag)));
    }
    for version in [1, 3] {
        invalid.push((
            block.clone(),
            record(&block, version, Some(Value::Bytes(vec![1]))),
        ));
    }
    let Block::Key(mut nonzero) = block else {
        panic!()
    };
    nonzero.seal = [1; 42];
    let nonzero = Block::Key(nonzero);
    invalid.push((
        nonzero.clone(),
        record(&nonzero, 2, Some(Value::Bytes(vec![1]))),
    ));
    let mut micro = None;
    for trace in data()["traces"].as_array().unwrap() {
        for row in trace.as_array().unwrap() {
            let b = Block::decode(
                &hex::decode(row["block"].as_str().unwrap()).unwrap(),
                config.block(),
            )
            .unwrap();
            if matches!(b, Block::Micro(_)) {
                micro = Some(b);
                break;
            }
        }
        if micro.is_some() {
            break;
        }
    }
    let micro = micro.unwrap();
    invalid.push((
        micro.clone(),
        record(&micro, 2, Some(Value::Bytes(vec![1]))),
    ));
    for (block, bytes) in invalid {
        let hash = block.hash().unwrap();
        let view = seal_view(&block, bytes);
        assert!(view.header_record(hash).is_err());
        assert!(view.block(hash).is_err());
        assert!(
            view.stream_block(hash, 1 << 20, &mut || Ok::<_, Error>(()))
                .is_err()
        );
    }
}
#[test]
fn header_queries_read_both_record_formats_without_transaction_records() {
    let data = data();
    let config = ReadConfig::default();
    let mut checked = 0;
    let mut transaction_bodies = 0;
    for trace in data["traces"].as_array().unwrap() {
        for row in trace.as_array().unwrap() {
            let raw = hex::decode(row["block"].as_str().unwrap()).unwrap();
            let block = Block::decode(&raw, config.block()).unwrap();
            let hash = block.hash().unwrap();
            let id = Identity::new(&NetworkProfile::mainnet(), hash, Hash256::ZERO);
            for encoded in [raw, blocks::encode(&block, &config).unwrap()] {
                let mut db = Memory::default();
                let values = Arc::make_mut(&mut db.kv);
                values.insert(IDENTITY.to_vec(), id.encode());
                values.insert(STATUS.to_vec(), Status::default().encode());
                values.insert(key(BLOCKS, hash.0), encoded.clone());
                let view = View::load(db.clone()).unwrap();
                assert_eq!(view.require_header(hash).unwrap(), block.header());
                assert_eq!(view.header(Hash256::ZERO).unwrap(), None);
                if matches!(&block, Block::Micro(m) if !m.transactions.is_empty()) {
                    assert!(view.require_block(hash).is_err());
                    transaction_bodies += 1;
                }
                let small = ReadConfig {
                    max_block_bytes: encoded.len() - 1,
                    ..config.clone()
                };
                assert_eq!(
                    View::load_with_config(db.clone(), small)
                        .unwrap()
                        .header(hash),
                    Err(Error::ResourceLimit)
                );
                Arc::make_mut(&mut db.kv).insert(key(BLOCKS, Hash256::ZERO.0), encoded);
                assert_eq!(
                    View::load(db).unwrap().header(Hash256::ZERO),
                    Err(Error::Corrupt("block identity"))
                );
                checked += 1;
            }
        }
    }
    assert!(checked > 10);
    assert!(transaction_bodies > 0);
    assert!(config.header_read_weight().unwrap() < 48 << 20);
    assert_eq!(
        ReadConfig {
            max_transactions: usize::MAX,
            ..config.clone()
        }
        .header_read_weight(),
        Err(Error::ResourceLimit)
    );
    assert_eq!(
        ReadConfig {
            max_block_bytes: usize::MAX,
            ..config
        }
        .header_read_weight(),
        Err(Error::ResourceLimit)
    );
    eprintln!(
        "Header-only native block records: {checked}; transaction bodies omitted: {transaction_bodies}"
    );
}
fn entries(v: &View<Memory>, prefix: u8) -> J {
    json!([
        "list",
        v.source
            .prefix(&[prefix], 1000)
            .unwrap()
            .into_iter()
            .map(|(k, b)| tuple(vec![bin(&k[1..]), bin(b)]))
            .collect::<Vec<_>>()
    ])
}
#[test]
fn original_pow_branch_traces_match_work_ties_locations_and_requeue_order() {
    let d = data();
    let mut transitions = 0;
    for trace in d["traces"].as_array().unwrap() {
        let trace = trace.as_array().unwrap();
        let first = Block::decode(
            &hex::decode(trace[0]["block"].as_str().unwrap()).unwrap(),
            DecodeConfig::default(),
        )
        .unwrap();
        let genesis = first.hash().unwrap();
        let mut db = Memory::default();
        let id = Identity::new(&NetworkProfile::mainnet(), genesis, Hash256::ZERO);
        Arc::make_mut(&mut db.kv).insert(IDENTITY.to_vec(), id.encode());
        Arc::make_mut(&mut db.kv).insert(STATUS.to_vec(), Status::default().encode());
        let mut pool = BTreeSet::new();
        for (i, row) in trace.iter().enumerate() {
            let b = Block::decode(
                &hex::decode(row["block"].as_str().unwrap()).unwrap(),
                DecodeConfig::default(),
            )
            .unwrap();
            let hash = b.hash().unwrap();
            let v = View::load(db.clone()).unwrap();
            let mut record = Record {
                roots: Roots {
                    state: StateRoots::default(),
                    names: None,
                    oracles: None,
                },
                difficulty: 0.into(),
                fees: 0.into(),
                fraud: false,
                fork: genesis,
            };
            let mut change = if i == 0 {
                record.difficulty = Target(match b {
                    Block::Key(ref k) => k.target,
                    _ => panic!(),
                })
                .difficulty()
                .unwrap();
                Change {
                    revision: 1,
                    inserted: Some(hash),
                    removed: vec![],
                    discarded: vec![],
                    old_tip: None,
                    new_tip: hash,
                    ancestor: None,
                    detached: vec![],
                    attached: vec![hash],
                    requeue: vec![],
                    confirm: vec![],
                }
            } else {
                let parent = Hash256(b.header().common().previous_hash);
                let parent_block = v.require_block(parent).unwrap();
                let prior = v.require_record(parent).unwrap();
                record.difficulty = match b {
                    Block::Key(ref k) => prior
                        .difficulty
                        .add(&Target(k.target).difficulty().unwrap()),
                    _ => prior.difficulty,
                };
                record.fork = if v.status.tip != Some(parent)
                    && !v.children(parent, 100).unwrap().is_empty()
                {
                    hash
                } else {
                    prior.fork
                };
                let fees = if matches!(parent_block, Block::Key(_)) {
                    0.into()
                } else {
                    prior.fees
                };
                record.fees = match &b {
                    Block::Key(_) => fees,
                    Block::Micro(m) => m
                        .transactions
                        .iter()
                        .fold(fees, |a, t| a.add(t.transaction().view().fee())),
                };
                selection(&v, &b, &record, 100).unwrap()
            };
            assert_eq!(record.difficulty, u(&row["difficulty"]), "{}", row["name"]);
            assert_eq!(record.fees, u(&row["fees"]));
            assert_eq!(record.fork, h(&row["fork"]));
            assert_eq!(change.new_tip, h(&row["top"]));
            assert_eq!(
                change.old_tip != Some(change.new_tip),
                row["changed"].as_bool().unwrap()
            );
            let mut writes = Writes::new();
            store_block(&mut writes, &b, &record, &ReadConfig::default()).unwrap();
            canonical(&v, &b, &mut change, &mut writes).unwrap();
            let mut effects = vec![];
            for tx in &change.requeue {
                pool.insert(*tx);
                effects.extend([
                    tuple(vec![atom("remove_location"), bin(tx.0)]),
                    tuple(vec![atom("pool_add"), bin(tx.0)]),
                    tuple(vec![atom("event"), atom("tx_received"), bin(tx.0)]),
                ]);
            }
            for (tx, block) in &change.confirm {
                pool.remove(tx);
                effects.extend([
                    tuple(vec![atom("add_location"), bin(tx.0), bin(block.0)]),
                    tuple(vec![atom("pool_remove"), bin(tx.0)]),
                ]);
            }
            assert_eq!(json!(["list", effects]), row["effects"], "{}", row["name"]);
            assert_eq!(
                json!(["list", pool.iter().map(|h| bin(h.0)).collect::<Vec<_>>()]),
                row["pool"]
            );
            let pending = publish(
                Update {
                    key_info: None,
                    publication_body: crate::publication::wire(
                        &b,
                        crate::publication::Origin::Received,
                        &change,
                    ),
                    publication: crate::publication::Context {
                        origin: crate::publication::Origin::Received,
                        block: Some(crate::publication::BlockInfo::of(&b, hash)),
                    },
                    commit_bytes: 0,
                    identity: id.clone(),
                    source_id: 1,
                    policy_generation: v.resilience().generation,
                    expected: v.status,
                    change,
                    writes,
                    events: vec![],
                    consensus_events: vec![],
                    key_fraud: None,
                    proof: None,
                },
                1_000_000,
            )
            .unwrap();
            let publication = crate::publication::Payload::capture(&pending, 1_000_000).unwrap();
            let changed = row["changed"].as_bool().unwrap();
            assert_eq!(publication.body().is_some(), changed);
            assert_eq!(publication.effects().count(), if changed { 2 } else { 0 });
            if let Some(body) = publication.body() {
                assert_eq!(
                    body.as_ref(),
                    match &b {
                        Block::Key(_) => b.encode().unwrap(),
                        Block::Micro(m) => crate::block::Light::from_micro(m).encode().unwrap(),
                    }
                );
            }
            db.apply(pending.writes);
            let next = View::load(db.clone()).unwrap();
            assert_eq!(entries(&next, LOCATIONS), row["locations"]);
            assert_eq!(
                next.event(next.status.revision).unwrap().unwrap().new_tip,
                h(&row["top"])
            );
            assert!(v.block(hash).unwrap().is_none());
            transitions += 1;
            let branch = match b {
                Block::Key(ref k) => k.clone(),
                Block::Micro(ref m) => {
                    require_key(&next, Hash256(m.header.common.previous_key_hash)).unwrap()
                }
            };
            let snapshot = super::super::vm_history(&next, &branch, 100).unwrap();
            let count = snapshot.headers.len();
            assert!(matches!(
                super::super::vm_history(&next, &branch, count - 1),
                Err(Error::ResourceLimit)
            ));
            let exact = super::super::vm_history(&next, &branch, count).unwrap();
            assert_eq!(exact.selected, snapshot.selected);
            assert_eq!(exact.headers.len(), count);
            for (hash, link) in &snapshot.headers {
                let key = require_key(&next, Hash256(*hash)).unwrap();
                for actual in [link, &exact.headers[hash]] {
                    assert_eq!(actual.height, key.common.height);
                    assert_eq!(actual.previous_key, key.common.previous_key_hash);
                }
            }
            for height in 0..branch.common.height.min(
                next.require_block(next.status.tip.unwrap())
                    .unwrap()
                    .header()
                    .common()
                    .height
                    + 1,
            ) {
                let mut k = branch.clone();
                while k.common.height > height {
                    k = require_key(&next, Hash256(k.common.previous_key_hash)).unwrap();
                }
                let expected = Header::Key(k).hash().unwrap().0;
                let actual = ae_execution::chain_history::select(
                    &snapshot,
                    height,
                    Header::Key(branch.clone()).hash().unwrap().0,
                    || Ok(()),
                )
                .unwrap();
                assert_eq!(actual.branch, expected);
                assert_eq!(
                    Some(Hash256(actual.selected)),
                    next.canonical_key(height).unwrap()
                );
            }
            assert!(matches!(
                super::super::vm_history(&next, &branch, 0),
                Err(Error::ResourceLimit)
            ));
            if i > 0 {
                assert!(
                    matches!(selection(&v, &b, &record, 0), Err(Error::ResourceLimit))
                        || Hash256(b.header().common().previous_hash) == v.status.tip.unwrap()
                        || v.require_record(v.status.tip.unwrap()).unwrap().difficulty
                            >= record.difficulty
                );
            }
        }
    }
    assert_eq!(transitions, 63);
    for r in d["comparisons"].as_array().unwrap() {
        assert_eq!(
            keep_pow_tip(&u(&r["old"]), &u(&r["new"])),
            r["keep"].as_bool().unwrap()
        );
    }
}
#[test]
fn storage_preserves_noncanonical_transaction_size_metadata() {
    use ae_tx::{CanonicalTransaction, SignedTransaction, Transaction};
    let d = data();
    let row = &d["traces"][0][2];
    let mut block = Block::decode(
        &hex::decode(row["block"].as_str().unwrap()).unwrap(),
        DecodeConfig::default(),
    )
    .unwrap();
    let Block::Micro(ref mut micro) = block else {
        panic!()
    };
    let canonical = micro.transactions[0].transaction().encode();
    assert_eq!(canonical[0], 0xf8);
    assert!(canonical[2] < 0x80);
    let mut incoming = vec![0xf8, canonical[1] + 1, 0x81];
    incoming.extend_from_slice(&canonical[2..]);
    let transaction = Transaction::decode(&incoming).unwrap();
    assert_eq!(transaction.encode(), canonical);
    assert_ne!(transaction.view().wire_size(), canonical.len());
    micro.transactions[0] = SignedTransaction::new(transaction, vec![]);
    let record = Record {
        roots: Roots {
            state: StateRoots::default(),
            names: None,
            oracles: None,
        },
        difficulty: 0.into(),
        fees: 0.into(),
        fraud: false,
        fork: Hash256::ZERO,
    };
    let mut writes = Writes::new();
    store_block(&mut writes, &block, &record, &ReadConfig::default()).unwrap();
    let id = Identity::new(&NetworkProfile::mainnet(), Hash256::ZERO, Hash256::ZERO);
    put(&mut writes, IDENTITY.to_vec(), id.encode());
    put(&mut writes, STATUS.to_vec(), Status::default().encode());
    let mut memory = Memory::default();
    memory.apply(writes);
    let v = View::load(memory).unwrap();
    assert_eq!(v.require_block(block.hash().unwrap()).unwrap(), block);
}
#[test]
fn original_mnesia_records_preserve_metadata_and_share_last_written_transactions() {
    use ae_tx::{SignedTransaction, Transaction};
    fn projection(tx: &SignedTransaction<Transaction>) -> J {
        let mut layers = vec![];
        let mut view = tx.transaction().view();
        let mut signatures = tx.signatures();
        loop {
            layers.push(json!({
                "size": view.wire_size(),
                "signatures": signatures.iter().map(|s| hex::encode(s.0)).collect::<Vec<_>>(),
                "prices": (1..=8).map(|p| {
                    let costs = view.pricing(&50.into(), ae_protocol::Protocol::try_from(p).unwrap());
                    json!({"protocol":p,"fee":costs.fee_gas.to_string(),"gas":costs.gas_limit.to_string(),"minimum":costs.minimum_fee.to_string()})
                }).collect::<Vec<_>>()
            }));
            let Some(inner) = view.inner() else { break };
            signatures = view.layer().unwrap().inner_signatures();
            view = inner;
        }
        let context = match tx.transaction().leaf() {
            ae_tx::TransactionLeaf::Contract(t)
                if matches!(t.operation(), ae_tx::ContractOperation::Call { .. }) =>
            {
                json!([
                    hex::encode(t.call_origin()),
                    t.call_stack()
                        .iter()
                        .map(|n| num_bigint::BigUint::from_bytes_be(n.as_bytes()).to_string())
                        .collect::<Vec<_>>()
                ])
            }
            _ => json!([]),
        };
        json!({"canonical":hex::encode(tx.encode()),"hash":hex::encode(tx.hash().0),"layers":layers,"context":context})
    }
    let data: J =
        serde_json::from_str(include_str!("../../tests/fixtures/erlang_tx_records.json")).unwrap();
    let id = Identity::new(&NetworkProfile::mainnet(), Hash256::ZERO, Hash256::ZERO);
    let mut initial = Writes::new();
    put(&mut initial, IDENTITY.to_vec(), id.encode());
    put(&mut initial, STATUS.to_vec(), Status::default().encode());
    let mut db = Memory::default();
    db.apply(initial);
    let record = Record {
        roots: Roots {
            state: StateRoots::default(),
            names: None,
            oracles: None,
        },
        difficulty: 0.into(),
        fees: 0.into(),
        fraud: false,
        fork: Hash256::ZERO,
    };
    let mut kinds = BTreeSet::new();
    for row in data["rows"].as_array().unwrap() {
        let first = h(&row["hashes"][0]);
        let mut retained = None;
        for (step, expected) in ["before", "after_noncanonical", "after_canonical"]
            .into_iter()
            .enumerate()
        {
            let block = Block::decode(
                &hex::decode(row["inputs"][step].as_str().unwrap()).unwrap(),
                Default::default(),
            )
            .unwrap();
            assert_eq!(block.hash().unwrap(), h(&row["hashes"][step]));
            let Block::Micro(m) = &block else { panic!() };
            let tx = &m.transactions[0];
            kinds.insert(format!("{:?}", tx.transaction().view().kind()));
            assert_eq!(projection(tx), row[expected]);
            let encoded = ae_tx::storage::encode(tx, Default::default()).unwrap();
            let restored = ae_tx::storage::decode(&encoded, Default::default()).unwrap();
            assert_eq!(restored, *tx);
            let mut writes = Writes::new();
            store_block(&mut writes, &block, &record, &ReadConfig::default()).unwrap();
            db.apply(writes);
            let view = View::load(db.clone()).unwrap();
            assert_eq!(view.transaction(tx.hash()).unwrap().unwrap(), *tx);
            let Block::Micro(old) = view.require_block(first).unwrap() else {
                panic!()
            };
            assert_eq!(projection(&old.transactions[0]), row[expected]);
            if step == 0 {
                retained = Some(view);
            }
            let Block::Micro(pinned) = retained.as_ref().unwrap().require_block(first).unwrap()
            else {
                panic!()
            };
            assert_eq!(projection(&pinned.transactions[0]), row["before"]);
        }
    }
    assert_eq!(kinds.len(), 27);
    assert_eq!(data["rows"].as_array().unwrap().len(), 264);
    for row in data["contexts"].as_array().unwrap() {
        let raw = hex::decode(row["block"].as_str().unwrap()).unwrap();
        let (ae_codec::headers::Header::Micro(header), _) =
            ae_codec::headers::Header::decode_partial(
                &raw,
                ae_codec::headers::HeaderMode::ProofOfWork,
            )
            .unwrap()
        else {
            panic!()
        };
        let record_bytes = list(vec![
            binary(hex::decode(row["expected"]["canonical"].as_str().unwrap()).unwrap()),
            number(row["size"].as_u64().unwrap()),
            list(vec![]),
            list(vec![]),
            list(vec![
                binary(hex::decode(row["context"][0].as_str().unwrap()).unwrap()),
                list(
                    row["context"][1]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|n| binary(u(n).as_bytes()))
                        .collect(),
                ),
            ]),
        ])
        .encode();
        let mut stored = ae_tx::storage::MAGIC.to_vec();
        stored.extend(record_bytes);
        let tx = ae_tx::storage::decode(&stored, Default::default()).unwrap();
        let ae_tx::TransactionLeaf::Contract(call) = tx.transaction().leaf() else {
            panic!()
        };
        assert_eq!(
            Block::decode(&raw, Default::default()).is_ok(),
            call.actor().tag == ae_types::IdTag::Account
        );
        let block = Block::Micro(crate::block::MicroBlock {
            header,
            transactions: vec![tx],
            proof: None,
        });
        assert_eq!(block.encode().unwrap(), raw);
        let Block::Micro(m) = &block else { panic!() };
        assert_eq!(projection(&m.transactions[0]), row["expected"]);
        let mut writes = Writes::new();
        store_block(&mut writes, &block, &record, &ReadConfig::default()).unwrap();
        db.apply(writes);
        let Block::Micro(restored) = View::load(db.clone())
            .unwrap()
            .require_block(block.hash().unwrap())
            .unwrap()
        else {
            panic!()
        };
        assert_eq!(projection(&restored.transactions[0]), row["expected"]);
    }
    assert_eq!(data["contexts"].as_array().unwrap().len(), 36);
    assert_eq!(data["restart_blocks"], 828);
}
#[test]
fn stored_channel_trees_require_and_retain_the_explicit_atom_profile() {
    use ae_tx::{CanonicalTransaction, SignedTransaction, Transaction, WireTransaction};
    let data: J =
        serde_json::from_str(include_str!("../../tests/fixtures/erlang_tx_records.json")).unwrap();
    let row = data["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["name"] == "aesc_force_progress_tx_1")
        .unwrap();
    let mut block = Block::decode(
        &hex::decode(row["inputs"][0].as_str().unwrap()).unwrap(),
        Default::default(),
    )
    .unwrap();
    let Block::Micro(m) = &mut block else {
        panic!()
    };
    let wire = WireTransaction::decode(&m.transactions[0].transaction().encode()).unwrap();
    let mut trees = Trees {
        accounts: Default::default(),
        contracts: Contracts::new(MemoryStore::default()),
        calls: Default::default(),
        channels: Default::default(),
        names: Default::default(),
        oracles: Default::default(),
    };
    let mut name =
        ae_state::names::Name::new([42; 32], ae_types::AccountPublicKey([1; 32]), 100.into());
    name.status = b"stored_channel_status".to_vec();
    trees.names.enter_name(&name).unwrap();
    let state = trees.serialize_to_binary(Default::default()).unwrap();
    let fields = wire
        .fields()
        .iter()
        .map(|(k, v)| {
            (
                k.clone(),
                if k == "offchain_trees" {
                    ae_codec::object::Value::Binary(state.clone())
                } else {
                    v.clone()
                },
            )
        })
        .collect();
    let encoded = WireTransaction::new(wire.kind(), wire.version(), fields)
        .unwrap()
        .encode();
    let config = ReadConfig {
        existing_name_status_atoms: Some(Arc::new(BTreeSet::from([name.status]))),
        ..Default::default()
    };
    let tx =
        Transaction::decode_with_state_config(&encoded, config.transaction, config.block().state)
            .unwrap();
    m.transactions[0] = SignedTransaction::new(tx, vec![]);
    let record = Record {
        roots: Roots {
            state: StateRoots::default(),
            names: None,
            oracles: None,
        },
        difficulty: 0.into(),
        fees: 0.into(),
        fraud: false,
        fork: Hash256::ZERO,
    };
    let mut writes = Writes::new();
    assert!(matches!(
        store_block(&mut writes, &block, &record, &ReadConfig::default()),
        Err(Error::TransactionStorage(
            ae_tx::storage::Error::Transaction(ae_tx::Error::StateTransport(
                ae_state::transport::Error::MissingAtomProfile(_)
            ))
        ))
    ));
    assert!(writes.is_empty());
    store_block(&mut writes, &block, &record, &config).unwrap();
    put(
        &mut writes,
        IDENTITY.to_vec(),
        Identity::new(&NetworkProfile::mainnet(), Hash256::ZERO, Hash256::ZERO).encode(),
    );
    put(&mut writes, STATUS.to_vec(), Status::default().encode());
    let mut db = Memory::default();
    db.apply(writes);
    let hash = block.hash().unwrap();
    assert!(matches!(
        View::load(db.clone()).unwrap().require_block(hash),
        Err(Error::TransactionStorage(
            ae_tx::storage::Error::Transaction(ae_tx::Error::StateTransport(
                ae_state::transport::Error::MissingAtomProfile(_)
            ))
        ))
    ));
    assert_eq!(
        View::load_with_config(db, config)
            .unwrap()
            .require_block(hash)
            .unwrap(),
        block
    );
}
#[test]
fn block_and_transaction_record_corruption_cannot_replace_a_pinned_view() {
    let block = Block::decode(
        &hex::decode(data()["traces"][0][2]["block"].as_str().unwrap()).unwrap(),
        Default::default(),
    )
    .unwrap();
    let Block::Micro(m) = &block else { panic!() };
    let tx = m.transactions[0].hash();
    let hash = block.hash().unwrap();
    let record = Record {
        roots: Roots {
            state: StateRoots::default(),
            names: None,
            oracles: None,
        },
        difficulty: 0.into(),
        fees: 0.into(),
        fraud: false,
        fork: Hash256::ZERO,
    };
    let mut writes = Writes::new();
    store_block(&mut writes, &block, &record, &ReadConfig::default()).unwrap();
    put(
        &mut writes,
        IDENTITY.to_vec(),
        Identity::new(&NetworkProfile::mainnet(), Hash256::ZERO, Hash256::ZERO).encode(),
    );
    put(&mut writes, STATUS.to_vec(), Status::default().encode());
    let mut db = Memory::default();
    db.apply(writes);
    let pinned = View::load(db.clone()).unwrap();
    let block_key = key(BLOCKS, hash.0);
    let tx_key = key(TRANSACTIONS, tx.0);
    let mut limited = ReadConfig::default();
    limited.body.max_items = 0;
    let mut empty = Writes::new();
    assert_eq!(
        store_block(&mut empty, &block, &record, &limited),
        Err(Error::ResourceLimit)
    );
    assert!(empty.is_empty());
    limited = ReadConfig {
        max_transactions: 0,
        ..Default::default()
    };
    assert_eq!(
        View::load_with_config(db.clone(), limited)
            .unwrap()
            .require_block(hash),
        Err(Error::ResourceLimit)
    );
    for mode in 0..7 {
        let mut bad = db.clone();
        let map = Arc::make_mut(&mut bad.kv);
        match mode {
            0 => {
                map.remove(&tx_key);
            }
            1 => {
                map.get_mut(&tx_key).unwrap()[5] = 99;
            }
            2 => {
                map.get_mut(&block_key).unwrap()[8] = 99;
            }
            3 => {
                map.get_mut(&block_key).unwrap().push(0);
            }
            _ => {
                let raw = map.get(&block_key).unwrap();
                let Value::List(mut f) = Value::decode(&raw[9..]).unwrap() else {
                    panic!()
                };
                match mode {
                    4 => f[1] = list(vec![binary([42; 32])]),
                    5 => f[2] = binary([0]),
                    _ => {
                        let Value::Bytes(header) = &mut f[0] else {
                            panic!()
                        };
                        header[10] ^= 1;
                    }
                }
                let mut altered = raw[..9].to_vec();
                altered.extend(list(f).encode());
                map.insert(block_key.clone(), altered);
            }
        }
        assert!(
            View::load(bad).unwrap().require_block(hash).is_err(),
            "mode {mode}"
        );
        assert_eq!(pinned.require_block(hash).unwrap(), block);
    }
}
#[test]
fn generation_reset_policy_and_persistent_records_reject_malformed_values() {
    for r in data()["metadata"].as_array().unwrap() {
        let d = data();
        let row = &d["traces"][0][if r["parent"] == "key" { 1 } else { 2 }];
        let b = Block::decode(
            &hex::decode(row["block"].as_str().unwrap()).unwrap(),
            DecodeConfig::default(),
        )
        .unwrap();
        let record = Record {
            roots: Roots {
                state: StateRoots::default(),
                names: None,
                oracles: None,
            },
            difficulty: 77.into(),
            fees: u(&r["fees"]),
            fraud: r["fraud"].as_bool().unwrap(),
            fork: Hash256::ZERO,
        };
        let (fees, fraud) = incoming(&b.header(), &record);
        assert_eq!(
            tuple(vec![
                json!(["integer", fees.to_string()]),
                atom(if fraud { "true" } else { "false" })
            ]),
            r["result"]
        );
    }
    for height in [0, 1, 4, 5, 6, 10, 11] {
        assert_eq!(
            check_policy(height, 10, Policy::default(), Default::default(), None).is_ok(),
            height >= 5
        );
    }
    for bytes in [&[][..], &[0xc0], &[0xff], &[0x80]] {
        assert!(Record::decode(bytes).is_err());
        assert!(Identity::decode(bytes).is_err());
        assert!(Change::decode(bytes).is_err());
        assert!(Status::decode(bytes).is_err());
    }
    assert!(
        Status::decode(
            &Status {
                revision: 0,
                tip: Some(Hash256::ZERO)
            }
            .encode()
        )
        .is_err()
    );
}

#[path = "dry_run_tests.rs"]
mod dry_run_tests;
#[path = "forks_tests.rs"]
mod forks_tests;
#[path = "rollback_tests.rs"]
mod rollback_tests;
#[path = "scan_tests.rs"]
mod scan_tests;
#[path = "tree_read_tests.rs"]
mod tree_read_tests;

#[test]
fn captured_height_policy_reads_only_non_sync_and_keeps_errors_operational() {
    use crate::gossip::height::{Binding, Numeric, ReadError};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let source = Binding::new(Arc::new(move || {
        count.fetch_add(1, Ordering::SeqCst);
        Err(ReadError::Arithmetic)
    }));
    let mut policy = Policy {
        origin: Origin::Sync,
        gossip_depth: 5,
    };
    assert!(
        check_policy_with_height::<MemoryStore>(
            0,
            10,
            policy,
            Default::default(),
            None,
            Some(&source)
        )
        .is_ok()
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    for origin in [Origin::Created, Origin::Gossip] {
        policy.origin = origin;
        let error = check_policy_with_height::<MemoryStore>(
            10,
            10,
            policy,
            Default::default(),
            None,
            Some(&source),
        )
        .unwrap_err();
        assert!(matches!(
            error,
            InsertError::GossipHeight(ReadError::Arithmetic)
        ));
        assert!(error.is_operational());
    }
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    let source = Binding::new(Arc::new(|| Ok(Numeric::integer((-1).into()))));
    assert!(matches!(
        check_policy_with_height::<MemoryStore>(
            10,
            10,
            policy,
            Default::default(),
            None,
            Some(&source)
        ),
        Err(InsertError::Policy {
            height: 10,
            top: 10
        })
    ));
    assert!(
        check_policy_with_height::<MemoryStore>(
            11,
            10,
            policy,
            Default::default(),
            None,
            Some(&source)
        )
        .is_ok()
    );
}

#[test]
fn declared_previous_key_is_resolved_before_pow_parent_state() {
    use ae_consensus::insertion;
    let fixture: J = serde_json::from_str(include_str!(
        "../../../ae-consensus/tests/fixtures/erlang_insertion_context.json"
    ))
    .unwrap();
    for id in [
        "ng_missing_key",
        "ng_both_missing",
        "od_missing_key",
        "od_both_missing",
    ] {
        let row = fixture["cases"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["input"]["id"] == id)
            .unwrap();
        assert_eq!(row["result"]["error"], "illegal_orphan");
        let input = &row["input"];
        let decode = |r: &J| {
            Header::decode(
                &hex::decode(r["hex"].as_str().unwrap()).unwrap(),
                ae_codec::headers::HeaderMode::ProofOfWork,
            )
            .unwrap()
        };
        let algorithm = if id.starts_with("ng") {
            ConsensusAlgorithm::Cuckoo
        } else {
            ConsensusAlgorithm::OnDemand
        };
        let network = NetworkProfile::custom(
            b"ae_insertion_context".to_vec(),
            vec![ae_protocol::Activation {
                height: 0,
                protocol: ae_protocol::Protocol::Ceres,
            }],
        )
        .unwrap();
        let genesis = decode(&input["database"][0]).hash().unwrap();
        let identity = Identity::for_algorithm(&network, genesis, Hash256::ZERO, algorithm);
        let mut memory = Memory::default();
        let kv = Arc::make_mut(&mut memory.kv);
        kv.insert(IDENTITY.to_vec(), identity.encode());
        let mut top = genesis;
        for h in input["database"].as_array().unwrap() {
            let header = decode(h);
            let block = match header {
                Header::Key(k) => Block::Key(k),
                Header::Micro(m) => Block::Micro(crate::block::MicroBlock {
                    header: m,
                    transactions: vec![],
                    proof: None,
                }),
            };
            let hash = block.hash().unwrap();
            if matches!(block, Block::Key(_)) {
                top = hash;
            }
            kv.insert(
                key(BLOCKS, hash.0),
                blocks::encode(&block, &ReadConfig::default()).unwrap(),
            );
        }
        kv.insert(
            STATUS.to_vec(),
            Status {
                revision: 1,
                tip: Some(top),
            }
            .encode(),
        );
        let before = memory.kv.clone();
        let view = View::load(memory.clone()).unwrap_or_else(|e| panic!("{id}: {e:?}"));
        let incoming = decode(&input["candidate"]);
        let missing = Hash256(incoming.common().previous_key_hash);
        let observation = crate::instrumentation::Insertion::new(
            &Default::default(),
            crate::publication::Kind::Key,
        );
        assert!(
            matches!(insertion_context(&view,&incoming,18,Some(&observation)),Err(insertion::Error::Read(Error::Missing(h))) if h==missing)
        );
        assert!(observation.missing_context());
        let rules = key_execution::Rules::new(
            crate::admission::PowRules {
                edge_bits: Default::default(),
                now_ms: 10_000_000,
                micro_cycle_ms: 3000,
                configured_gas_limit: 6_000_000.into(),
                body_limits: Default::default(),
            },
            genesis,
        );
        let config = transactions::Config::primitives(&network);
        let Header::Key(incoming) = incoming else {
            panic!()
        };
        let error = prepare_observed(
            &view,
            &Block::Key(incoming),
            &config,
            &rules,
            Limits::default(),
            Some(&observation),
        )
        .unwrap_err();
        assert!(
            matches!(error,InsertError::Repository(Error::Missing(h)) if h==missing),
            "{id}: {error:?}"
        );
        assert_eq!(memory.kv, before);
    }
}

fn context_without_state(headers: &[Header]) -> (View<Memory>, NetworkProfile, Hash256) {
    let network = NetworkProfile::custom(
        b"ae_context_order".to_vec(),
        vec![ae_protocol::Activation {
            height: 0,
            protocol: ae_protocol::Protocol::Ceres,
        }],
    )
    .unwrap();
    let genesis = headers[0].hash().unwrap();
    let mut memory = Memory::default();
    let kv = Arc::make_mut(&mut memory.kv);
    kv.insert(
        IDENTITY.to_vec(),
        Identity::new(&network, genesis, Hash256::ZERO).encode(),
    );
    let mut top = genesis;
    for h in headers {
        let block = match h {
            Header::Key(k) => Block::Key(k.clone()),
            Header::Micro(m) => Block::Micro(crate::block::MicroBlock {
                header: m.clone(),
                transactions: vec![],
                proof: None,
            }),
        };
        let hash = block.hash().unwrap();
        if matches!(block, Block::Key(_)) {
            top = hash;
        }
        kv.insert(
            key(BLOCKS, hash.0),
            blocks::encode(&block, &ReadConfig::default()).unwrap(),
        );
    }
    kv.insert(
        STATUS.to_vec(),
        Status {
            revision: 1,
            tip: Some(top),
        }
        .encode(),
    );
    (View::load(memory).unwrap(), network, genesis)
}
fn context_rules(genesis: Hash256, now_ms: u64) -> key_execution::Rules {
    key_execution::Rules::new(
        crate::admission::PowRules {
            edge_bits: Default::default(),
            now_ms,
            micro_cycle_ms: 3000,
            configured_gas_limit: 6_000_000.into(),
            body_limits: Default::default(),
        },
        genesis,
    )
}
#[test]
fn original_micro_callback_errors_precede_parent_state_for_every_origin() {
    use crate::gossip::height::{Binding, Numeric, ReadError};
    let fixture: J = serde_json::from_str(include_str!(
        "../../../ae-consensus/tests/fixtures/erlang_context_callbacks.json"
    ))
    .unwrap();
    let decode = |r: &J| {
        Header::decode(
            &hex::decode(r["hex"].as_str().unwrap()).unwrap(),
            ae_codec::headers::HeaderMode::ProofOfWork,
        )
        .unwrap()
    };
    let source = Binding::new(Arc::new(|| -> Result<Numeric, ReadError> {
        panic!("height source must follow contextual rejection")
    }));
    let mut tested = 0;
    for row in
        fixture["cases"].as_array().unwrap().iter().filter(|r| {
            r["input"]["algorithm"] == "ng" && r["input"]["candidate"]["type"] == "micro"
        })
    {
        let input = &row["input"];
        let headers: Vec<_> = input["database"]
            .as_array()
            .unwrap()
            .iter()
            .map(decode)
            .collect();
        let (view, network, genesis) = context_without_state(&headers);
        let before = view.source().kv.clone();
        let Header::Micro(header) = decode(&input["candidate"]) else {
            panic!()
        };
        let block = Block::Micro(crate::block::MicroBlock {
            header,
            transactions: vec![],
            proof: None,
        });
        let rules = context_rules(genesis, 10_000_000);
        let config = transactions::Config::primitives(&network);
        for origin in [Origin::Sync, Origin::Created, Origin::Gossip] {
            for capture in [None, Some(&source)] {
                let observation = crate::instrumentation::Insertion::new(
                    &Default::default(),
                    crate::publication::Kind::Micro,
                );
                let limits = Limits {
                    policy: Policy {
                        origin,
                        gossip_depth: 5,
                    },
                    ..Limits::default()
                };
                let error = prepare_observed_with_height(
                    &view,
                    &block,
                    &config,
                    &rules,
                    limits,
                    Some(&observation),
                    capture,
                )
                .unwrap_err();
                let actual = match error {
                    InsertError::Micro(e) => match *e {
                        execution::Error::Admission(crate::admission::PowError::Header(
                            ae_consensus::headers::Error::MicroInterval,
                        ))
                        | execution::Error::Header(ae_consensus::headers::Error::MicroInterval) => {
                            "micro_block_time_too_low"
                        }
                        execution::Error::Header(ae_consensus::headers::Error::MicroSignature) => {
                            "signature_verification_failed"
                        }
                        e => panic!("{}: {e:?}", input["id"]),
                    },
                    e => panic!("{}: {e:?}", input["id"]),
                };
                assert_eq!(actual, row["result"]["error"]);
                assert!(!observation.missing_context());
                assert_eq!(view.source().kv, before);
                tested += 1;
            }
        }
    }
    assert_eq!(tested, 48);
}
#[test]
fn saved_pow_context_precedes_height_source_and_parent_accounting() {
    use crate::gossip::height::{Binding, ReadError};
    use std::sync::atomic::{AtomicUsize, Ordering};
    let fixture: J = serde_json::from_str(include_str!(
        "../../../ae-consensus/tests/fixtures/mainnet_context.json"
    ))
    .unwrap();
    let decode = |r: &J| {
        Header::decode(
            &hex::decode(r["hex"].as_str().unwrap()).unwrap(),
            ae_codec::headers::HeaderMode::ProofOfWork,
        )
        .unwrap()
    };
    let mut headers: Vec<_> = fixture["keys"]
        .as_array()
        .unwrap()
        .iter()
        .take(18)
        .map(decode)
        .collect();
    headers.push(decode(&fixture["previous"]));
    let Header::Key(candidate) = decode(&fixture["keys"][18]) else {
        panic!()
    };
    let now = candidate.time;
    let parent = Hash256(candidate.common.previous_hash);
    let block = Block::Key(candidate);
    let (view, network, genesis) = context_without_state(&headers);
    let before = view.source().kv.clone();
    let config = transactions::Config::primitives(&network);
    let mut tested = 0;
    for origin in [Origin::Sync, Origin::Created, Origin::Gossip] {
        for captured in [false, true] {
            for mode in 0..3 {
                let calls = Arc::new(AtomicUsize::new(0));
                let count = calls.clone();
                let source = Binding::new(Arc::new(move || {
                    count.fetch_add(1, Ordering::SeqCst);
                    Err(ReadError::Unavailable)
                }));
                let mut rules = context_rules(genesis, now);
                if mode == 0 {
                    rules
                        .checkpoints
                        .insert(block.header().common().height, Hash256::ZERO);
                } else if mode == 1 {
                    rules.expected_mine_rate = ae_consensus::target::MineRate::NonInteger;
                }
                let limits = Limits {
                    policy: Policy {
                        origin,
                        gossip_depth: 5,
                    },
                    ..Limits::default()
                };
                let result = prepare_observed_with_height(
                    &view,
                    &block,
                    &config,
                    &rules,
                    limits,
                    None,
                    captured.then_some(&source),
                );
                let error = result.unwrap_err();
                let expects_source = mode == 2 && captured && !matches!(origin, Origin::Sync);
                match (mode, &error) {
                    (0, InsertError::Key(e)) => assert!(matches!(
                        **e,
                        key_execution::Error::Header(ae_consensus::headers::Error::Checkpoint)
                    )),
                    (1, InsertError::Key(e)) => assert!(matches!(
                        **e,
                        key_execution::Error::Header(ae_consensus::headers::Error::Target(
                            ae_consensus::target::TargetError::InvalidRate
                        ))
                    )),
                    (2, InsertError::GossipHeight(ReadError::Unavailable)) if expects_source => {}
                    (2, InsertError::Repository(Error::Missing(h))) if !expects_source => {
                        assert_eq!(*h, parent)
                    }
                    _ => panic!("mode {mode}: {error:?}"),
                }
                assert_eq!(calls.load(Ordering::SeqCst), usize::from(expects_source));
                assert_eq!(view.source().kv, before);
                tested += 1;
            }
        }
    }
    assert_eq!(tested, 18);
}

#[path = "ledger_tests/reward_reuse.rs"]
mod reward_reuse;
