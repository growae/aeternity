use super::*;
use ae_trie::scan;

// There is no general checkpoint/import constructor and no unchecked write
// method. The only constructor validates these fixed independently captured
// test assets before it can produce the private batch.
pub(super) struct Checked {
    identity: Identity,
    anchor: Hash256,
    writes: BTreeMap<Vec<u8>, Vec<u8>>,
    context: J,
    anchor_roots: Roots,
    anchor_leaves: J,
    unsupported: Block,
}

struct Original {
    row: J,
    block: Block,
    work: Unsigned,
    node_work: Unsigned,
}

fn prefix() -> BTreeMap<Hash256, Original> {
    let rewards = checked_json(
        include_str!("../../../tests/fixtures/erlang_mainnet_rewards.json"),
        "96819f7daa555628d5b5119ce4559ce9b1777cf8e4921dd62520fbe7a826740d",
    );
    let names = checked_json(
        include_str!("../../../tests/fixtures/erlang_mainnet_naming.json"),
        "09653cd839303f2aecda14154ca1409913930de8671ca4badfa5e31744f1370c",
    );
    let channels = checked_json(
        include_str!("../../../tests/fixtures/erlang_mainnet_channel_prefix.json"),
        "37928167e01b86e64424b31e1568f90c4debefc69704664abaa03ac59f165b2f",
    );
    let mut result = BTreeMap::new();
    let mut previous = None;
    let mut leader = None;
    let mut work = Unsigned::from(0u64);
    let mut key_count = 0;
    let mut transactions = 0;
    for row in rewards["rows"]
        .as_array()
        .unwrap()
        .iter()
        .chain(names["rows"].as_array().unwrap())
        .chain(channels["rows"].as_array().unwrap())
    {
        let block = block(row);
        let h = block.hash().unwrap();
        let header = block.header();
        if let Some(previous) = previous {
            assert_eq!(Hash256(header.common().previous_hash), previous);
            assert_eq!(Hash256(header.common().previous_key_hash), leader.unwrap());
        } else {
            assert_eq!(header, genesis::header(Network::Mainnet).unwrap());
        }
        let node_work = match &block {
            Block::Key(key) => {
                assert_eq!(key.common.height, key_count);
                key_count += 1;
                leader = Some(h);
                Target(key.target).difficulty().unwrap()
            }
            Block::Micro(micro) => {
                assert_eq!(micro.header.common.height, key_count - 1);
                assert!(micro.proof.is_none());
                transactions += micro.transactions.len();
                0.into()
            }
        };
        work = work.add(&node_work);
        assert!(
            result
                .insert(
                    h,
                    Original {
                        row: row.clone(),
                        block,
                        work: work.clone(),
                        node_work
                    }
                )
                .is_none()
        );
        previous = Some(h);
    }
    assert_eq!((result.len(), key_count, transactions), (4798, 4052, 5799));
    assert_eq!(hex::encode(previous.unwrap().0), ANCHOR_HASH);
    result
}

fn checked_record(
    row: &J,
    original: &BTreeMap<Hash256, Original>,
    genesis: Hash256,
) -> (Block, repo::Record) {
    let block = block(row);
    let source = &original[&block.hash().unwrap()];
    assert_eq!(block, source.block);
    assert_eq!(bytes(&row["header"]), block.header().encode().unwrap());
    assert_eq!(
        hash(&row["previous_hash"]).0,
        block.header().common().previous_hash
    );
    assert_eq!(
        hash(&row["previous_key_hash"]).0,
        block.header().common().previous_key_hash
    );
    assert_eq!(roots(row), roots(&source.row));
    assert_eq!(number(&row["fees"]), number(&source.row["fees"]));
    assert_eq!(number(&row["cumulative_work"]), source.work);
    assert_eq!(number(&row["node_work"]), source.node_work);
    assert_eq!(row["fraud"], false);
    assert_eq!(hash(&row["single_branch_fork_id"]), genesis);
    let record = repo::Record {
        roots: roots(row),
        difficulty: source.work.clone(),
        fees: number(&row["fees"]),
        fraud: false,
        fork: genesis,
    };
    assert_eq!(repo::Record::decode(&record.encode()).unwrap(), record);
    (block, record)
}

fn anchor_nodes(raw: &J, expected: &Roots) -> BTreeMap<Hash256, Vec<u8>> {
    let mut store = MemoryStore::default();
    for ((name, count), root) in TREE_NAMES
        .into_iter()
        .zip([909, 0, 1, 0, 2, 0, 4, 0])
        .zip(expected.array())
    {
        let rows = raw["trees"][name].as_array().unwrap();
        assert_eq!(rows.len(), count);
        let mut tree = Trie::default();
        let mut previous: Option<Vec<u8>> = None;
        for row in rows {
            let key = bytes(&row["key"]);
            assert!(previous.as_ref().is_none_or(|old| old < &key));
            tree.put(
                &Nibbles::from_bytes(&key),
                Value::Bytes(bytes(&row["value"])),
            )
            .unwrap();
            previous = Some(key);
        }
        assert_eq!(tree.root_hash(), root, "{name}");
        assert_eq!(tree.iter().count(), count);
        for (hash, bytes) in tree.store().nodes() {
            store.put_node(*hash, bytes.clone()).unwrap();
        }
    }
    // Persist only reachable anchor nodes. Intermediate roots produced while
    // building the tries are not an accidental historical state inventory.
    let mut cursor = scan::Cursor::new(
        expected.array().into_iter().flatten(),
        scan::Limits {
            pending: 4096,
            nodes: 100_000,
            bytes: 16 * 1024 * 1024,
        },
    )
    .unwrap();
    let mut nodes = BTreeMap::new();
    while !cursor.is_complete() {
        let page = cursor
            .page(
                &store,
                scan::PageLimits {
                    nodes: 128,
                    bytes: 1024 * 1024,
                },
            )
            .unwrap();
        for node in page.nodes {
            nodes.insert(node.hash, node.bytes);
        }
        cursor = page.next;
    }
    let trees = expected.load(store).unwrap();
    assert_eq!(Roots::of(&trees), *expected);
    nodes
}

impl Checked {
    pub(super) fn fixture() -> Self {
        let context = checked_json(
            include_str!("../../../tests/fixtures/mainnet_checkpoint_context.json"),
            "7091fa2d6c35c8b272d4335cb0239a8f7c64a9fb146ee6347a0585a1b49ce0d5",
        );
        let raw = checked_json(
            include_str!("../../../../ae-state/tests/fixtures/mainnet_key4051_raw_trees.json"),
            "901137c1b366828166f8c1fd1f0ea7e90a153111bca18e1c8057c7b2b24f56aa",
        );
        let original = prefix();
        let genesis = genesis::header(Network::Mainnet).unwrap().hash().unwrap();
        let identity = Identity::new(
            &NetworkProfile::mainnet(),
            genesis,
            execution::fingerprint(),
        );
        assert_eq!(Identity::decode(&identity.encode()).unwrap(), identity);
        assert_eq!(identity.network, b"ae_mainnet");
        let (anchor, anchor_record) = checked_record(&context["anchor"], &original, genesis);
        let anchor_hash = anchor.hash().unwrap();
        assert_eq!(hex::encode(anchor_hash.0), ANCHOR_HASH);
        assert_eq!(anchor.header().common().height, ANCHOR_HEIGHT);
        assert_eq!(raw["height"], ANCHOR_HEIGHT);
        assert_eq!(hash(&raw["hash"]), anchor_hash);
        assert_eq!(bytes(&raw["header"]), anchor.header().encode().unwrap());
        assert_eq!(roots(&raw), anchor_record.roots);
        assert_eq!(hash(&raw["state"]), anchor_record.roots.state.hash());
        let mut writes = BTreeMap::new();
        for (hash, bytes) in anchor_nodes(&raw, &anchor_record.roots) {
            writes.insert(repo::key(repo::NODES, hash.0), bytes);
        }
        let records = context["records"].as_array().unwrap();
        assert_eq!(records.len(), 258);
        let mut selected = BTreeMap::new();
        let mut micros = Vec::new();
        let mut stored = BTreeMap::new();
        for row in records.iter().chain([
            &context["genesis_reference"],
            &context["lower_boundary_previous_block"],
        ]) {
            let (block, record) = checked_record(row, &original, genesis);
            let hash = block.hash().unwrap();
            assert!(stored.insert(hash, block.clone()).is_none());
            let header = block.header();
            // The repository explicitly supports canonical legacy block and
            // signed-transaction records, so no private encoding is duplicated.
            writes.insert(repo::key(repo::BLOCKS, hash.0), block.encode().unwrap());
            writes.insert(repo::key(repo::RECORDS, hash.0), record.encode());
            let mut height = header.common().height.to_be_bytes().to_vec();
            height.extend(hash.0);
            writes.insert(repo::key(repo::HEIGHTS, height), vec![]);
            let mut child = header.common().previous_hash.to_vec();
            child.extend(hash.0);
            writes.insert(repo::key(repo::CHILDREN, child), vec![]);
            let within_window = (FIRST_KEY..=ANCHOR_HEIGHT).contains(&header.common().height);
            if within_window || hash == genesis {
                writes.insert(repo::key(repo::CANONICAL, hash.0), vec![]);
                match block {
                    Block::Key(key) => {
                        writes.insert(
                            repo::key(repo::KEYS, key.common.height.to_be_bytes()),
                            hash.0.to_vec(),
                        );
                        if within_window {
                            assert!(selected.insert(key.common.height, hash).is_none());
                        }
                    }
                    Block::Micro(micro) => {
                        micros.push((micro.header.common.height, hash));
                        for tx in micro.transactions {
                            writes.insert(repo::key(repo::TRANSACTIONS, tx.hash().0), tx.encode());
                            writes.insert(repo::key(repo::LOCATIONS, tx.hash().0), hash.0.to_vec());
                        }
                    }
                }
            }
        }
        assert_eq!(selected.len(), 257);
        assert_eq!(
            selected.keys().copied().collect::<Vec<_>>(),
            (FIRST_KEY..=ANCHOR_HEIGHT).collect::<Vec<_>>()
        );
        assert_eq!(micros.len(), 1);
        assert_eq!(micros[0].0, FIRST_KEY);
        assert_eq!(stored.len(), 260);
        assert_eq!(hash(&context["genesis_reference"]["hash"]), genesis);
        assert_eq!(context["genesis_reference"]["height"], 0);
        assert_eq!(
            context["lower_boundary_previous_block"]["height"],
            FIRST_KEY - 1
        );
        assert_eq!(
            stored[&selected[&FIRST_KEY]]
                .header()
                .common()
                .previous_hash,
            hash(&context["lower_boundary_previous_block"]["hash"]).0
        );
        assert_eq!(selected[&ANCHOR_HEIGHT], anchor_hash);
        for row in context["selected_keys"].as_array().unwrap() {
            assert_eq!(
                selected[&row["height"].as_u64().unwrap()],
                hash(&row["hash"])
            );
        }
        assert_eq!(
            context["selected_keys"].as_array().unwrap().len(),
            selected.len()
        );
        let retention = repo::retention::State {
            epoch: 1,
            height: ANCHOR_HEIGHT,
            floors: [ANCHOR_HEIGHT; 8],
            phase: repo::retention::Phase::Cancelled,
            cursor: vec![],
            records: 0,
            nodes: 0,
            removed: 0,
            bytes: 0,
            pending: 0,
        };
        assert_eq!(
            repo::retention::State::decode(&retention.encode()).unwrap(),
            retention
        );
        // This is an explicit test-owned incomplete-history boundary. It is
        // not evidence that native GC ran, or that predecessor state exists.
        writes.insert(repo::GC_STATE.to_vec(), retention.encode());
        writes.insert(repo::key(repo::ENDS, anchor_hash.0), vec![]);
        let change = repo::Change {
            revision: 1,
            inserted: Some(anchor_hash),
            removed: vec![],
            discarded: vec![],
            old_tip: None,
            new_tip: anchor_hash,
            ancestor: None,
            detached: vec![],
            attached: vec![anchor_hash],
            requeue: vec![],
            confirm: vec![],
        };
        writes.insert(repo::key(repo::EVENTS, 1u64.to_be_bytes()), change.encode());
        writes.insert(
            repo::STATUS.to_vec(),
            Status {
                revision: 1,
                tip: Some(anchor_hash),
            }
            .encode(),
        );
        assert!(writes.len() < 10_000);
        assert!(writes.iter().map(|(k, v)| k.len() + v.len()).sum::<usize>() < 16 * 1024 * 1024);
        let unsupported = original
            .values()
            .find(|record| {
                matches!(&record.block,
            Block::Key(key) if key.common.height == 1)
            })
            .unwrap()
            .block
            .clone();
        Self {
            identity,
            anchor: anchor_hash,
            writes,
            context,
            anchor_roots: anchor_record.roots,
            anchor_leaves: raw["trees"].clone(),
            unsupported,
        }
    }
    pub(super) fn identity(&self) -> &Identity {
        &self.identity
    }
    pub(super) fn anchor(&self) -> Hash256 {
        self.anchor
    }
    pub(super) fn unsupported(&self) -> &Block {
        &self.unsupported
    }
    pub(super) fn write_new(&self, path: &std::path::Path) {
        assert!(!path.exists());
        let db = Database::open(path, self.identity.clone()).unwrap();
        assert_eq!(db.view().unwrap().status(), Status::default());
        let existing = db
            .view()
            .unwrap()
            .source()
            .range(&[], &[u8::MAX], 3)
            .unwrap();
        assert_eq!(existing.len(), 2);
        assert!(
            existing
                .iter()
                .all(|(key, _)| [repo::IDENTITY, repo::STATUS].contains(&key.as_slice()))
        );
        let mut batch = WriteBatch::default();
        for (key, value) in &self.writes {
            batch.put(key, value);
        }
        db.db.write_opt(batch, &write_options()).unwrap();
        // Never continue with this owner's pre-write event/GC caches. Return
        // only after dropping it; the caller must reopen the normal Database.
    }
    pub(super) fn verify(&self, db: &Database) {
        let view = db.view().unwrap();
        assert_eq!(view.identity(), &self.identity);
        assert_eq!(
            view.status(),
            Status {
                revision: 1,
                tip: Some(self.anchor)
            }
        );
        view.verify_tip().unwrap();
        let trees = view.trees(self.anchor, Default::default()).unwrap();
        assert_eq!(Roots::of(&trees), self.anchor_roots);
        // Root handles alone do not prove that the reopened backing store has
        // every referenced node. Visit and compare every raw leaf, including
        // the two auxiliary expiry trees, through this actual storage snapshot.
        for ((name, tree), count) in TREE_NAMES
            .into_iter()
            .zip([
                trees.accounts.tree(),
                trees.calls.tree(),
                trees.channels.tree(),
                trees.contracts.tree(),
                trees.names.tree(),
                trees.oracles.tree(),
                trees.names.cache(),
                trees.oracles.cache(),
            ])
            .zip([909, 0, 1, 0, 2, 0, 4, 0])
        {
            let mut actual: Vec<_> = tree
                .iter()
                .map(|entry| {
                    let (key, value) = entry.unwrap();
                    assert_eq!(key.as_slice().len() % 2, 0, "{name}");
                    let key: Vec<_> = key
                        .as_slice()
                        .chunks_exact(2)
                        .map(|n| n[0] << 4 | n[1])
                        .collect();
                    let Value::Bytes(value) = value else {
                        panic!("raw state leaf {name}")
                    };
                    (key, value)
                })
                .collect();
            actual.sort_by(|a, b| a.0.cmp(&b.0));
            let expected: Vec<_> = self.anchor_leaves[name]
                .as_array()
                .unwrap()
                .iter()
                .map(|row| (bytes(&row["key"]), bytes(&row["value"])))
                .collect();
            assert_eq!(actual.len(), count, "{name}");
            assert_eq!(actual, expected, "reopened {name} leaves");
        }
        assert_eq!(view.chain_ends(2).unwrap(), vec![self.anchor]);
        let anchor = view.require_record(self.anchor).unwrap();
        assert_eq!(
            anchor.difficulty,
            number(&self.context["anchor"]["cumulative_work"])
        );
        let mut transactions = 0;
        let mut micros = 0;
        for row in self.context["records"].as_array().unwrap().iter().chain([
            &self.context["genesis_reference"],
            &self.context["lower_boundary_previous_block"],
        ]) {
            let hash = hash(&row["hash"]);
            assert_eq!(
                view.require_block(hash).unwrap().encode().unwrap(),
                bytes(&row["block"])
            );
            let record = view.require_record(hash).unwrap();
            assert_eq!(record.roots, roots(row));
            assert_eq!(record.difficulty, number(&row["cumulative_work"]));
            assert_eq!(record.fees, number(&row["fees"]));
            assert!(!record.fraud);
            assert_eq!(record.fork, self.identity.genesis);
            if let Block::Micro(micro) = block(row) {
                micros += 1;
                for tx in micro.transactions {
                    transactions += 1;
                    let stored = view.transaction(tx.hash()).unwrap().unwrap();
                    assert_eq!(stored, tx);
                    assert_eq!(stored.encode(), tx.encode());
                    assert_eq!(
                        view.source()
                            .get(&repo::key(repo::TRANSACTIONS, tx.hash().0))
                            .unwrap(),
                        Some(tx.encode())
                    );
                    assert_eq!(view.location(tx.hash()).unwrap(), Some(hash));
                }
            }
        }
        assert_eq!(micros, 1);
        assert!(transactions > 0);
        assert_eq!(
            view.source()
                .prefix(&[repo::TRANSACTIONS], transactions + 1)
                .unwrap()
                .len(),
            transactions
        );
        assert_eq!(
            view.source()
                .prefix(&[repo::LOCATIONS], transactions + 1)
                .unwrap()
                .len(),
            transactions
        );
    }
}
