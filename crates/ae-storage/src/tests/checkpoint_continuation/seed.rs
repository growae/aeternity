use super::*;
use ae_trie::scan;

// One entry supplies both the pinned checkpoint reader and the separately
// filterable test that reopens it in another process.
macro_rules! compact_windows {
    ($register:ident) => {
        $register! {
            (12164, roma_compact_windows_preserve_transactions_rewards_and_recovery,
             "77b89ff4bbb1a9d257b5c75f185daca77f91c1958361768de4bd0fa8727a96c3",
             "1b71b3526ffda1c75aec5e34f9fda122cb6d206e07be48c91fd130687202f012"),
            (13117, roma_12164_to_13117_preserves_transactions_rewards_and_recovery,
             "50ee48800348f20fd3333677e5ca23b1a8754f029fe6d307ce179f8bec9e686c",
             "c4618d132ec748ddfaf788fa170d78f1c34229862c93904529b27d0ca6458264"),
            (14084, roma_13117_to_14084_preserves_transactions_rewards_and_recovery,
             "b6749ab094e72a1b931e5d2057e08e3c73ea05e13c777957fffdc0b026d780d3",
             "4d13c448ca5edfef2610f5dbf8e78b8656bbb3eb058ebc79d95ffe0f13b019f6"),
            (15029, roma_14084_to_15029_preserves_channel_lifecycle_and_recovery,
             "578964141df629ca96e90df2fb5ef6b0066ccdbb229e2911b21ea82eda55e0ba",
             "7d43b4287ef0ecdc511355896ec6c9d6eb7e291c1ac1dd01c959499af9d169c4"),
            (16475, roma_15029_to_16475_preserves_force_progress_and_recovery,
             "542a275ae98e015ca422d94ae5ad780c6a503b2dedecb56f5cfe4ddf95f7769d",
             "50609f65693deaf18531a5287797286518990f41e74988529fdbaaf9a5835494"),
            (16998, roma_16475_to_16998_preserves_name_claims_and_recovery,
             "e4337c46fc31d481b2b32568a0943f4a13f0659efb98677322cc2ba61a3722dd",
             "0a8a079c12d953220580d1ea568b18f7674b51d6db57232cc362816b6518f3bb"),
            (17053, roma_16998_to_17053_preserves_claims_deadlines_and_self_payment,
             "95e032fcd7a29946bac85d357e2de7fc5a6a77bd9799092d0ac09275a327c82a",
             "f00259bea40ddc93f102901c06134719150467880c8c4771d6aff0ac32886f26"),
            (17267, roma_17053_to_17267_preserves_aevm_storage_gas_and_receipts,
             "b1eeedc468519cd7d01fca299c5331c8045c1f66324bd9955767333224b63102",
             "bb88e873cd5c0f2dfde70e5a3dd96e78626974f28ef6d6bd3e1eca17dc50dbbf"),
            (17328, roma_17267_to_17328_preserves_matured_gas_and_expiry,
             "3220c3180944a17870afd30aaf869d144897134efc8157d97852ea646d8529ef",
             "9d75844e12806964d86f72c7687a896776cb6361ad8ebf7ba1b9e75a49a41fa9"),
            (17370, roma_17328_to_17370_preserves_long_generation_and_claims,
             "efdb6f88d91146cb8e29564a5adc664585d532e9bea6a8b96f8d80d0d5522e95",
             "4a76fa7938ad6d77b10557cc861243d777d00eb5a12ff4ea33e35678a7f63392"),
            (17413, roma_17370_to_17413_preserves_replacement_expiry_and_payment_order,
             "57af82785de0374931e1700cb7853bd0912c28901bc9c7678fae52ea1737dbf2",
             "bc0306612bd3b5ff6c574ae1ac8ec3c33c2f6fd14d4f4ff41bf19e724248f621"),
            (17437, roma_17413_to_17437_preserves_mixed_prefixes_and_recipient_creation,
             "7d9d93d808d6ab81b70400febd4019244ea422f3ef33a5ef7477fb1480974b5f",
             "02522cdad7681275505acbcd74499e6f2df8aad074cb3fa171c43a684163ef7d"),
            (17462, roma_17437_to_17462_preserves_drained_accounts_and_replacement_expiry,
             "e0e9b89d676e85ee7118fc121f43f204f68bb96784b8e75caac290e68c20e0d7",
             "0675909ebf8a0c66d102adbc12141c40eedeee679b34f384af58a5c21a2350f4"),
            (17513, roma_17462_to_17513_preserves_shared_credits_drains_and_expiry,
             "1b8b03df19673711a6cf9bee00aac573a56c3fe2042ad202b4a2145ac060c185",
             "49e672da1d4304a4e748293423d2cbc51fb316e43ab7d8e2a9ef665f04bbf5df"),
            (17563, roma_17513_to_17563_preserves_preclaim_expiry_and_return_payments,
             "de4da4a093f86e24282b22c4a4bbd276d2171b955c2cff3916f32d96b5c86191",
             "bce81831de811f6f06ead544ba2fe54e2e180abf2ccba7d0fa857e20eb751f0e"),
            (17600, roma_17563_to_17600_preserves_zero_self_payments_and_large_deadlines,
             "857a002acc64440a05f530d22a71974ec85e5d1862b1ccccbfe323c9c39bec1b",
             "e3c3ca7567f328c200ca8f0edc8f65bb3681e68b7e92d501453b1d04f9e9f7ae"),
            (17650, roma_17600_to_17650_preserves_drain_forwarding_and_adjacent_self_payments,
             "b7efa6f817bfa83bf8a9722f764ee1c0b01b371b4ddb3b0c1f324f98c8d97768",
             "df321a1b38b983842aed64b2b2616bc55400b3fb1804b68ee2ab999b7beebd45"),
            (17720, roma_17650_to_17720_preserves_bulk_payments_drains_and_stale_expiry,
             "f4a8eeef5ce67b55e9cf227cb3ac21b03275dc31daf0292c3d5ee889026a927a",
             "f9c3aa115c6b3e3f5ef1de2eb34685964607ceb6516f21872744cb187ad988b1"),
            (17774, roma_17720_to_17774_preserves_prior_credits_bulk_payments_and_expiry,
             "32ed85d25fc08679c9c94998f118f439f8a84b736e6df483b928be22da0a7694",
             "24848177ba882aa995201c965589ee2724679b575b26b3cf826510b41c7cc7c4"),
            (17837, roma_17774_to_17837_preserves_twenty_aettos_nonce_order_and_expiry,
             "35db424f0dcb0f9a4a6098331437c06130e10dca38c8e148888fc79eb69a46ec",
             "43302a56863974f369d72f6f8885221a328ff05b2d71c9d3404625b78eab65d3"),
            (17879, roma_17837_to_17879_retains_oracle_escrow_expiries_and_mixed_response,
             "88cc2ef5bc83091af336f0093c39014069c6fd281fec8d19183f1225192e31ba",
             "462f08faa8a1a039207ace8d65f509bbc62b9fcb0695f99f854fc05abc86159b"),
            (17941, roma_17879_to_17941_tracks_beneficiary_payouts_and_retains_answered_query,
             "1961ff2e1893e6dbc6d47a42be43254eb510cb53e6102265731b794beacd5e1a",
             "9d3d1f3348bd0900a097d83954ced2cf539bc77476c758e708460aaf2519767c"),
            (18103, roma_17941_to_18103_replays_321_spends_and_switches_the_matured_subsidy,
             "87e6d5885af6ca907ba85fec834632bb2c805c7c4a771142b910370cf75e207f",
             "8b81297737c76194216b183ce7d14245009e1e6d323fbc88d9b3541077469f0d"),
            (18252, roma_18103_to_18252_claims_names_prunes_protected_records_and_pays_delayed_fees,
             "eac6b9d3c8b4ca42e40362c80aa23f71dc4ef087d9685b6399548dc67676993a",
             "c2fc5936bca53fdb3b3e66ace6998d334d5b5e3d3070f9872de89f227c1cb1ab"),
        }
    };
}
pub(super) use compact_windows;

mod compact;
pub(super) mod naming;
mod roma_9050;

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
    layout: Layout,
}

#[derive(Clone, Copy)]
struct Layout {
    height: u64,
    hash: &'static str,
    counts: [usize; 8],
    microblocks: usize,
}

impl Layout {
    fn first_key(self) -> u64 {
        self.height - 256
    }
}

struct Original {
    row: J,
    block: Block,
    work: Unsigned,
    node_work: Unsigned,
}

fn prefix() -> BTreeMap<Hash256, Original> {
    let rewards = checked_json(
        "tests/fixtures/erlang_mainnet_rewards.json",
        "96819f7daa555628d5b5119ce4559ce9b1777cf8e4921dd62520fbe7a826740d",
    );
    let names = checked_json(
        "tests/fixtures/erlang_mainnet_naming.json",
        "09653cd839303f2aecda14154ca1409913930de8671ca4badfa5e31744f1370c",
    );
    let channels = checked_json(
        "tests/fixtures/erlang_mainnet_channel_prefix.json",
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

fn anchor_nodes(raw: &J, expected: &Roots, counts: [usize; 8]) -> BTreeMap<Hash256, Vec<u8>> {
    let mut store = MemoryStore::default();
    for ((name, count), root) in TREE_NAMES.into_iter().zip(counts).zip(expected.array()) {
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
            "tests/fixtures/mainnet_checkpoint_context.json",
            "7091fa2d6c35c8b272d4335cb0239a8f7c64a9fb146ee6347a0585a1b49ce0d5",
        );
        let raw = checked_json(
            "../ae-state/tests/fixtures/mainnet_key4051_raw_trees.json",
            "901137c1b366828166f8c1fd1f0ea7e90a153111bca18e1c8057c7b2b24f56aa",
        );
        let original = prefix();
        let unsupported = original
            .values()
            .find(|record| {
                matches!(&record.block,
            Block::Key(key) if key.common.height == 1)
            })
            .unwrap()
            .block
            .clone();
        Self::materialize(
            context,
            raw,
            original,
            Layout {
                height: ANCHOR_HEIGHT,
                hash: ANCHOR_HASH,
                counts: [909, 0, 1, 0, 2, 0, 4, 0],
                microblocks: 1,
            },
            unsupported,
        )
    }

    fn materialize(
        context: J,
        raw: J,
        original: BTreeMap<Hash256, Original>,
        layout: Layout,
        unsupported: Block,
    ) -> Self {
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
        assert_eq!(hex::encode(anchor_hash.0), layout.hash);
        assert_eq!(anchor.header().common().height, layout.height);
        assert_eq!(raw["height"], layout.height);
        assert_eq!(hash(&raw["hash"]), anchor_hash);
        assert_eq!(bytes(&raw["header"]), anchor.header().encode().unwrap());
        assert_eq!(roots(&raw), anchor_record.roots);
        assert_eq!(hash(&raw["state"]), anchor_record.roots.state.hash());
        let mut writes = BTreeMap::new();
        for (hash, bytes) in anchor_nodes(&raw, &anchor_record.roots, layout.counts) {
            writes.insert(repo::key(repo::NODES, hash.0), bytes);
        }
        let records = context["records"].as_array().unwrap();
        assert_eq!(records.len(), 257 + layout.microblocks);
        let mut selected = BTreeMap::new();
        let mut micros = Vec::new();
        let mut stored = BTreeMap::new();
        let mut transaction_entries = 0;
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
            let within_window =
                (layout.first_key()..=layout.height).contains(&header.common().height);
            // Even a legacy microblock with an inline body needs matching
            // signed records on a full read. Only selected micros have locations.
            if let Block::Micro(micro) = &block {
                // Count bodies in the pinned input before deduplication.
                // Only in-window transactions also need a location.
                transaction_entries += micro.transactions.len() * (1 + usize::from(within_window));
                for tx in &micro.transactions {
                    writes.insert(repo::key(repo::TRANSACTIONS, tx.hash().0), tx.encode());
                }
            }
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
                            writes.insert(repo::key(repo::LOCATIONS, tx.hash().0), hash.0.to_vec());
                        }
                    }
                }
            }
        }
        assert_eq!(selected.len(), 257);
        assert_eq!(
            selected.keys().copied().collect::<Vec<_>>(),
            (layout.first_key()..=layout.height).collect::<Vec<_>>()
        );
        assert_eq!(micros.len(), layout.microblocks);
        if layout.height == ANCHOR_HEIGHT {
            assert_eq!(micros[0].0, layout.first_key());
        }
        assert_eq!(stored.len(), 259 + layout.microblocks);
        assert_eq!(hash(&context["genesis_reference"]["hash"]), genesis);
        assert_eq!(context["genesis_reference"]["height"], 0);
        assert_eq!(
            context["lower_boundary_previous_block"]["height"],
            layout.first_key() - 1
        );
        assert_eq!(
            stored[&selected[&layout.first_key()]]
                .header()
                .common()
                .previous_hash,
            hash(&context["lower_boundary_previous_block"]["hash"]).0
        );
        assert_eq!(selected[&layout.height], anchor_hash);
        if let Some(keys) = context.get("selected_keys") {
            for row in keys.as_array().unwrap() {
                assert_eq!(
                    selected[&row["height"].as_u64().unwrap()],
                    hash(&row["hash"])
                );
            }
            assert_eq!(keys.as_array().unwrap().len(), selected.len());
        }
        let retention = repo::retention::State {
            epoch: 1,
            height: layout.height,
            floors: [layout.height; 8],
            phase: repo::retention::Phase::Cancelled,
            cursor: vec![],
            records: 0,
            nodes: 0,
            removed: 0,
            bytes: 0,
            pending: 0,
            scans: None,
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
        let entry_limit = if layout.height >= 11285 {
            6 * (259 + layout.microblocks)
                + transaction_entries
                + 3 * layout.counts.iter().sum::<usize>()
                + 16
        } else if matches!(
            layout.height,
            4188 | 4214
                | 4714
                | 5714
                | 6114
                | 6614
                | 6998
                | 9050
                | 9750
                | 10000
                | 10235
                | 10243
                | 10380
                | 10381
                | 10650
                | 10774
        ) {
            // At most six metadata/index entries per declared block, two per
            // signed transaction, and three Patricia nodes per raw leaf plus
            // fixed tree/status/event overhead. This is input-derived, not
            // an allowance inferred from the resulting writes map.
            let transactions = match layout.height {
                4188 => 3095,
                4214 => 3100,
                4714 => 2127,
                5714 => 25,
                6114 => 2505,
                6614 => 112,
                6998 => 1200,
                9050 => 1697,
                9750 => 69,
                10000 => 2029,
                10235 => 368,
                10243 => 957,
                10380 => 1473,
                10381 => 1555,
                10650 => 147,
                10774 => 1191,
                _ => unreachable!(),
            };
            // The boundary micros at 9978, 9986 and 10393 each contain one spend.
            let boundary_bodies = usize::from(matches!(layout.height, 10235 | 10243 | 10650));
            6 * (259 + layout.microblocks)
                + 2 * transactions
                + boundary_bodies
                + 3 * layout.counts.iter().sum::<usize>()
                + 16
        } else {
            10_000
        };
        assert!(writes.len() < entry_limit);
        // Count the final map so shared trie nodes and replaced entries
        // consume space once. History includes inline and indexed bodies.
        const PART_BYTES: usize = 16 * 1024 * 1024;
        let (mut trie, mut history) = (0usize, 0usize);
        for (key, value) in &writes {
            let part = if key[0] == repo::NODES {
                assert_eq!(key.len(), 33);
                &mut trie
            } else {
                &mut history
            };
            *part = part
                .checked_add(key.len())
                .and_then(|n| n.checked_add(value.len()))
                .expect("checkpoint byte count overflow");
        }
        let total = trie.checked_add(history).unwrap();
        // The checkpoint at 17437 is the first with a combined payload
        // above 16 MiB. Keep the earlier bound for the smaller fixtures.
        // Both parts still enter one synchronous batch in write_new.
        if total >= PART_BYTES {
            assert!(
                layout.height >= 17437 && trie < PART_BYTES && history < PART_BYTES,
                "oversized seed at {}: trie={trie} history={history} total={total}",
                layout.height
            );
            println!(
                "Checked seed {} trie bytes {trie} history bytes {history} total bytes {total}",
                layout.height
            );
        }
        Self {
            identity,
            anchor: anchor_hash,
            writes,
            context,
            anchor_roots: anchor_record.roots,
            anchor_leaves: raw["trees"].clone(),
            unsupported,
            layout,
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
            .zip(self.layout.counts)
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
        let mut locations = 0;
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
                let indexed = micro.header.common.height >= self.layout.first_key();
                assert_eq!(view.is_canonical(hash).unwrap(), indexed);
                if indexed {
                    micros += 1;
                } else {
                    assert_eq!(micro.header.common.height, self.layout.first_key() - 1);
                    if self.layout.height < 11285 {
                        assert_eq!(micro.transactions.len(), 1);
                    } else {
                        assert!(!micro.transactions.is_empty());
                    }
                }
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
                    let expected = indexed.then_some(hash);
                    locations += usize::from(indexed);
                    assert_eq!(view.location(tx.hash()).unwrap(), expected);
                    assert_eq!(view.client_location(tx.hash()).unwrap(), expected);
                }
            }
        }
        assert_eq!(micros, self.layout.microblocks);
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
                .prefix(&[repo::LOCATIONS], locations + 1)
                .unwrap()
                .len(),
            locations
        );
    }
}

impl Checked {
    pub(super) fn fixture_4132() -> Self {
        let captured = checked_json(
            "tests/fixtures/mainnet_checkpoint_4132.json",
            "490c4c1fa84043861cfd8b14d1ea0a55d8a387db91d5e42940fa5f17c0563918",
        );
        assert_eq!(
            captured["source_commit"],
            "fa2a6d714e7f94c5edb508f9e04dc27b491968c6"
        );
        let context = &captured["context"];
        let raw = &captured["raw"];
        assert_eq!(context["network"], "ae_mainnet");
        assert_eq!(raw["network"], "ae_mainnet");
        assert_eq!(context["selected_key_floor"], 3876);
        assert_eq!(context["selected_key_ceiling"], 4132);
        assert_eq!(context["state_floor"], 4132);
        assert_eq!(context["records_including_genesis_and_boundary"], 517);
        assert_eq!(context["context_microblocks"], 258);
        assert_eq!(context["context_transactions"], 2042);
        assert_eq!(context["historical_state_nodes_materialized"], false);
        // This fixed golden proof composes the independently tested earlier
        // continuation. It is not a general checkpoint-authentication scheme,
        // and does not parse or execute the whole genesis prefix again.
        let prior = checked_json(
            "tests/fixtures/mainnet_checkpoint_continuation.json",
            "c6832a7f19bdf14f40428582bb3201ae50c3ec0e12a5547747c87416739b18c4",
        );
        assert_eq!(prior["source_commit"], captured["source_commit"]);
        assert_eq!(prior["network"], context["network"]);
        assert_eq!(raw["trees"], prior["final_trees"]);
        let prior_rows = prior["rows"].as_array().unwrap();
        assert_eq!(prior_rows.len(), 339);
        let anchor = prior_rows.last().unwrap();
        for field in [
            "block",
            "hash",
            "height",
            "kind",
            "roots",
            "state",
            "cumulative_work",
            "fees",
            "fraud",
            "single_branch_fork_id",
        ] {
            assert_eq!(context["anchor"][field], anchor[field], "anchor {field}");
        }
        let genesis = genesis::header(Network::Mainnet).unwrap();
        let genesis_hash = genesis.hash().unwrap();
        assert_eq!(block(&context["genesis_reference"]).header(), genesis);
        let mut original = BTreeMap::new();
        let mut previous: Option<Block> = None;
        let mut work = number(&context["lower_boundary_previous_block"]["cumulative_work"]);
        let mut fees = number(&context["lower_boundary_previous_block"]["fees"]);
        let mut leader = hash(&context["lower_boundary_previous_block"]["hash"]);
        let mut tx_count = 0;
        let mut kinds = BTreeMap::new();
        let mut micro_count = 0;
        for row in std::iter::once(&context["lower_boundary_previous_block"])
            .chain(context["records"].as_array().unwrap())
        {
            let block = block(row);
            let h = block.hash().unwrap();
            let node_work = match &block {
                Block::Key(key) => Target(key.target).difficulty().unwrap(),
                Block::Micro(micro) => {
                    assert!(micro.proof.is_none());
                    0.into()
                }
            };
            if let Some(previous) = previous.as_ref() {
                assert_eq!(
                    block.header().common().previous_hash,
                    previous.hash().unwrap().0
                );
                assert_eq!(block.header().common().previous_key_hash, leader.0);
                work = work.add(&node_work);
                // Context contains Roma spends and three naming operations. Therefore
                // closed-generation gas fees are zero in this bounded proof.
                if matches!(previous, Block::Key(_)) {
                    fees = 0.into();
                }
                let height = previous.header().common().height;
                match &block {
                    Block::Key(key) => assert_eq!(key.common.height, height + 1),
                    Block::Micro(micro) => assert_eq!(micro.header.common.height, height),
                }
            } else {
                assert_eq!(block.header().common().height, 3875);
                assert!(matches!(block, Block::Key(_)));
                // Absolute boundary work is a pinned previous proof result;
                // only increments inside the declared window are recomputed.
            }
            match &block {
                Block::Key(_) => {
                    leader = h;
                    assert!(row["transactions"].as_array().unwrap().is_empty());
                }
                Block::Micro(micro) => {
                    micro_count += 1;
                    let signed = row["transactions"].as_array().unwrap();
                    assert_eq!(signed.len(), micro.transactions.len());
                    for (tx, captured) in micro.transactions.iter().zip(signed) {
                        assert_eq!(
                            tx.encode(),
                            ae_codec::api::decode_as(
                                ae_codec::api::ApiType::Transaction,
                                captured.as_str().unwrap(),
                            )
                            .unwrap()
                        );
                        let kind = match tx.transaction().view().kind() {
                            ae_tx::TransactionKind::Spend => "spend",
                            ae_tx::TransactionKind::NamePreclaim => "preclaim",
                            ae_tx::TransactionKind::NameClaim => "claim",
                            ae_tx::TransactionKind::NameUpdate => "update",
                            kind => panic!("unexpected context transaction: {kind:?}"),
                        };
                        *kinds.entry(kind).or_insert(0usize) += 1;
                        assert!(tx.transaction().view().layers().is_empty());
                        fees = fees.add(tx.transaction().view().fee());
                        tx_count += 1;
                    }
                }
            }
            assert_eq!(number(&row["cumulative_work"]), work);
            assert_eq!(number(&row["node_work"]), node_work);
            assert_eq!(number(&row["fees"]), fees);
            assert_eq!(row["fraud"], false);
            assert_eq!(hash(&row["single_branch_fork_id"]), genesis_hash);
            assert!(
                original
                    .insert(
                        h,
                        Original {
                            row: row.clone(),
                            block: block.clone(),
                            work: work.clone(),
                            node_work,
                        }
                    )
                    .is_none()
            );
            previous = Some(block);
        }
        assert_eq!((micro_count, tx_count), (258, 2042));
        assert_eq!(
            kinds,
            BTreeMap::from([
                ("spend", 2039),
                ("preclaim", 1),
                ("claim", 1),
                ("update", 1),
            ])
        );
        let row = &context["genesis_reference"];
        let Block::Key(key) = block(row) else {
            panic!("genesis key")
        };
        let node_work = Target(key.target).difficulty().unwrap();
        assert_eq!(number(&row["cumulative_work"]), node_work);
        assert_eq!(number(&row["node_work"]), node_work);
        assert_eq!(number(&row["fees"]), 0.into());
        assert!(
            original
                .insert(
                    genesis_hash,
                    Original {
                        row: row.clone(),
                        block: Block::Key(key),
                        work: node_work.clone(),
                        node_work,
                    }
                )
                .is_none()
        );
        assert_eq!(original.len(), 517);
        // All 340 previous proof rows are already in these 517 records. They
        // do not count as extra declared blocks or repeated state execution.
        for row in std::iter::once(&prior["anchor"]).chain(prior_rows) {
            let expected = &original[&hash(&row["hash"])].row;
            for field in [
                "block",
                "hash",
                "height",
                "kind",
                "roots",
                "state",
                "cumulative_work",
                "fees",
                "fraud",
                "single_branch_fork_id",
            ] {
                assert_eq!(expected[field], row[field], "prior proof {field}");
            }
        }
        let unsupported = block(&context["lower_boundary_previous_block"]);
        Self::materialize(
            context.clone(),
            raw.clone(),
            original,
            Layout {
                height: 4132,
                hash: "b323b1ce9b4b0a0887d01efe24a5cdaa8ffb68cc17ddc1a7035536117073561c",
                counts: [914, 0, 1, 0, 3, 0, 7, 0],
                microblocks: 258,
            },
            unsupported,
        )
    }
}

// The only nonempty context calls tree is authenticated by the independently
// executed4187 constructor fixture. Rebuild its exact trie and use production
// key-transition gas accounting; never write these old nodes into the seed DB.
fn context_call_gas(row: &J, prior: &BTreeMap<Hash256, &J>) -> Unsigned {
    let expected = roots(row).state.calls;
    let Some(source) = prior.get(&hash(&row["hash"])) else {
        assert!(expected.is_none());
        return 0.into();
    };
    let mut tree = Trie::<MemoryStore>::default();
    for (key, value) in super::continuation::pairs(&source["calls"]) {
        tree.put(&Nibbles::from_bytes(&key), Value::Bytes(value))
            .unwrap();
    }
    assert_eq!(tree.root_hash(), expected);
    let calls = ae_state::calls::Calls::from_root(expected, tree.store().clone()).unwrap();
    ae_chain::key::gas_fees(&calls, 1).unwrap()
}

impl Checked {
    pub(super) fn fixture_4188() -> Self {
        Self::fixture_post_aevm(4188)
    }

    pub(super) fn fixture_4214() -> Self {
        Self::fixture_post_aevm(4214)
    }

    pub(super) fn fixture_4714() -> Self {
        Self::fixture_post_aevm(4714)
    }

    pub(super) fn fixture_5214() -> Self {
        Self::fixture_post_aevm(5214)
    }

    pub(super) fn fixture_5714() -> Self {
        Self::fixture_post_aevm(5714)
    }

    pub(super) fn fixture_6114() -> Self {
        Self::fixture_post_aevm(6114)
    }

    pub(super) fn fixture_6614() -> Self {
        Self::fixture_post_aevm(6614)
    }

    pub(super) fn fixture_6998() -> Self {
        Self::fixture_post_aevm(6998)
    }

    // Only these fixed proof-backed test anchors are accepted.
    fn fixture_post_aevm(height: u64) -> Self {
        let (microblocks, transactions, anchor_fee, counts, anchor_hash) = match height {
            4188 => (
                821,
                3095,
                1_655_953u64,
                [918, 0, 1, 4, 3, 1, 7, 2],
                "b97b500cbaea6928b3f90d96acf8dc0e367ad0ffc7d9b1bc1ac1dd537a9905da",
            ),
            4214 => (
                826,
                3100,
                20_000u64,
                [918, 0, 1, 4, 4, 2, 10, 4],
                "d39cb156a23e1b9afe312539d81a5e865d4d21d11d11a8bd5d438d16e4d4a67f",
            ),
            4714 => (
                160,
                2127,
                0u64,
                [935, 0, 1, 4, 5, 6, 11, 12],
                "602b7dd985d703d993ce82488d556adc6ade6784f8e5801ab78d100886612dd2",
            ),
            5214 => (
                6,
                6,
                0u64,
                [950, 0, 1, 4, 5, 5, 10, 10],
                "5061188afc01c5d801efd07f8c20f66bc2a87bca2f96b0cc565b1bf6555d8185",
            ),
            5714 => (
                25,
                25,
                0u64,
                [962, 0, 1, 4, 5, 3, 10, 6],
                "c40babbf43abe2a9a08a612d35d38cd3ea594b55bd37fb52b957bc2f6ad78957",
            ),
            6114 => (
                754,
                2505,
                0u64,
                [965, 0, 1, 4, 8, 2, 17, 3],
                "d7e6dc699dde33ea341add3917510f734d6a7d1efc611c767b0f5558c8d78c45",
            ),
            6614 => (
                85,
                112,
                300_000u64,
                [987, 0, 1, 4, 9, 2, 18, 2],
                "ac46c7b403ed0b70bbf0e89f103cc4c785f1fcc7859ce4ef956f337ecc587d9f",
            ),
            6998 => (
                404,
                1200,
                0u64,
                [1912, 0, 1, 4, 10, 1, 19, 1],
                "9617bf689c3f10220d1fb2b45e964df56bebd0c9c572792f56f988aa9336b23f",
            ),
            _ => panic!("unsupported fixed checkpoint"),
        };
        let captured = if height == 6998 {
            checked_json(
                "tests/fixtures/mainnet_checkpoint_6998_anchor.json",
                "a803e286b44c792b00534ace95e08e730296fe3fd37a847a120c86252799daf7",
            )
        } else if height == 6614 {
            checked_json(
                "tests/fixtures/mainnet_checkpoint_6614_anchor.json",
                "177ac6df0c8a1cd4912c9fc0875dd6e18e01c47970bc8f08d2a494bc7719aa6d",
            )
        } else if height == 6114 {
            checked_json(
                "tests/fixtures/mainnet_checkpoint_6114_anchor.json",
                "8d41f8e0fef1458eacee33d9cfcbb8706c321995e3bce868e64b276f9e67a879",
            )
        } else if height == 5714 {
            checked_json(
                "tests/fixtures/mainnet_checkpoint_5714_anchor.json",
                "da4c040b1a5736f0c6e0e4e6e21d290253d22091f74bcb8e670fb398996f4136",
            )
        } else if height == 5214 {
            checked_json(
                "tests/fixtures/mainnet_checkpoint_5214_anchor.json",
                "6e4bc579d444ff7d5ed01182bcdddc8649548e38a6f99791a6ad2f448e2a60d2",
            )
        } else if height == 4714 {
            checked_json(
                "tests/fixtures/mainnet_checkpoint_4714_anchor.json",
                "e7c33ffde6db88d103de0d4f116210e9bace52570fa8d9efcf0630762b6a5bc0",
            )
        } else if height == 4214 {
            checked_json(
                "tests/fixtures/mainnet_checkpoint_4214.json",
                "eac8575ae5493401a5e66466766efb79e9724c189302bafe380e5244467215d0",
            )
        } else {
            checked_json(
                "tests/fixtures/mainnet_checkpoint_4188.json",
                "1e867456902aa9b159c7235b01856313ad9bd75730b3bc25de6f5855cfced4b8",
            )
        };
        assert_eq!(
            captured["source_commit"],
            "fa2a6d714e7f94c5edb508f9e04dc27b491968c6"
        );
        let context = &captured["context"];
        let raw = &captured["raw"];
        assert_eq!(context["network"], "ae_mainnet");
        assert_eq!(raw["network"], "ae_mainnet");
        if height >= 4714 {
            // The original exporter calls this anchor_hash. The required test
            // wrapper adds hash/header from the exact authenticated context.
            assert_eq!(raw["anchor_hash"], raw["hash"]);
            assert_eq!(raw["hash"], context["anchor"]["hash"]);
            assert_eq!(raw["header"], context["anchor"]["header"]);
        }
        assert_eq!(context["selected_key_floor"], height - 256);
        assert_eq!(context["selected_key_ceiling"], height);
        assert_eq!(context["state_floor"], height);
        assert_eq!(
            context["records_including_genesis_and_boundary"],
            259 + microblocks
        );
        assert_eq!(context["context_microblocks"], microblocks);
        assert_eq!(context["context_transactions"], transactions);
        assert_eq!(context["historical_state_nodes_materialized"], false);
        // This fixed golden proof composes the independently tested earlier
        // continuation. It is not a general checkpoint-authentication scheme,
        // and does not parse or execute the whole genesis prefix again.
        let prior = if height >= 4714 {
            // Compose only the immediately preceding proof. Including genesis,
            // the 4714/5214/5714/6114/6614/6998 anchors parse 664/510/529/1161/978/1112 records.
            let (mut prior, expected_snapshots) = if height == 6998 {
                (
                    checked_json(
                        "tests/fixtures/mainnet_checkpoint_6998.json",
                        "a105c46367922c95cb0963b18c92a8fe98b244f1a27ee49962a59e6a5efde206",
                    ),
                    3,
                )
            } else if height == 6614 {
                (
                    checked_json(
                        "tests/fixtures/mainnet_checkpoint_6614.json",
                        "bc1570bb7962be8706cbdcdbc8d393af6ca8f058f5300e131f25f873d6bbce08",
                    ),
                    21,
                )
            } else if height == 6114 {
                (
                    checked_json(
                        "tests/fixtures/mainnet_checkpoint_6114.json",
                        "a8b2ff3d8048348e436414837ad0fd73dd2f45690de74e5c46dd4d4ec8339bb7",
                    ),
                    10,
                )
            } else if height == 5714 {
                (
                    checked_json(
                        "tests/fixtures/mainnet_checkpoint_5714.json",
                        "b5cbe2128d18d14adb45d8f094eb7052f0d75abd73f3c71d81f6a41e3c72b2cd",
                    ),
                    5,
                )
            } else if height == 5214 {
                (
                    checked_json(
                        "tests/fixtures/mainnet_checkpoint_5214.json",
                        "f5003bfee0d16ec0e3dc48546b1aa58a5b405acc7126e11441c1e1a81741fb2d",
                    ),
                    4,
                )
            } else {
                (
                    checked_json(
                        "tests/fixtures/mainnet_checkpoint_4714.json",
                        "4ac85a5af68c932373188153da69acbe1064ea39cc002f1337fd56eb520e7795",
                    ),
                    15,
                )
            };
            let snapshots = prior["tree_snapshots"].as_array().unwrap().clone();
            assert_eq!(snapshots.len(), expected_snapshots);
            for row in prior["rows"].as_array_mut().unwrap() {
                let object = row.as_object_mut().unwrap();
                let index = object.remove("tree_snapshot").unwrap().as_u64().unwrap() as usize;
                let snapshot = snapshots[index].as_object().unwrap();
                assert_eq!(snapshot.len(), 5);
                for key in ["naming", "contracts", "calls", "channels", "oracles"] {
                    assert!(object.insert(key.into(), snapshot[key].clone()).is_none());
                }
            }
            prior
        } else {
            checked_json(
                "tests/fixtures/mainnet_checkpoint_aevm.json",
                "55c063c196b90986a4411806e26e71dc5da657eb86a3a3e1b934c58fcbe1a14c",
            )
        };
        assert_eq!(prior["source_commit"], captured["source_commit"]);
        assert_eq!(prior["network"], context["network"]);
        let oracle_prior = (height == 4214).then(|| {
            checked_json(
                "tests/fixtures/mainnet_checkpoint_oracles.json",
                "4043855e056a8149d086180f5d6c959ee781f75764fea3900660b2c5ff2b97f6",
            )
        });
        let anchor_proof = oracle_prior.as_ref().unwrap_or(&prior);
        assert_eq!(anchor_proof["source_commit"], captured["source_commit"]);
        assert_eq!(anchor_proof["network"], context["network"]);
        assert_eq!(raw["trees"], anchor_proof["final_trees"]);
        assert_eq!(
            prior["rows"].as_array().unwrap().len(),
            match height {
                4714 => 662,
                5214 => 508,
                5714 => 527,
                6114 => 1159,
                6614 => 976,
                6998 => 1110,
                _ => 619,
            }
        );
        let anchor_rows = anchor_proof["rows"].as_array().unwrap();
        assert_eq!(
            anchor_rows.len(),
            match height {
                4214 => 31,
                4714 => 662,
                5214 => 508,
                5714 => 527,
                6114 => 1159,
                6614 => 976,
                6998 => 1110,
                _ => 619,
            }
        );
        let anchor = anchor_rows.last().unwrap();
        for field in [
            "block",
            "hash",
            "height",
            "kind",
            "roots",
            "state",
            "cumulative_work",
            "fees",
            "fraud",
            "single_branch_fork_id",
        ] {
            assert_eq!(context["anchor"][field], anchor[field], "anchor {field}");
        }
        let genesis = genesis::header(Network::Mainnet).unwrap();
        let genesis_hash = genesis.hash().unwrap();
        assert_eq!(block(&context["genesis_reference"]).header(), genesis);
        let mut call_rows: BTreeMap<Hash256, &J> = BTreeMap::new();
        for proof in std::iter::once(&prior).chain(oracle_prior.iter()) {
            for row in std::iter::once(&proof["anchor"]).chain(proof["rows"].as_array().unwrap()) {
                if let Some(previous) = call_rows.insert(hash(&row["hash"]), row) {
                    // The oracle anchor is the same actual closing 4188 row.
                    for field in [
                        "block",
                        "hash",
                        "height",
                        "kind",
                        "roots",
                        "state",
                        "cumulative_work",
                        "fees",
                        "fraud",
                        "single_branch_fork_id",
                        "calls",
                    ] {
                        assert_eq!(previous[field], row[field], "overlapping proof {field}");
                    }
                }
            }
        }
        assert_eq!(
            call_rows.len(),
            match height {
                4214 => 651,
                4714 => 663,
                5214 => 509,
                5714 => 528,
                6114 => 1160,
                6614 => 977,
                6998 => 1111,
                _ => 620,
            }
        );
        let mut previous_gas = Unsigned::from(0u64);
        let mut total_context_gas = Unsigned::from(0u64);
        let mut original = BTreeMap::new();
        let mut previous: Option<Block> = None;
        let mut work = number(&context["lower_boundary_previous_block"]["cumulative_work"]);
        let mut fees = number(&context["lower_boundary_previous_block"]["fees"]);
        let mut leader = hash(&context["lower_boundary_previous_block"]["hash"]);
        let mut tx_count = 0;
        let mut kinds = BTreeMap::new();
        let mut micro_count = 0;
        for row in std::iter::once(&context["lower_boundary_previous_block"])
            .chain(context["records"].as_array().unwrap())
        {
            let block = block(row);
            let h = block.hash().unwrap();
            let node_work = match &block {
                Block::Key(key) => Target(key.target).difficulty().unwrap(),
                Block::Micro(micro) => {
                    assert!(micro.proof.is_none());
                    0.into()
                }
            };
            if let Some(previous) = previous.as_ref() {
                assert_eq!(
                    block.header().common().previous_hash,
                    previous.hash().unwrap().0
                );
                assert_eq!(block.header().common().previous_key_hash, leader.0);
                work = work.add(&node_work);
                // Exact prior call leaves authenticate the constructor gas settled at4188.
                // Only metadata is checked; historical full state stays unavailable.
                if matches!(previous, Block::Key(_)) {
                    fees = 0.into();
                }
                let previous_height = previous.header().common().height;
                match &block {
                    Block::Key(key) => assert_eq!(key.common.height, previous_height + 1),
                    Block::Micro(micro) => assert_eq!(micro.header.common.height, previous_height),
                }
            } else {
                assert_eq!(block.header().common().height, height - 257);
                assert!(matches!(block, Block::Key(_)));
                // Absolute boundary work is a pinned previous proof result;
                // only increments inside the declared window are recomputed.
            }
            match &block {
                Block::Key(_) => {
                    fees = fees.add(&previous_gas);
                    leader = h;
                    assert!(row["transactions"].as_array().unwrap().is_empty());
                }
                Block::Micro(micro) => {
                    micro_count += 1;
                    let signed = row["transactions"].as_array().unwrap();
                    assert_eq!(signed.len(), micro.transactions.len());
                    for (tx, captured) in micro.transactions.iter().zip(signed) {
                        assert_eq!(
                            tx.encode(),
                            ae_codec::api::decode_as(
                                ae_codec::api::ApiType::Transaction,
                                captured.as_str().unwrap(),
                            )
                            .unwrap()
                        );
                        let kind = match tx.transaction().view().kind() {
                            ae_tx::TransactionKind::Spend => "spend",
                            ae_tx::TransactionKind::NamePreclaim => "preclaim",
                            ae_tx::TransactionKind::NameClaim => "claim",
                            ae_tx::TransactionKind::NameUpdate => "update",
                            ae_tx::TransactionKind::OracleRegister => "register",
                            ae_tx::TransactionKind::OracleExtend => "extend",
                            ae_tx::TransactionKind::ContractCreate => "create",
                            ae_tx::TransactionKind::OracleQuery if height != 4188 => "query",
                            ae_tx::TransactionKind::OracleResponse if height != 4188 => "response",
                            kind => panic!("unexpected context transaction: {kind:?}"),
                        };
                        *kinds.entry(kind).or_insert(0usize) += 1;
                        assert!(tx.transaction().view().layers().is_empty());
                        fees = fees.add(tx.transaction().view().fee());
                        tx_count += 1;
                    }
                }
            }
            assert_eq!(number(&row["cumulative_work"]), work);
            assert_eq!(number(&row["node_work"]), node_work);
            assert_eq!(number(&row["fees"]), fees);
            assert_eq!(row["fraud"], false);
            assert_eq!(hash(&row["single_branch_fork_id"]), genesis_hash);
            assert!(
                original
                    .insert(
                        h,
                        Original {
                            row: row.clone(),
                            block: block.clone(),
                            work: work.clone(),
                            node_work,
                        }
                    )
                    .is_none()
            );
            previous_gas = context_call_gas(row, &call_rows);
            total_context_gas = total_context_gas.add(&previous_gas);
            previous = Some(block);
        }
        assert_eq!((micro_count, tx_count), (microblocks, transactions));
        // The later windows have no calls. The earlier 193 constructor gas is
        // already settled in its authenticated prior anchor, not added again.
        assert_eq!(
            total_context_gas,
            if height >= 4714 { 0.into() } else { 193.into() }
        );
        assert_eq!(fees, anchor_fee.into());
        let mut expected_kinds = BTreeMap::from([
            ("spend", 3089),
            ("preclaim", 1),
            ("claim", 1),
            ("update", 1),
            ("register", 1),
            ("extend", 1),
            ("create", 1),
        ]);
        if height == 4214 {
            for kind in ["preclaim", "claim", "update", "query", "response"] {
                *expected_kinds.entry(kind).or_default() += 1;
            }
        }
        if height == 4714 {
            expected_kinds = BTreeMap::from([
                ("spend", 2115),
                ("preclaim", 1),
                ("claim", 1),
                ("update", 1),
                ("register", 2),
                ("extend", 3),
                ("query", 2),
                ("response", 2),
            ]);
        }
        if height == 5214 {
            expected_kinds = BTreeMap::from([("spend", 6)]);
        }
        if height == 5714 {
            expected_kinds = BTreeMap::from([("spend", 25)]);
        }
        if height == 6114 {
            expected_kinds = BTreeMap::from([
                ("spend", 2498),
                ("preclaim", 3),
                ("claim", 2),
                ("update", 2),
            ]);
        }
        if height == 6614 {
            expected_kinds = BTreeMap::from([("spend", 112)]);
        }
        if height == 6998 {
            expected_kinds = BTreeMap::from([("spend", 1199), ("preclaim", 1)]);
        }
        assert_eq!(kinds, expected_kinds);
        let row = &context["genesis_reference"];
        let Block::Key(key) = block(row) else {
            panic!("genesis key")
        };
        let node_work = Target(key.target).difficulty().unwrap();
        assert_eq!(number(&row["cumulative_work"]), node_work);
        assert_eq!(number(&row["node_work"]), node_work);
        assert_eq!(number(&row["fees"]), 0.into());
        assert!(
            original
                .insert(
                    genesis_hash,
                    Original {
                        row: row.clone(),
                        block: Block::Key(key),
                        work: node_work.clone(),
                        node_work,
                    }
                )
                .is_none()
        );
        assert_eq!(original.len(), 259 + microblocks);
        // Earlier anchors contain every prior proof row. For later anchors,
        // all non-genesis context records are a subset of the previous proof.
        // Count that full proof plus genesis;
        // no unsupported old state is materialized from those commitments.
        let comparisons: Vec<(&J, &J)> = if height >= 4714 {
            assert_eq!(original.len(), 259 + microblocks);
            assert_eq!(
                prior["counts"]["continuation_transactions"],
                match height {
                    5714 => 27,
                    6114 => 2517,
                    6614 => 2198,
                    6998 => 1883,
                    5214 => 8,
                    _ => 2129,
                }
            );
            original
                .iter()
                .filter(|(h, _)| **h != genesis_hash)
                .map(|(h, source)| (&source.row, *call_rows.get(h).unwrap()))
                .collect()
        } else {
            call_rows
                .values()
                .map(|row| (&original[&hash(&row["hash"])].row, *row))
                .collect()
        };
        for (expected, row) in comparisons {
            for field in [
                "block",
                "hash",
                "height",
                "kind",
                "roots",
                "state",
                "cumulative_work",
                "fees",
                "fraud",
                "single_branch_fork_id",
            ] {
                assert_eq!(expected[field], row[field], "prior proof {field}");
            }
        }
        let unsupported = block(&context["lower_boundary_previous_block"]);
        Self::materialize(
            context.clone(),
            raw.clone(),
            original,
            Layout {
                height,
                hash: anchor_hash,
                counts,
                microblocks,
            },
            unsupported,
        )
    }
}
