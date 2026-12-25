use super::*;
use ae_state::names::{Commitment, Name, Names, hashing};
use ae_trie::NodeReader;
use ae_tx::{NameOperation, TransactionLeaf};
use std::collections::BTreeSet;

type Leaves = BTreeMap<Vec<u8>, Vec<u8>>;

fn build(leaves: &Leaves) -> Trie {
    let mut tree = Trie::new(MemoryStore::default());
    for (key, raw) in leaves {
        tree.put(&Nibbles::from_bytes(key), Value::Bytes(raw.clone()))
            .unwrap();
    }
    tree
}

// The fixture hashes ordered, length-prefixed key/value pairs. Preserve
// the distinction between a consumed marker and a removed live commitment.
fn append_pair(buf: &mut Vec<u8>, key: &[u8], value: &[u8]) {
    for part in [key, value] {
        buf.extend_from_slice(&u32::try_from(part.len()).unwrap().to_be_bytes());
        buf.extend_from_slice(part);
    }
}

fn removed_pairs(before: &continuation::Pairs, after: &continuation::Pairs) -> Hash256 {
    let mut kept = after.iter().peekable();
    let mut removed = Vec::new();
    for (key, value) in before {
        if kept.peek().is_some_and(|pair| pair.0 == *key) {
            assert_eq!(kept.next().unwrap().1, *value);
        } else {
            append_pair(&mut removed, key, value);
        }
    }
    // Pruning can only delete entries. Remaining keys and values must
    // occur in the same order on both sides of the key block.
    assert!(kept.next().is_none());
    ae_crypto::blake2b_256(&removed)
}

fn claimed_pairs(main: &continuation::Pairs, keys: &[u8], count: usize) -> Hash256 {
    assert_eq!(keys.len(), count * 32);
    let mut claimed = Vec::new();
    for key in keys.chunks_exact(32) {
        let pos = main.binary_search_by(|p| p.0.as_slice().cmp(key)).unwrap();
        append_pair(&mut claimed, key, &main[pos].1);
    }
    ae_crypto::blake2b_256(&claimed)
}

// Apply the Roma name operations outside the transaction executor. The
// independently pinned expiry root matters even when the main tree is
// unchanged, e.g. height 16921 after the liu.test commitment was consumed.
pub(in super::super) struct History {
    state: Names,
    seen: BTreeSet<[u8; 32]>,
    changed: Vec<[u8; 32]>,
    counts: [usize; 3],
}
impl History {
    pub(in super::super) fn new(main: &Leaves, cache: &Leaves) -> Self {
        let main = build(main);
        let cache = build(cache);
        let state = Names::from_roots(
            main.root_hash(),
            cache.root_hash(),
            main.into_store(),
            cache.into_store(),
        )
        .unwrap();
        Self {
            state,
            seen: BTreeSet::new(),
            changed: Vec::new(),
            counts: [0; 3],
        }
    }
    pub(in super::super) fn apply(&mut self, block: &Block, row: &J) {
        let height = block.header().common().height;
        self.changed.clear();
        match block {
            Block::Key(_) => {
                assert!(
                    self.state
                        .prune(height, ae_protocol::Protocol::Roma)
                        .unwrap()
                        .is_empty()
                );
            }
            Block::Micro(micro) => {
                for signed in &micro.transactions {
                    let TransactionLeaf::Name(tx) = signed.transaction().leaf() else {
                        continue;
                    };
                    let owner = tx.account();
                    match tx.operation() {
                        NameOperation::Preclaim { commitment } => {
                            self.counts[0] += 1;
                            self.seen.insert(*commitment);
                            self.changed.push(*commitment);
                            let c =
                                Commitment::new(*commitment, owner, 300u64.into(), height.into());
                            self.state.insert_commitment(&c).unwrap();
                        }
                        NameOperation::Claim {
                            name,
                            salt,
                            name_fee: None,
                        } => {
                            self.counts[1] += 1;
                            assert!(name.is_ascii() && name.ends_with(b".test"));
                            let key = hashing::commitment_hash(name, salt).unwrap().0;
                            let c = self.state.commitment(key).unwrap().unwrap();
                            assert_eq!(c.owner.value, owner.0);
                            assert!(
                                c.created.to_u64().unwrap() < height
                                    && c.expires_by.to_u64().unwrap() >= height
                            );
                            self.state.delete_commitment(key).unwrap();
                            let id = hashing::name_hash(name).0;
                            assert!(self.state.name(id).unwrap().is_none());
                            self.state
                                .enter_name(&Name::new(id, owner, (height + 50_000).into()))
                                .unwrap();
                            self.changed.extend([key, id]);
                        }
                        NameOperation::Update {
                            name,
                            name_ttl,
                            client_ttl,
                            pointers,
                        } => {
                            self.counts[2] += 1;
                            let mut n = self.state.name(*name).unwrap().unwrap();
                            assert_eq!(n.owner.value, owner.0);
                            n.expires_by = name_ttl.add(&height.into());
                            n.client_ttl = client_ttl.clone();
                            n.pointers = pointers.clone();
                            self.state.enter_name(&n).unwrap();
                            self.changed.push(*name);
                        }
                        unexpected => panic!("unexpected Roma operation {unexpected:?}"),
                    }
                }
            }
        }
        let expected = roots(row);
        assert_eq!(self.state.root_hash(), expected.state.names);
        assert_eq!(self.state.cache_root_hash(), expected.names);
    }

    pub(in super::super) fn check<S: NodeReader, C: NodeReader>(
        &self,
        before: &Names<S, C>,
        stored: &Names<S, C>,
        i: usize,
        history: &J,
    ) {
        assert_eq!(stored.root_hash(), self.state.root_hash());
        assert_eq!(stored.cache_root_hash(), self.state.cache_root_hash());
        for key in &self.changed {
            let path = Nibbles::from_bytes(key);
            assert_eq!(
                stored.tree().get(&path).unwrap(),
                self.state.tree().get(&path).unwrap()
            );
        }
        // Read full raw pairs at the sampled lifecycle boundaries and
        // every cache sweep. Avoid rescanning thousands of unchanged
        // expiry entries for each intervening payment.
        let sweep = history["prunes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|v| v["row"] == i);
        if sweep.is_some()
            || history["samples"]
                .as_array()
                .unwrap()
                .iter()
                .any(|v| *v == i)
        {
            let main = continuation::entries(stored.tree());
            let cache = continuation::entries(stored.cache());
            assert_eq!(main, continuation::entries(self.state.tree()));
            assert_eq!(cache, continuation::entries(self.state.cache()));
            if let Some(event) = sweep {
                let prior = continuation::entries(before.tree());
                let prior_cache = continuation::entries(before.cache());
                let removed = prior.len() - main.len();
                let expired = prior_cache.len() - cache.len();
                assert_eq!(event["removed"], removed);
                assert_eq!(event["expired"], expired);
                if let Some(raw) = event.get("raw") {
                    assert_eq!(removed_pairs(&prior, &main), hash(&raw["removed_names"]));
                    assert_eq!(
                        removed_pairs(&prior_cache, &cache),
                        hash(&raw["removed_cache"])
                    );
                    // Each stale marker corresponds to an already claimed
                    // name. Check its serialized record against the original.
                    let keys = bytes(&raw["keys"]);
                    assert_eq!(
                        claimed_pairs(&main, &keys, expired - removed),
                        hash(&raw["claimed"])
                    );
                }
            }
        }
        for change in history["early"].as_array().unwrap() {
            if change["created"] == i
                || change["row"] == i
                || change["row"] == i + 1
                || change["expires"] == i
                || change["expires"] == i + 1
            {
                check_replacements(stored, i, history);
                break;
            }
        }
    }

    pub(in super::super) fn finish(self, history: &J) -> (Leaves, Leaves) {
        let [preclaims, claims, updates] = self.counts;
        assert_eq!(history["preclaims"], preclaims);
        assert_eq!(history["claims"], claims);
        assert_eq!(history["locked"], claims * 3);
        assert_eq!(history["updates"], updates);
        assert_eq!(history["reused"], preclaims - self.seen.len());
        let main = continuation::entries(self.state.tree());
        let cache = continuation::entries(self.state.cache());
        assert_eq!(history["names"], main.len());
        assert_eq!(history["cache"], cache.len());
        (BTreeMap::from_iter(main), BTreeMap::from_iter(cache))
    }
}

// The original and replacement preclaims have the same hash. Only the
// old deadline is consumed when it deletes the replacement early.
pub(in super::super) fn check_replacements<S: NodeReader, C: NodeReader>(
    stored: &Names<S, C>,
    i: usize,
    history: &J,
) {
    for event in history["early"].as_array().unwrap() {
        if i < usize::try_from(event["created"].as_u64().unwrap()).unwrap() {
            continue;
        }
        let present = i < usize::try_from(event["row"].as_u64().unwrap()).unwrap();
        let leaf = stored
            .tree()
            .get(&Nibbles::from_bytes(&bytes(&event["key"])))
            .unwrap();
        assert_eq!(leaf, present.then(|| Value::Bytes(bytes(&event["before"]))));
        // The second deadline removes a cache entry even when the
        // commitment already disappeared in an earlier generation.
        // Neither deadline removes the separately claimed name.
        if let Some(name) = event.get("name") {
            let claim = stored
                .tree()
                .get(&Nibbles::from_bytes(&bytes(name)))
                .unwrap();
            assert_eq!(claim, Some(Value::Bytes(bytes(&event["record"]))));
        }
        let pending = event["expires"]
            .as_u64()
            .is_none_or(|row| i < usize::try_from(row).unwrap());
        for (part, exists) in [("old", present), ("new", pending)] {
            if part == "old" && event["row"] == 0 {
                // Already consumed in the preceding checkpoint.
                assert!(event.get("old").is_none());
                continue;
            }
            let value = stored
                .cache()
                .get(&Nibbles::from_bytes(&bytes(&event[part])))
                .unwrap();
            assert_eq!(value, exists.then(|| Value::Bytes(vec![0])));
        }
    }
}
