use ae_trie::{Error, MemoryStore, Nibbles, NodeReader, Trie, Value};
use ae_types::Hash256;
use std::cell::Cell;

fn path(digits: &[u8]) -> Nibbles {
    Nibbles::new(digits.to_vec()).unwrap()
}

#[test]
fn cursor_matches_independent_walks_across_prefixes_and_inline_nodes() {
    let mut trie = Trie::default();
    let keys = [
        vec![0, 1, 2],
        vec![0, 1, 2, 3],
        vec![0, 1, 2, 4],
        vec![0, 1, 3],
        vec![1, 0, 0, 0, 0, 0, 1],
        vec![1, 0, 0, 0, 0, 0, 2],
        vec![2],
        vec![2, 1],
        vec![3; 145],
    ];
    for (i, key) in keys.iter().enumerate() {
        let value = match i % 3 {
            0 => Value::Bytes(vec![1; 96]),
            1 => Value::List(vec![Value::Bytes(vec![3])]),
            _ => Value::Bytes(vec![2]),
        };
        trie.put(&path(key), value).unwrap();
    }
    let mut paths = vec![path(&[])];
    for key in &keys {
        for end in 1..=key.len() {
            paths.push(path(&key[..end]));
            let mut other = key[..end].to_vec();
            other[end - 1] ^= 1;
            paths.push(path(&other));
        }
        let mut child = key.clone();
        child.push(5);
        paths.push(path(&child));
    }
    let mut lookup = trie.lookup_cursor();
    for key in paths.iter().chain(paths.iter().rev()) {
        let value = trie.get(key).unwrap();
        assert_eq!(lookup(key).unwrap(), value);
        assert_eq!(trie.lookup_with_proof(key).unwrap().0, value);
    }
}

struct Counting {
    store: MemoryStore,
    reads: Cell<usize>,
    available: Cell<bool>,
    verify: bool,
}
impl NodeReader for Counting {
    fn node(&self, hash: &Hash256) -> Result<Option<Vec<u8>>, Error> {
        self.reads.set(self.reads.get() + 1);
        if !self.available.get() {
            return Err(Error::Backend("offline".into()));
        }
        self.store.node(hash)
    }
    fn verify_node_hashes(&self) -> bool {
        self.verify
    }
}

#[test]
fn cursor_caches_only_proven_absence_within_a_single_snapshot() {
    let mut trie = Trie::default();
    for digit in [1, 2] {
        trie.put(&path(&[1, 2, digit]), Value::Bytes(vec![digit; 64]))
            .unwrap();
    }
    let root = trie.root_hash();
    for verify in [true, false] {
        let view = Trie::from_root_lazy(
            root,
            Counting {
                store: trie.store().clone(),
                reads: Cell::new(0),
                available: Cell::new(false),
                verify,
            },
        );
        let mut get = view.lookup_cursor();
        let store = view.store();
        assert!(matches!(get(&path(&[1, 3])), Err(Error::Backend(_))));
        store.available.set(true);
        assert_eq!(get(&path(&[1, 3])), Ok(None));
        assert_eq!(store.reads.get(), 2);
        assert_eq!(get(&path(&[1, 3, 1])), Ok(None));
        assert_eq!(store.reads.get(), if verify { 2 } else { 3 });
        // A short key ending inside an extension or at a valueless
        // branch cannot exclude a descendant of that key.
        assert_eq!(get(&path(&[1])), Ok(None));
        assert_eq!(get(&path(&[1, 2])), Ok(None));
        assert_eq!(get(&path(&[1, 2, 1])), Ok(Some(Value::Bytes(vec![1; 64]))));
        assert_eq!(get(&path(&[1, 2, 3])), Ok(None));
        let before = store.reads.get();
        assert_eq!(get(&path(&[1, 2, 3, 4])), Ok(None));
        assert_eq!(store.reads.get() == before, verify);
        store.available.set(false);
        assert!(matches!(get(&path(&[1, 2, 2])), Err(Error::Backend(_))));
    }
    trie.put(&path(&[1, 3, 1]), Value::Bytes(vec![4])).unwrap();
    assert_eq!(
        trie.lookup_cursor()(&path(&[1, 3, 1])),
        Ok(Some(Value::Bytes(vec![4])))
    );
}
