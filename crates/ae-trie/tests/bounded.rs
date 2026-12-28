use ae_trie::{Error, IteratorOptions, Nibbles, Overlay, OverlayLimits, Trie, Value};

#[test]
fn unchanged_inserts_and_deletes_use_no_overlay_budget() {
    let key = |path: &[u8]| Nibbles::new(path.to_vec()).unwrap();
    let prefix = key(&[1, 2]);
    let left = key(&[1, 2, 3, 4]);
    let right = key(&[1, 2, 5, 6]);
    let tiny = Value::Bytes(vec![7]);
    let large = Value::List(vec![Value::Bytes(vec![8; 64])]);
    let mut source = Trie::default();
    let readonly = |source: &Trie| {
        let store = Overlay::new(source.store().clone(), OverlayLimits { nodes: 0, bytes: 0 });
        Trie::from_root(source.root_hash(), store).unwrap()
    };

    // A short root is stored by hash even if its encoding would fit inline.
    source.put(&left, tiny.clone()).unwrap();
    let mut leaf = readonly(&source);
    leaf.put(&left, tiny.clone()).unwrap();
    leaf.delete(&right).unwrap();
    assert_eq!(leaf.root_hash(), source.root_hash());
    // Removing the last key changes the root without writing a new node.
    leaf.delete(&left).unwrap();
    assert_eq!(leaf.root_hash(), None);
    assert!(leaf.store().pending().is_empty());

    source.put(&right, large.clone()).unwrap();
    let mut tree = readonly(&source);
    tree.put(&left, tiny.clone()).unwrap();
    tree.put(&right, large.clone()).unwrap();
    // Stop at an empty branch value, an empty child, a mismatching leaf
    // and a mismatching extension, respectively.
    for missing in [&prefix, &key(&[1, 2, 0]), &key(&[1, 2, 3]), &key(&[1])] {
        tree.delete(missing).unwrap();
        tree.put(missing, Value::empty()).unwrap();
    }
    assert_eq!(tree.root_hash(), source.root_hash());
    assert!(tree.store().pending().is_empty());

    source.put(&prefix, large.clone()).unwrap();
    let mut branch = readonly(&source);
    branch.put(&prefix, large.clone()).unwrap();
    assert_eq!(branch.put(&prefix, tiny), Err(Error::ResourceLimit));
    assert_eq!(branch.delete(&left), Err(Error::ResourceLimit));
    assert_eq!(branch.get(&prefix).unwrap(), Some(large));
    assert_eq!(branch.root_hash(), source.root_hash());
    assert!(branch.store().pending().is_empty());
}

#[test]
fn traversal_key_limit_errors_on_leaves_extensions_and_branches_without_partial_end() {
    for keys in [
        vec![vec![1; 3]],
        vec![vec![1, 1, 0], vec![1, 1, 2]],
        vec![vec![1], vec![1, 0]],
    ] {
        let mut tree = Trie::default();
        for key in &keys {
            tree.put(&Nibbles::new(key.clone()).unwrap(), Value::Bytes(vec![42]))
                .unwrap();
        }
        assert_eq!(tree.iter().count(), keys.len());
        let mut bounded = tree.iter().with_key_limit(1);
        assert_eq!(bounded.next(), Some(Err(Error::ResourceLimit)));
        assert_eq!(bounded.next(), None);
        assert!(tree.iter().with_key_limit(3).all(|r| r.is_ok()));
    }
    let mut tree = Trie::default();
    assert_eq!(tree.iter().with_key_limit(0).next(), None);
    tree.put(&Nibbles::new(vec![1, 2]).unwrap(), Value::Bytes(vec![1]))
        .unwrap();
    assert!(
        tree.iter_with_options(IteratorOptions {
            max_nibbles: Some(1),
            ..Default::default()
        })
        .next()
        .is_none()
    );
    assert_eq!(
        tree.iter().with_key_limit(1).next(),
        Some(Err(Error::ResourceLimit))
    );
}

#[test]
fn insert_if_absent_checks_branch_values_and_leaves_in_one_pass() {
    use ae_trie::{MemoryStore, NodeReader, NodeWriter};
    use ae_types::Hash256;
    use std::cell::Cell;

    #[derive(Default)]
    struct Count {
        store: MemoryStore,
        reads: Cell<usize>,
        writes: usize,
    }
    impl NodeReader for Count {
        fn node(&self, h: &Hash256) -> Result<Option<Vec<u8>>, Error> {
            self.reads.set(self.reads.get() + 1);
            self.store.node(h)
        }
    }
    impl NodeWriter for Count {
        fn put_node(&mut self, h: Hash256, bytes: Vec<u8>) -> Result<(), Error> {
            self.writes += 1;
            self.store.put_node(h, bytes)
        }
    }

    let mut tree = Trie::new(Count::default());
    let mut expected = Trie::new(Count::default());
    let key = |path: &[u8]| Nibbles::new(path.to_vec()).unwrap();
    let paths: [&[u8]; 6] = [
        &[1, 2, 3, 4],
        &[1, 2, 5, 6],
        &[1, 2],
        &[1, 2, 5],
        &[1, 2, 5, 6, 7],
        &[2],
    ];
    let value = Value::Bytes(vec![1; 64]);
    for path in paths {
        let k = key(path);
        // A split may also resolve an inline child. Compare with a plain
        // write, which performs that same work without a lookup first.
        expected.store().reads.set(0);
        expected.put(&k, value.clone()).unwrap();
        tree.store().reads.set(0);
        assert!(tree.insert_if_absent(&k, value.clone()).unwrap());
        assert_eq!(tree.store().reads.get(), expected.store().reads.get());
        assert_eq!(tree.root_hash(), expected.root_hash());
    }
    let writes = tree.store().writes;
    for path in paths {
        for duplicate in [value.clone(), Value::Bytes(vec![2]), Value::empty()] {
            assert!(!tree.insert_if_absent(&key(path), duplicate).unwrap());
        }
    }
    assert!(
        tree.insert_if_absent(&key(&[1, 2, 4]), Value::empty())
            .unwrap()
    );
    assert_eq!(
        tree.insert_if_absent(&key(&[]), value),
        Err(Error::EmptyKey)
    );
    assert_eq!(tree.store().writes, writes);
    assert_eq!(tree.root_hash(), expected.root_hash());

    let store = Overlay::new(
        expected.store().store.clone(),
        OverlayLimits { nodes: 0, bytes: 0 },
    );
    let mut limited = Trie::from_root(expected.root_hash(), store).unwrap();
    assert!(
        !limited
            .insert_if_absent(&key(&[1, 2]), Value::Bytes(vec![3]))
            .unwrap()
    );
    assert_eq!(
        limited.insert_if_absent(&key(&[1, 3]), Value::Bytes(vec![4])),
        Err(Error::ResourceLimit)
    );
    assert_eq!(limited.root_hash(), expected.root_hash());
}

#[test]
fn splits_only_read_the_old_path_and_shortened_extension_child() {
    use ae_trie::{MemoryStore, NodeReader, NodeWriter};
    use ae_types::Hash256;
    use std::cell::Cell;

    struct Budget {
        store: MemoryStore,
        remaining: Cell<usize>,
    }
    impl NodeReader for Budget {
        fn node(&self, h: &Hash256) -> Result<Option<Vec<u8>>, Error> {
            let left = self
                .remaining
                .get()
                .checked_sub(1)
                .ok_or(Error::ResourceLimit)?;
            self.remaining.set(left);
            self.store.node(h)
        }
    }
    impl NodeWriter for Budget {
        fn put_node(&mut self, h: Hash256, bytes: Vec<u8>) -> Result<(), Error> {
            self.store.put_node(h, bytes)
        }
    }

    let key = |path: &[u8]| Nibbles::new(path.to_vec()).unwrap();
    let left = key(&[1, 2]);
    let right = key(&[1, 3]);
    let other = key(&[2, 5]);
    for split_extension in [false, true] {
        let mut source = Trie::default();
        source.put(&left, Value::Bytes(vec![7])).unwrap();
        if split_extension {
            // Removing the extension must restore its short child inline.
            source.put(&right, Value::Bytes(vec![8])).unwrap();
        }
        let reads = if split_extension { 2 } else { 1 };
        for value in [Value::Bytes(vec![9]), Value::Bytes(vec![9; 64])] {
            // Inserting in a different order avoids splitting the extension.
            let mut expected = Trie::default();
            expected.put(&other, value.clone()).unwrap();
            expected.put(&left, Value::Bytes(vec![7])).unwrap();
            if split_extension {
                expected.put(&right, Value::Bytes(vec![8])).unwrap();
            }
            for insert in [false, true] {
                let store = Budget {
                    store: source.store().clone(),
                    remaining: Cell::new(reads - 1),
                };
                let mut tree = Trie::from_root_lazy(source.root_hash(), store);
                assert_eq!(tree.put(&other, value.clone()), Err(Error::ResourceLimit));
                assert_eq!(tree.root_hash(), source.root_hash());
                tree.store().remaining.set(reads);
                if insert {
                    assert!(tree.insert_if_absent(&other, value.clone()).unwrap());
                } else {
                    tree.put(&other, value.clone()).unwrap();
                }
                assert_eq!(tree.store().remaining.get(), 0);
                assert_eq!(tree.root_hash(), expected.root_hash());
            }
        }
    }
}
