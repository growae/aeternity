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
