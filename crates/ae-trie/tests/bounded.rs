use ae_trie::{Error, IteratorOptions, Nibbles, Trie, Value};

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
