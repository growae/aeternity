use ae_state::transport::{Error, Limits, Proof, proof::ProofRange};
use ae_trie::{Nibbles, Trie, Value};
use ae_types::Hash256;

const KEYS: [&[u8]; 5] = [b"a", b"ab", b"abc", b"ad", b"b"];
fn tree() -> Trie {
    let mut tree = Trie::default();
    for (i, key) in KEYS.iter().enumerate() {
        tree.put(
            &Nibbles::from_bytes(key),
            Value::Bytes(vec![1 + i as u8; 48]),
        )
        .unwrap();
    }
    tree
}

#[test]
fn proof_ranges_exclude_cursor_and_use_nibbles_for_path_length() {
    let tree = tree();
    let mut p = Proof::new(tree.root_hash().unwrap());
    for key in KEYS.into_iter().rev() {
        p.add(key, &tree, Limits::default()).unwrap();
    }
    let view = p.view(Limits::default()).unwrap();
    let keys = |start: &[u8], range| {
        view.iterator_from(start, range)
            .unwrap()
            .map(|r| r.unwrap().0)
            .collect::<Vec<_>>()
    };
    assert_eq!(keys(b"", ProofRange::All), KEYS);
    assert_eq!(keys(b"abb", ProofRange::All), KEYS[2..]);
    let prefix = ProofRange::WithPrefix(Nibbles::from_bytes(b"a"));
    assert_eq!(keys(b"a", prefix.clone()), KEYS[1..4]);
    assert_eq!(keys(b"ac", prefix.clone()), KEYS[3..4]);
    assert!(matches!(
        view.iterator_from(b"b", prefix),
        Err(Error::BadProof)
    ));
    assert_eq!(
        keys(b"", ProofRange::MaxPathLength(3.try_into().unwrap())),
        [b"a".to_vec(), b"b".to_vec()]
    );
    assert_eq!(
        keys(b"a", ProofRange::MaxPathLength(4.try_into().unwrap())),
        [b"ab".to_vec(), b"ad".to_vec(), b"b".to_vec()]
    );
    let sub = view.read_only_subtree(b"a").unwrap();
    assert!(sub.get(&Nibbles::from_bytes(b"")).unwrap().is_none());
    assert_eq!(
        sub.get(&Nibbles::from_bytes(b"bc")).unwrap(),
        Some(Value::Bytes(vec![3; 48]))
    );
    assert!(
        view.read_only_subtree(b"abc")
            .unwrap()
            .root_hash()
            .is_none()
    );
    assert!(matches!(
        view.read_only_subtree(b"az"),
        Err(Error::BadProof)
    ));
}

#[test]
fn partial_iterations_return_the_first_unavailable_row_as_an_error() {
    let tree = tree();
    let mut p = Proof::new(tree.root_hash().unwrap());
    let limits = Limits::default();
    assert!(matches!(p.view(limits), Err(Error::BadProof)));
    p.add(b"ab", &tree, limits).unwrap();
    p.add(b"b", &tree, limits).unwrap();
    let view = p.view(limits).unwrap();
    let mut cursor = view.iterator_from(b"a", ProofRange::All).unwrap();
    assert_eq!(cursor.next(), Some(Ok((b"ab".to_vec(), vec![2; 48]))));
    assert_eq!(cursor.next(), Some(Err(Error::BadProof)));
    assert_eq!(cursor.next(), None);
    // Advancing past the absent subtree does not require its contents.
    assert_eq!(
        view.iterator_from(b"az", ProofRange::All).unwrap().next(),
        Some(Ok((b"b".to_vec(), vec![5; 48])))
    );
}

#[test]
fn proof_add_and_iteration_limits_can_be_retried_without_changing_the_proof() {
    let tree = tree();
    let mut p = Proof::new(tree.root_hash().unwrap());
    let limits = Limits::default();
    assert_eq!(
        Proof::new(Hash256::ZERO).add(b"a", &tree, limits),
        Err(Error::WrongRootHash)
    );
    p.add(b"a", &tree, limits).unwrap();
    let before = p.clone();
    assert_eq!(p.add(b"az", &tree, limits), Err(Error::NotPresent));
    for tight in [
        Limits {
            max_work_bytes: 1,
            ..limits
        },
        Limits {
            max_key_bytes: 2,
            ..limits
        },
        Limits {
            max_entries: 1,
            ..limits
        },
    ] {
        assert_eq!(p.add(b"abc", &tree, tight), Err(Error::ResourceLimit));
        assert_eq!(p, before);
    }
    for key in KEYS {
        p.add(key, &tree, limits).unwrap();
    }
    let tight = Limits {
        max_entries: 1,
        ..limits
    };
    let view = p.view(tight).unwrap();
    let mut cursor = view.iterator_from(b"", ProofRange::All).unwrap();
    assert_eq!(cursor.next(), Some(Ok((b"a".to_vec(), vec![1; 48]))));
    assert_eq!(cursor.next(), Some(Err(Error::ResourceLimit)));
    assert_eq!(cursor.next(), None);
    assert_eq!(
        view.iterator_from(b"ad", ProofRange::All).unwrap().next(),
        Some(Err(Error::ResourceLimit))
    );
    assert_eq!(
        p.view(limits)
            .unwrap()
            .iterator_from(b"", ProofRange::All)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
            .len(),
        KEYS.len()
    );
}
