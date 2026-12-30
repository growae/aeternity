#![forbid(unsafe_code)]
use ae_crypto::blake2b_256;
use ae_trie::{Error, MemoryStore, NodeReader, NodeWriter, Overlay, OverlayLimits};
use ae_types::Hash256;
use std::collections::{BTreeMap, VecDeque};

type Nodes = BTreeMap<Hash256, Vec<u8>>;
fn item(n: u32) -> (Hash256, Vec<u8>) {
    let mut bytes = n.to_be_bytes().to_vec();
    bytes.resize(5 + n as usize % 79, n as u8);
    (blake2b_256(&bytes), bytes)
}
fn put(db: &mut Overlay<MemoryStore>, wanted: &mut Nodes, n: u32) {
    let (h, b) = item(n);
    db.put_node(h, b.clone()).unwrap();
    wanted.insert(h, b);
}
fn verify(db: &Overlay<MemoryStore>, wanted: &Nodes) {
    assert_eq!(db.pending(), wanted);
    assert!(std::ptr::eq(db.pending(), db.pending()));
    for (h, b) in wanted {
        assert_eq!(db.node(h).unwrap().as_ref(), Some(b));
        assert_eq!(db.pending_node(h), Some(b.as_slice()));
    }
}
#[test]
fn unchanged_readers_and_surviving_branches_keep_exact_pending_nodes() {
    let mut db = Overlay::new(MemoryStore::default(), OverlayLimits::default());
    let mut model = Nodes::new();
    let mut snapshots = VecDeque::new();
    for n in 0..1536 {
        if n % 7 == 0 {
            snapshots.push_back((db.clone(), model.clone()));
        }
        put(&mut db, &mut model, n);
        if n % 43 == 0 {
            verify(&db, &model);
        }
        if snapshots.len() > 8 {
            let (old, before) = snapshots.pop_front().unwrap();
            verify(&old, &before);
            assert_eq!(old.node(&item(n).0).unwrap(), None);
        }
    }
    for (mut fork, mut subset) in snapshots {
        put(&mut fork, &mut subset, 4096);
        verify(&fork, &subset);
    }
    verify(&db, &model);
    assert_eq!(db.node(&item(4096).0).unwrap(), None);
}

#[test]
fn hash_check_precedes_deduplication_and_limits_before_and_after_divergence() {
    for n in [0u32, 1, 127, 128, 129, 256, 257] {
        let size = (0..n).map(|i| item(i).1.len()).sum::<usize>();
        for (nodes, bytes) in [
            (n as usize, usize::MAX),
            (usize::MAX, size),
            (n as usize, size),
        ] {
            let mut db = Overlay::new(MemoryStore::default(), OverlayLimits { nodes, bytes });
            let mut model = Nodes::new();
            for i in 0..n {
                let prior = db.clone();
                put(&mut db, &mut model, i);
                assert_eq!(prior.node(&item(i).0).unwrap(), None);
            }
            let previous = db.clone();
            if n > 0 {
                let (h, b) = item(n - 1);
                assert_eq!(db.put_node(h, b), Ok(()));
                assert_eq!(db.put_node(h, item(n).1), Err(Error::HashMismatch(h)));
            }
            let (h, b) = item(n);
            assert_eq!(db.put_node(h, item(n + 1).1), Err(Error::HashMismatch(h)));
            assert_eq!(db.put_node(h, b), Err(Error::ResourceLimit));
            verify(&previous, &model);
            verify(&db, &model);
            assert!(std::ptr::eq(previous.pending(), db.pending()));
        }
    }
}

#[test]
fn ordered_reads_can_race_with_private_writes_and_later_resume_writing() {
    let mut db = Overlay::new(MemoryStore::default(), Default::default());
    let mut model = Nodes::new();
    for i in 0..128 {
        put(&mut db, &mut model, i);
    }
    let before = db.clone();
    put(&mut db, &mut model, 128);
    assert_eq!(before.pending().len(), 128);
    std::thread::scope(|scope| {
        for i in 129..137 {
            let mut fork = db.clone();
            let mut own = model.clone();
            let prev = &db;
            let expected = &model;
            scope.spawn(move || {
                verify(prev, expected);
                put(&mut fork, &mut own, i);
                verify(&fork, &own);
                assert_eq!(prev.node(&item(i).0).unwrap(), None);
            });
        }
    });
    put(&mut db, &mut model, 256);
    verify(&db, &model);
    for i in 300..450 {
        let last = db.clone();
        put(&mut db, &mut model, i);
        verify(&db, &model);
        assert_eq!(last.pending_node(&item(i).0), None);
    }
}

#[test]
fn pending_nodes_exclude_backing_reads_and_preserve_backend_errors() {
    #[derive(Clone)]
    struct Reader;
    impl NodeReader for Reader {
        fn node(&self, h: &Hash256) -> Result<Option<Vec<u8>>, Error> {
            if *h == item(3).0 {
                Ok(Some(item(3).1))
            } else {
                Err(Error::Backend("missing".to_string()))
            }
        }
        fn decode_limits(&self) -> ae_codec::rlp::DecodeLimits {
            ae_codec::rlp::DecodeLimits {
                max_input_bytes: 257,
                max_items: 4,
                max_depth: 1,
            }
        }
    }
    let mut db = Overlay::new(Reader, OverlayLimits { nodes: 1, bytes: 8 });
    assert_eq!(db.decode_limits().max_input_bytes, 257);
    assert_eq!(db.decode_limits().max_items, 4);
    assert_eq!(db.decode_limits().max_depth, 1);
    let (h, b) = item(3);
    assert_eq!(db.node(&h).unwrap().as_ref(), Some(&b));
    assert!(db.pending().is_empty());
    assert!(db.pending_node(&h).is_none());
    db.put_node(h, b.clone()).unwrap();
    assert_eq!(db.pending_node(&h), Some(b.as_slice()));
    assert_eq!(
        db.node(&item(4).0),
        Err(Error::Backend("missing".to_string()))
    );
    assert_eq!(db.put_node(item(4).0, item(4).1), Err(Error::ResourceLimit));
}

#[test]
fn retained_maps_preserve_their_own_limits_and_payloads() {
    let count = 160;
    let bytes = (0..count).map(|i| item(i).1.len()).sum::<usize>();
    let size = 512 * 1024;
    let mut db = Overlay::new(
        MemoryStore::default(),
        OverlayLimits {
            nodes: 163,
            bytes: bytes + size + 32,
        },
    );
    for i in 0..count {
        let previous = db.clone();
        let (h, b) = item(i);
        db.put_node(h, b).unwrap();
        assert!(previous.node(&h).unwrap().is_none());
    }
    let payload = vec![7; size];
    let large = blake2b_256(&payload);
    db.put_node(large, payload.clone()).unwrap();
    let mut branches = vec![];
    for i in 1..=6 {
        let mut fork = db.clone();
        let b = vec![i; 32];
        let h = blake2b_256(&b);
        fork.put_node(h, b.clone()).unwrap();
        let extra = item(901);
        assert_eq!(fork.put_node(extra.0, extra.1), Err(Error::ResourceLimit));
        assert!(db.node(&h).unwrap().is_none());
        branches.push((fork, h, b));
    }
    for (fork, h, b) in &mut branches {
        assert_eq!(fork.pending().len(), 162);
        assert_eq!(fork.pending()[&large], payload);
        assert_eq!(fork.pending()[h], *b);
        fork.put_node(*h, b.clone()).unwrap();
        let extra = item(902);
        assert_eq!(fork.put_node(extra.0, extra.1), Err(Error::ResourceLimit));
    }
    assert_eq!(db.pending().len(), 161);
    assert_eq!(db.pending()[&large], payload);
}

#[test]
fn a_fork_shares_the_untouched_bucket_within_one_byte_prefix() {
    let mut branch = Overlay::new(MemoryStore::default(), OverlayLimits::default());
    let mut expected = Nodes::new();
    for n in 0..512 {
        put(&mut branch, &mut expected, n);
    }
    let original = branch.clone();
    put(&mut branch, &mut expected, 512);
    let previous = branch.clone();
    let (h, bytes) = item(513);
    let neighbor = *expected
        .keys()
        .find(|k| k.0[0] == h.0[0] && k.0[1] >> 4 != h.0[1] >> 4)
        .expect("fixed input has a neighbor in a different bucket");
    branch.put_node(h, bytes.clone()).unwrap();
    assert!(std::ptr::eq(
        previous.pending_node(&neighbor).unwrap(),
        branch.pending_node(&neighbor).unwrap()
    ));
    assert_eq!(original.pending_node(&item(512).0), None);
    assert_eq!(previous.pending_node(&h), None);
    verify(&previous, &expected);
    expected.insert(h, bytes);
    verify(&branch, &expected);
}

#[test]
fn deep_forks_keep_old_values_and_full_hash_order_with_equal_prefixes() {
    let mut db = Overlay::new(MemoryStore::default(), OverlayLimits::default());
    let mut wanted = Nodes::new();
    for n in 0..8192 {
        put(&mut db, &mut wanted, n);
    }
    let root = db.clone();
    put(&mut db, &mut wanted, 8192);
    let mut left = db.clone();
    let mut right = db.clone();
    let mut a = wanted.clone();
    let mut b = wanted.clone();
    for n in 8193..12289 {
        if n % 2 == 0 {
            put(&mut left, &mut a, n);
        } else {
            put(&mut right, &mut b, n);
        }
    }
    assert_eq!(root.pending_node(&item(8192).0), None);
    verify(&db, &wanted);
    verify(&left, &a);
    verify(&right, &b);
    put(&mut left, &mut a, 8193);
    verify(&left, &a);
    verify(&right, &b);
}
