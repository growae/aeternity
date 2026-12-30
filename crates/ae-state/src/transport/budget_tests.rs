use super::*;
use ae_trie::{MemoryStore, Value as TrieValue};
use ae_types::{AccountPublicKey, Hash256, Id, IdTag};

#[test]
fn imported_node_capacity_is_charged_before_backend_writes() {
    let mut bytes = Vec::with_capacity(4096);
    bytes.extend([0xc2, 0x20, 1]);
    let hash = ae_crypto::blake2b_256(&bytes);
    let required = bytes.capacity() + 128;
    let budget = Budget::new(Limits {
        max_work_bytes: required - 1,
        ..Default::default()
    });
    let mut store = WriteBudget {
        store: MemoryStore::default(),
        budget: &budget,
    };
    assert_eq!(
        store.put_node(hash, bytes),
        Err(ae_trie::Error::ResourceLimit)
    );
    assert!(store.store.nodes().is_empty());

    let budget = Budget::new(Limits {
        max_work_bytes: 4096,
        ..Default::default()
    });
    let mut tree = Trie::new(WriteBudget {
        store: MemoryStore::default(),
        budget: &budget,
    });
    let mut accepted = 0;
    for n in 0..64u8 {
        match tree.put(
            &Nibbles::from_bytes(&[n; 32]),
            TrieValue::Bytes(vec![n + 1; 256]),
        ) {
            Ok(()) => accepted += 1,
            Err(ae_trie::Error::ResourceLimit) => break,
            other => panic!("unexpected insert {other:?}"),
        }
    }
    assert!((1..64).contains(&accepted));
    let allocated: usize = tree
        .store()
        .store
        .nodes()
        .values()
        .map(|v| v.capacity() + 128)
        .sum();
    assert!(allocated <= 4096);
    assert!(budget.bytes.get() < 4096 - allocated);
}

struct Limited {
    store: MemoryStore,
    items: usize,
}
impl NodeReader for Limited {
    fn node(&self, hash: &Hash256) -> Result<Option<Vec<u8>>, ae_trie::Error> {
        self.store.node(hash)
    }
    fn decode_limits(&self) -> rlp::DecodeLimits {
        rlp::DecodeLimits {
            max_items: self.items,
            ..Default::default()
        }
    }
}

#[test]
fn typed_account_and_call_values_respect_the_source_decode_limits() {
    use crate::{
        accounts::{Account, AccountError, Accounts},
        calls::{Call, Calls, LogEntry},
        contracts,
    };
    let key = AccountPublicKey([7; 32]);
    let mut accounts = Accounts::default();
    let account = Account::new(key, 100.into());
    accounts.enter(&account).unwrap();
    assert_eq!(accounts.lookup(key).unwrap(), Some(account));
    let limited = Accounts::from_root(
        accounts.root_hash(),
        Limited {
            store: accounts.tree().store().clone(),
            items: 3,
        },
    )
    .unwrap();
    assert!(matches!(
        limited.lookup(key),
        Err(AccountError::Object(object::ObjectError::Rlp(
            rlp::DecodeError::ResourceLimit
        )))
    ));

    let mut calls = Calls::default();
    let mut call = Call::new(
        Id {
            tag: IdTag::Account,
            value: key.0,
        },
        1.into(),
        [3; 32],
        None,
        1.into(),
        1.into(),
    );
    call.log = vec![LogEntry {
        address: vec![3; 32],
        topics: vec![vec![]; 64],
        data: vec![],
    }];
    calls.insert(&call).unwrap();
    assert_eq!(calls.lookup(&[3; 32], call.id).unwrap(), Some(call.clone()));
    let limited = Calls::from_root(
        calls.root_hash(),
        Limited {
            store: calls.tree().store().clone(),
            items: 16,
        },
    )
    .unwrap();
    assert!(matches!(
        limited.lookup(&[3; 32], call.id),
        Err(contracts::Error::Object(object::ObjectError::Rlp(
            rlp::DecodeError::ResourceLimit
        )))
    ));
}

#[test]
fn canonical_import_builds_only_reachable_nodes_and_retries_at_the_exact_limit() {
    let mut expected = Trie::default();
    for n in 0..1024u32 {
        let key = Nibbles::from_bytes(&ae_crypto::blake2b_256(&n.to_be_bytes()).0);
        expected
            .put(&key, TrieValue::Bytes(n.to_be_bytes().repeat(8)))
            .unwrap();
    }
    let tag = ObjectTag::AccountsMtree;
    let wire =
        mtree::serialize(&expected, tag, "accounts", &Budget::new(Limits::default())).unwrap();
    let import = |limit| {
        let b = Budget::new(Limits {
            max_work_bytes: limit,
            ..Default::default()
        });
        let tree = mtree::deserialize(&wire, tag, MemoryStore::default(), &b)?;
        Ok::<_, Error>((tree, limit - b.bytes.get()))
    };
    let (tree, required) = import(1024 * 1024).unwrap();
    assert_eq!(tree.root_hash(), expected.root_hash());
    let mut reached = BTreeSet::new();
    for item in expected.iter() {
        let (key, value) = item.unwrap();
        let (found, proof) = tree.lookup_with_proof(&key).unwrap();
        assert_eq!(found, Some(value));
        reached.extend(proof.nodes().keys().copied());
    }
    assert_eq!(reached.len(), tree.store().nodes().len());
    assert!(expected.store().nodes().len() > reached.len() * 2);
    assert_eq!(import(required - 1).unwrap_err(), Error::ResourceLimit);
    assert_eq!(
        import(required).unwrap().0.root_hash(),
        expected.root_hash()
    );
}
#[test]
fn transport_preserves_noncanonical_insert_order_and_empty_values() {
    let load = |pairs: &[(u8, &[u8])]| {
        let values = pairs
            .iter()
            .map(|(key, value)| {
                Value::Binary(
                    encode(
                        ObjectTag::MtreeValue,
                        vec![
                            ("key", FieldType::Binary, Value::Binary(vec![*key])),
                            ("val", FieldType::Binary, Value::Binary(value.to_vec())),
                        ],
                    )
                    .unwrap(),
                )
            })
            .collect();
        let inner = encode(
            ObjectTag::Mtree,
            vec![(
                "values",
                FieldType::List(Box::new(FieldType::Binary)),
                Value::List(values),
            )],
        )
        .unwrap();
        let tag = ObjectTag::AccountsMtree;
        let wire = encode(
            tag,
            vec![("accounts", FieldType::Binary, Value::Binary(inner))],
        )
        .unwrap();
        mtree::deserialize(
            &wire,
            tag,
            MemoryStore::default(),
            &Budget::new(Limits::default()),
        )
    };
    let want = load(&[(3, &[30]), (2, &[20]), (1, &[10])]).unwrap();
    for pairs in [
        [(2, &[20][..]), (1, &[10][..]), (3, &[][..]), (3, &[30][..])],
        [(1, &[][..]), (1, &[10][..]), (3, &[30][..]), (2, &[20][..])],
    ] {
        assert_eq!(load(&pairs).unwrap().root_hash(), want.root_hash());
    }
    for last in [&[][..], &[30][..], &[31][..]] {
        assert_eq!(
            load(&[(3, &[30]), (2, &[20]), (3, last)]).unwrap_err(),
            Error::AlreadyPresent
        );
    }
}

impl NodeWriter for Limited {
    fn put_node(&mut self, h: Hash256, bytes: Vec<u8>) -> Result<(), ae_trie::Error> {
        self.store.put_node(h, bytes)
    }
}

#[test]
fn import_checks_child_branch_against_both_decode_budgets() {
    let mut tree = Trie::default();
    for byte in [0x12, 0x11, 0x10] {
        tree.put(&Nibbles::from_bytes(&[byte]), TrieValue::Bytes(vec![1]))
            .unwrap();
    }
    let tag = ObjectTag::AccountsMtree;
    let input = mtree::serialize(&tree, tag, "accounts", &Budget::new(Limits::default())).unwrap();
    let import = |max_items, items| {
        mtree::deserialize(
            &input,
            tag,
            Limited {
                store: MemoryStore::default(),
                items,
            },
            &Budget::new(Limits {
                max_items,
                ..Default::default()
            }),
        )
    };
    // The wire wrappers and extension fit. The hashed branch underneath
    // needs an item for the list itself and one per field.
    for (request, backend) in [(9, 9), (9, 18), (18, 9), (17, 18), (18, 17)] {
        assert!(matches!(
            import(request, backend),
            Err(Error::ResourceLimit)
        ));
    }
    let loaded = import(18, 18).unwrap();
    assert_eq!(loaded.root_hash(), tree.root_hash());
    assert_eq!(
        loaded.get(&Nibbles::from_bytes(&[0x10])).unwrap(),
        Some(TrieValue::Bytes(vec![1]))
    );
}

#[test]
fn staging_charges_capacity_before_growing_the_buffer() {
    let mut rows = Vec::<(Nibbles, &[u8])>::new();
    let slot = size_of::<(Nibbles, &[u8])>();
    for n in 0..10 {
        if rows.capacity() == rows.len() {
            let slots = rows.capacity().max(4);
            let low = Limits {
                max_work_bytes: slots * slot - 1,
                ..Default::default()
            };
            assert_eq!(
                reserve_row(&mut rows, &Budget::new(low)),
                Err(Error::ResourceLimit)
            );
            assert_eq!(rows.capacity(), n);
            let exact = Budget::new(Limits {
                max_work_bytes: slots * slot,
                ..low
            });
            reserve_row(&mut rows, &exact).unwrap();
            assert_eq!(exact.bytes.get(), 0);
        }
        rows.push((Nibbles::from_bytes(&[n as u8]), &[0]));
    }
}

#[test]
fn diagnostic_import_retains_wire_and_expiry_insertion_history_only_when_requested() {
    use crate::{Trees, names::Commitment};
    let build = |order: &[u8]| {
        let mut trees =
            Trees::from_roots_lazy(&Default::default(), None, None, MemoryStore::default());
        for &key in order {
            // Deadline order differs from both wire and object order.
            let ttl = u64::from(20 + (key % 7));
            let commitment =
                Commitment::new([key; 32], AccountPublicKey([1; 32]), ttl.into(), 1.into());
            trees.names.insert_commitment(&commitment).unwrap();
        }
        trees
    };
    let mut order: Vec<u8> = (1..=16).collect();
    let objects = build(&order);
    order.reverse();
    let wire = build(&order);
    let bytes = wire.serialize_to_binary(Limits::default()).unwrap();
    let diagnostics = Trees::deserialize_for_diagnostics(&bytes, Config::default()).unwrap();
    let compact = Trees::deserialize_from_binary(
        &bytes,
        MemoryStore::default(),
        MemoryStore::default(),
        Config::default(),
    )
    .unwrap();
    for state in [&diagnostics, &compact] {
        assert_eq!(state.roots(), wire.roots());
        assert_eq!(state.names.cache_root_hash(), wire.names.cache_root_hash());
        assert_eq!(state.serialize_to_binary(Limits::default()).unwrap(), bytes);
    }
    for (actual, expected, reachable) in [
        (
            diagnostics.names.tree(),
            wire.names.tree(),
            compact.names.tree(),
        ),
        (
            diagnostics.names.cache(),
            objects.names.cache(),
            compact.names.cache(),
        ),
    ] {
        assert_eq!(actual.store().nodes(), expected.store().nodes());
        assert!(reachable.store().nodes().len() < actual.store().nodes().len());
        assert_eq!(
            reachable.store().nodes(),
            actual.reachable_nodes().unwrap().nodes()
        );
    }
    let mut limited = Config::default();
    // Each name incurs a wire entry, an object visit and an expiry entry.
    let entries = 3 * order.len();
    limited.limits.max_entries = entries - 1;
    assert!(matches!(
        Trees::deserialize_for_diagnostics(&bytes, limited),
        Err(Error::ResourceLimit)
    ));
    limited.limits.max_entries = entries;
    Trees::deserialize_for_diagnostics(&bytes, limited).unwrap();
}

#[test]
fn exported_rows_match_object_encoding_across_rlp_length_boundaries() {
    // The export places the largest key first. Compare both the individual
    // binary rows and the enclosing list against the object serializer.
    let mut tree = Trie::new(MemoryStore::default());
    let mut rows = Vec::new();
    for size in [1, 2, 49, 50, 55, 56, 127, 128, 255, 256, 65_535, 65_536] {
        let key = (size as u32).to_be_bytes();
        let value = vec![0x7f; size];
        tree.put(&Nibbles::from_bytes(&key), TrieValue::Bytes(value.clone()))
            .unwrap();
        rows.push(Value::Binary(
            encode(
                ObjectTag::MtreeValue,
                vec![
                    ("key", FieldType::Binary, Value::Binary(key.to_vec())),
                    ("val", FieldType::Binary, Value::Binary(value)),
                ],
            )
            .unwrap(),
        ));
    }
    rows.reverse();
    let expected = encode(
        ObjectTag::Mtree,
        vec![(
            "values",
            FieldType::List(Box::new(FieldType::Binary)),
            Value::List(rows),
        )],
    )
    .unwrap();
    let expected = encode(
        ObjectTag::AccountsMtree,
        vec![("accounts", FieldType::Binary, Value::Binary(expected))],
    )
    .unwrap();
    let export =
        |budget: &Budget| mtree::serialize(&tree, ObjectTag::AccountsMtree, "accounts", budget);
    let limits = Limits::default();
    let b = Budget::new(limits);
    assert_eq!(export(&b).unwrap(), expected);
    let cost = limits.max_work_bytes - b.bytes.get();
    assert_eq!(
        export(&Budget::new(Limits {
            max_work_bytes: cost,
            ..limits
        }))
        .unwrap(),
        expected
    );
    assert_eq!(
        export(&Budget::new(Limits {
            max_work_bytes: cost - 1,
            ..limits
        })),
        Err(Error::ResourceLimit)
    );
}

#[test]
fn state_import_checks_all_binary_fields_before_decoding_subtrees() {
    use rlp::Rlp::{Bytes, List};
    let tag = ae_types::Unsigned::from(ObjectTag::StateTrees as u64);
    let version = ae_types::Unsigned::from(0u64);
    let mut fields = vec![Bytes(tag.as_bytes()), Bytes(version.as_bytes())];
    fields.extend([Bytes(&[]), Bytes(&[]), Bytes(&[]), Bytes(&[]), Bytes(&[])]);
    let decode = |fields: &[_]| {
        let data = rlp::encode_list(fields);
        crate::Trees::deserialize_from_binary(
            &data,
            MemoryStore::default(),
            MemoryStore::default(),
            Config::default(),
        )
        .err()
        .unwrap()
    };
    assert_eq!(
        decode(&fields),
        Error::Object(object::ObjectError::FieldCount)
    );
    fields.push(List(vec![]));
    assert_eq!(
        decode(&fields),
        Error::Object(object::ObjectError::WrongType)
    );
}

#[test]
fn mtree_outer_type_error_precedes_inner_row_errors_and_exhausted_entry_budget() {
    use rlp::Rlp::{Bytes, List};
    let tag = ae_types::Unsigned::from(ObjectTag::Mtree as u64);
    let version = ae_types::Unsigned::from(1u64);
    let wrapper = ObjectTag::AccountsMtree;
    let load = |rows| {
        let inner =
            rlp::encode_list(&[Bytes(tag.as_bytes()), Bytes(version.as_bytes()), List(rows)]);
        let wire = encode(
            wrapper,
            vec![("accounts", FieldType::Binary, Value::Binary(inner))],
        )
        .unwrap();
        mtree::deserialize(
            &wire,
            wrapper,
            MemoryStore::default(),
            &Budget::new(Limits {
                max_entries: 0,
                ..Limits::default()
            }),
        )
        .unwrap_err()
    };
    let first = encode(
        ObjectTag::MtreeValue,
        vec![
            ("key", FieldType::Binary, Value::Binary(vec![1])),
            ("value", FieldType::Binary, Value::Binary(vec![2])),
        ],
    )
    .unwrap();
    assert_eq!(load(vec![Bytes(&first)]), Error::ResourceLimit);
    for row in [Bytes(&first), Bytes(&[])] {
        assert_eq!(
            load(vec![row, List(vec![])]),
            Error::Object(object::ObjectError::WrongType)
        );
    }
}

#[test]
fn staged_values_survive_input_release_and_fallback_to_ordered_inserts() {
    let tag = ObjectTag::AccountsMtree;
    let mut expected = Trie::default();
    // Include a branch value, an inline child and several large values.
    let keys = [
        &[0xff][..],
        &[0x70, 0x02],
        &[0x70, 0x01],
        &[0x70],
        &[0x30],
        &[0x10],
        &[0x81],
    ];
    let rows = keys
        .iter()
        .enumerate()
        .map(|(i, key)| {
            let value = vec![i as u8 + 1; if i == 2 { 1 } else { 4096 + i }];
            expected
                .put(&Nibbles::from_bytes(key), TrieValue::Bytes(value.clone()))
                .unwrap();
            Value::Binary(
                encode(
                    ObjectTag::MtreeValue,
                    vec![
                        ("key", FieldType::Binary, Value::Binary(key.to_vec())),
                        ("val", FieldType::Binary, Value::Binary(value)),
                    ],
                )
                .unwrap(),
            )
        })
        .collect();
    let wire = encode(
        tag,
        vec![(
            "accounts",
            FieldType::Binary,
            Value::Binary(
                encode(
                    ObjectTag::Mtree,
                    vec![(
                        "values",
                        FieldType::List(Box::new(FieldType::Binary)),
                        Value::List(rows),
                    )],
                )
                .unwrap(),
            ),
        )],
    )
    .unwrap();
    // The last key is out of order. The preceding batch is already in the trie.
    let exact = |payload: &[u8], max_work_bytes| {
        let b = Budget::new(Limits {
            max_work_bytes,
            ..Limits::default()
        });
        let loaded = mtree::deserialize(payload, tag, MemoryStore::default(), &b)?;
        Ok::<_, Error>((loaded, max_work_bytes - b.bytes.get()))
    };
    for input in [
        wire,
        mtree::serialize(&expected, tag, "accounts", &Budget::new(Limits::default())).unwrap(),
    ] {
        let (_, used) = exact(&input, 1024 * 1024).unwrap();
        assert_eq!(exact(&input, used - 1).unwrap_err(), Error::ResourceLimit);
        let (actual, cost) = exact(&input, used).unwrap();
        drop(input);
        assert_eq!(cost, used);
        assert_eq!(actual.root_hash(), expected.root_hash());
        for k in keys {
            let key = Nibbles::from_bytes(k);
            assert_eq!(actual.get(&key).unwrap(), expected.get(&key).unwrap());
        }
    }
}
