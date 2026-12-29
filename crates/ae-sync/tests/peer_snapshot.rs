mod common;
use ae_chain::{
    block::{Block, MicroBlock},
    repository::{Error, View, ledger, serving},
};
use ae_codec::{
    api::{self, ApiType},
    headers::{Header, HeaderMode},
};
use ae_p2p::message::{Kind, Limits, Message, Value};
use ae_protocol::NetworkProfile;
use ae_storage::{Snapshot, pool::Stored};
use ae_sync::peer::snapshot;
use ae_types::Hash256;
use common::Node;

fn blocks() -> [Block; 2] {
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../ae-storage/tests/fixtures/public_bootstrap.json"
    ))
    .unwrap();
    let Header::Key(key) = Header::decode(
        &hex::decode(fixture["generations"][0]["hex"].as_str().unwrap()).unwrap(),
        HeaderMode::ProofOfWork,
    )
    .unwrap() else {
        panic!()
    };
    let row = &fixture["micros"][0];
    let Header::Micro(header) = Header::decode(
        &hex::decode(row["hex"].as_str().unwrap()).unwrap(),
        HeaderMode::ProofOfWork,
    )
    .unwrap() else {
        panic!()
    };
    let transactions = row["transactions"]["transactions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| {
            ae_tx::SignedTransaction::decode(
                &api::decode_as(ApiType::Transaction, t["encoded_tx"].as_str().unwrap()).unwrap(),
            )
            .unwrap()
        })
        .collect();
    [
        Block::Key(key),
        Block::Micro(MicroBlock {
            header,
            transactions,
            proof: None,
        }),
    ]
}
#[test]
fn one_snapshot_keeps_genesis_while_validated_public_key_and_micro_change_selected_top() {
    let node = Node::new();
    let pinned = node.db.pool_view().unwrap();
    let initial = snapshot::local(pinned.chain(), false).unwrap();
    assert_eq!(initial.height, 0);
    assert_eq!(initial.best, initial.genesis);
    let network = NetworkProfile::mainnet();
    let config = ae_execution::transactions::Config::primitives(&network);
    let rules = ae_chain::key::Rules::new(
        ae_chain::admission::PowRules {
            edge_bits: Default::default(),
            now_ms: u64::MAX - 600_000,
            micro_cycle_ms: 3000,
            configured_gas_limit: 6_000_000.into(),
            body_limits: Default::default(),
        },
        initial.genesis,
    );
    let blocks = blocks();
    let key = blocks[0].hash().unwrap();
    for block in &blocks {
        let plan = ledger::prepare(
            &node.db.view().unwrap(),
            block,
            &config,
            &rules,
            Default::default(),
        )
        .unwrap();
        node.db.commit(plan).unwrap();
        let view = node.db.view().unwrap();
        let local = snapshot::local(&view, true).unwrap();
        assert_eq!(local.best, key);
        assert_eq!(local.height, 1);
        assert!(local.temporary);
        assert_eq!(
            local.difficulty,
            view.require_record(key).unwrap().difficulty
        );
        assert_eq!(snapshot::local(pinned.chain(), false).unwrap(), initial);
    }
    assert_ne!(node.db.view().unwrap().status().tip, Some(key));
    let stored = node.db.pool_view().unwrap();
    let native: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/erlang_peer_read.json")).unwrap();
    let rows = native["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 37);
    for row in rows {
        let request = Message::decode_packet(
            &hex::decode(row["request"].as_str().unwrap()).unwrap(),
            Limits::default(),
        )
        .unwrap();
        let response = snapshot::serve(&stored, &request, Limits::default())
            .unwrap()
            .unwrap();
        assert_eq!(
            hex::encode(response.encode_packet(Limits::default()).unwrap()),
            row["response"].as_str().unwrap(),
            "{request:?}"
        );
        if request.kind() == ae_p2p::message::Kind::GetHeaderByHash
            && request.fields()["hash"] == ae_p2p::message::Value::Binary(key.0.to_vec())
        {
            assert!(matches!(
                snapshot::serve(
                    &stored,
                    &request,
                    Limits {
                        body_bytes: 16,
                        ..Default::default()
                    }
                ),
                Err(snapshot::Error::Message(_))
            ));
        }
    }
}

fn commit_bootstrap(node: &Node) -> [Block; 2] {
    let genesis = node.db.view().unwrap().identity().genesis;
    let network = NetworkProfile::mainnet();
    let config = ae_execution::transactions::Config::primitives(&network);
    let rules = ae_chain::key::Rules::new(
        ae_chain::admission::PowRules {
            edge_bits: Default::default(),
            now_ms: u64::MAX - 600_000,
            micro_cycle_ms: 3000,
            configured_gas_limit: 6_000_000.into(),
            body_limits: Default::default(),
        },
        genesis,
    );
    let blocks = blocks();
    for block in &blocks {
        let plan = ledger::prepare(
            &node.db.view().unwrap(),
            block,
            &config,
            &rules,
            Default::default(),
        )
        .unwrap();
        node.db.commit(plan).unwrap();
    }
    blocks
}

#[test]
fn public_bootstrap_generations_include_stored_transactions_and_preserve_snapshot_selection() {
    use ae_p2p::message::Details;
    let node = Node::new();
    let pinned = node.db.pool_view().unwrap();
    let genesis = pinned.chain().identity().genesis;
    let blocks = commit_bootstrap(&node);
    let stored = node.db.pool_view().unwrap();
    let key = blocks[0].hash().unwrap();
    let request = Message::new(
        Kind::GetGeneration,
        1,
        std::collections::BTreeMap::from([
            ("hash".into(), Value::Binary(key.0.to_vec())),
            ("forward".into(), Value::Boolean(true)),
        ]),
        Default::default(),
    )
    .unwrap();
    let response = snapshot::serve(&stored, &request, Default::default())
        .unwrap()
        .unwrap();
    let Details::Response {
        message: Some(Ok(body)),
        ..
    } = response.details()
    else {
        panic!()
    };
    assert_eq!(
        body.fields()["key_block"],
        Value::Binary(blocks[0].encode().unwrap())
    );
    assert_eq!(
        body.fields()["micro_blocks"],
        Value::List(vec![Value::Binary(blocks[1].encode().unwrap())])
    );
    let old = snapshot::serve(&pinned, &request, Default::default())
        .unwrap()
        .unwrap();
    assert_eq!(
        old.fields()["reason"],
        Value::Binary(b"block_not_found".to_vec())
    );
    let request = Message::new(
        Kind::GetSuccessors,
        2,
        std::collections::BTreeMap::from([
            ("from_hash".into(), Value::Binary(genesis.0.to_vec())),
            (
                "target_hash".into(),
                Value::Binary(blocks[1].hash().unwrap().0.to_vec()),
            ),
            ("n".into(), Value::Integer(u64::MAX.into())),
        ]),
        Default::default(),
    )
    .unwrap();
    let response = snapshot::serve(&stored, &request, Default::default())
        .unwrap()
        .unwrap();
    let Details::Response {
        message: Some(Ok(body)),
        ..
    } = response.details()
    else {
        panic!()
    };
    let mut entry = 1u64.to_be_bytes().to_vec();
    entry.extend(key.0);
    assert_eq!(
        body.fields()["header_hashes"],
        Value::List(vec![Value::Binary(entry)])
    );
    let old = snapshot::serve(&pinned, &request, Default::default())
        .unwrap()
        .unwrap();
    assert_eq!(
        old.fields()["reason"],
        Value::Binary(b"not_on_chain".to_vec())
    );
}

// Expose the very same committed snapshot with no budget for transaction
// records. Its micro tip has a real transaction, so a body read must fail.
fn restricted<'a>(stored: &Stored<Snapshot<'a>>) -> Stored<Snapshot<'a>> {
    let chain = stored.chain();
    let mut config = chain.config().clone();
    config.max_transaction_record_bytes = 0;
    let view = View::load_with_config(chain.source().clone(), config).unwrap();
    let tip = view.status().tip.unwrap();
    assert!(matches!(
        view.require_block(tip),
        Err(Error::TransactionStorage(
            ae_tx::storage::Error::ResourceLimit
        ))
    ));
    Stored::load(view).unwrap()
}

#[test]
fn local_ping_uses_the_selected_key_difficulty_without_reading_micro_transactions() {
    let node = Node::new();
    let blocks = commit_bootstrap(&node);
    let stored = node.db.pool_view().unwrap();
    let limited = restricted(&stored);
    for temporary in [false, true] {
        let expected = snapshot::local(stored.chain(), temporary).unwrap();
        assert_eq!(expected.best, blocks[0].hash().unwrap());
        assert_eq!(
            snapshot::local(limited.chain(), temporary).unwrap(),
            expected
        );
    }
}

#[test]
fn header_replies_match_native_packets_without_reading_micro_transactions() {
    let node = Node::new();
    let blocks = commit_bootstrap(&node);
    let micro = blocks[1].hash().unwrap();
    let stored = node.db.pool_view().unwrap();
    let limited = restricted(&stored);
    let native: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/erlang_peer_read.json")).unwrap();
    let mut checked = 0;
    let mut saw_tip = false;
    for row in native["rows"].as_array().unwrap() {
        let request = Message::decode_packet(
            &hex::decode(row["request"].as_str().unwrap()).unwrap(),
            Limits::default(),
        )
        .unwrap();
        if !matches!(
            request.kind(),
            Kind::GetHeaderByHash | Kind::GetHeaderByHeight
        ) {
            continue;
        }
        saw_tip |= request.kind() == Kind::GetHeaderByHash
            && request.fields()["hash"] == Value::Binary(micro.0.to_vec());
        let response = snapshot::serve(&limited, &request, Limits::default())
            .unwrap()
            .unwrap();
        assert_eq!(
            hex::encode(response.encode_packet(Limits::default()).unwrap()),
            row["response"].as_str().unwrap(),
            "{request:?}"
        );
        checked += 1;
    }
    assert!(saw_tip);
    assert_eq!(checked, 19);
}

#[test]
fn successor_queries_use_headers_for_both_tip_and_starting_point() {
    let node = Node::new();
    let blocks = commit_bootstrap(&node);
    let stored = node.db.pool_view().unwrap();
    let limited = restricted(&stored);
    let genesis = stored.chain().identity().genesis;
    let tip = blocks[1].hash().unwrap();
    for from in [genesis, blocks[0].hash().unwrap(), tip] {
        for version in [1, 2] {
            let mut fields = std::collections::BTreeMap::from([
                (
                    (if version == 1 { "hash" } else { "from_hash" }).into(),
                    Value::Binary(from.0.to_vec()),
                ),
                ("n".into(), Value::Integer(u64::MAX.into())),
            ]);
            if version == 2 {
                fields.insert("target_hash".into(), Value::Binary(tip.0.to_vec()));
            }
            let request =
                Message::new(Kind::GetSuccessors, version, fields, Default::default()).unwrap();
            let expected = snapshot::serve(&stored, &request, Default::default())
                .unwrap()
                .unwrap();
            assert_eq!(
                snapshot::serve(&limited, &request, Default::default())
                    .unwrap()
                    .unwrap(),
                expected
            );
        }
    }
}

#[test]
fn generation_reads_require_bodies_only_for_selected_micros() {
    let node = Node::new();
    let blocks = commit_bootstrap(&node);
    let stored = node.db.pool_view().unwrap();
    let limited = restricted(&stored);
    let genesis = stored.chain().identity().genesis;
    let key = blocks[0].hash().unwrap();
    let request = |hash: Hash256| {
        Message::new(
            Kind::GetGeneration,
            1,
            std::collections::BTreeMap::from([
                ("hash".into(), Value::Binary(hash.0.to_vec())),
                ("forward".into(), Value::Boolean(true)),
            ]),
            Default::default(),
        )
        .unwrap()
    };
    let limits = serving::Limits {
        items: 8,
        bytes: 1 << 20,
    };
    let previous = request(genesis);
    let expected = snapshot::serve(&stored, &previous, Default::default())
        .unwrap()
        .unwrap();
    assert_eq!(
        snapshot::serve(&limited, &previous, Default::default())
            .unwrap()
            .unwrap(),
        expected
    );
    let summary = serving::generation_summary(limited.chain(), genesis, true, limits)
        .unwrap()
        .unwrap();
    assert_eq!(Block::Key(summary.key).hash().unwrap(), genesis);
    assert!(summary.micros.is_empty());
    assert!(matches!(
        snapshot::serve(&limited, &request(key), Default::default()),
        Err(snapshot::Error::Storage(Error::TransactionStorage(
            ae_tx::storage::Error::ResourceLimit
        )))
    ));
    assert!(matches!(
        serving::generation_summary(limited.chain(), key, true, limits),
        Err(Error::TransactionStorage(
            ae_tx::storage::Error::ResourceLimit
        ))
    ));
}

#[test]
fn generation_views_share_exact_wire_byte_and_item_limits() {
    let node = Node::new();
    let [key, micro] = commit_bootstrap(&node);
    let view = node.db.view().unwrap();
    let hash = key.hash().unwrap();
    let key = key.encode().unwrap();
    let expected = micro.encode().unwrap();
    let exact = serving::Limits {
        items: 2,
        bytes: key.len() + expected.len(),
    };
    let bytes = serving::encoded_generation(&view, hash, true, exact)
        .unwrap()
        .unwrap();
    assert_eq!(bytes.key, key);
    assert_eq!(bytes.micros, [expected]);
    let hashes = serving::generation_summary(&view, hash, true, exact)
        .unwrap()
        .unwrap();
    assert_eq!(hashes.micros, [micro.hash().unwrap()]);
    assert_eq!(
        serving::generation(&view, hash, true, exact)
            .unwrap()
            .unwrap()
            .micros,
        [micro]
    );
    for short in [
        serving::Limits { items: 1, ..exact },
        serving::Limits {
            bytes: exact.bytes - 1,
            ..exact
        },
    ] {
        assert!(matches!(
            serving::generation(&view, hash, true, short),
            Err(Error::ResourceLimit)
        ));
        assert!(matches!(
            serving::encoded_generation(&view, hash, true, short),
            Err(Error::ResourceLimit)
        ));
        assert!(matches!(
            serving::generation_summary(&view, hash, true, short),
            Err(Error::ResourceLimit)
        ));
    }
}
