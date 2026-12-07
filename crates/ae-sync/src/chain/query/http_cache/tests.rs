use super::*;
use crate::{
    chain::{Config, Outcome},
    test_support::{Node, ledger_fixtures as fixtures, within},
};
use ae_chain::repository::{self, ReadConfig};
use ae_protocol::NetworkProfile;

#[tokio::test]
async fn top_key_metadata_requires_complete_top_micro_before_readable_previous_key() {
    let mut node = Node::new();
    let network = NetworkProfile::mainnet();
    let blocks = fixtures::blocks(&network);
    let key = &blocks[0];
    let Block::Micro(micro) = &blocks[1] else {
        panic!("ordinary fixture micro")
    };
    assert!(!micro.transactions.is_empty());
    let key_hash = key.hash().unwrap();
    let micro_hash = blocks[1].hash().unwrap();
    assert_eq!(micro.header.common.previous_key_hash, key_hash.0);

    let config = Config {
        jobs: 1,
        ..Default::default()
    };
    let limits = serving::Limits {
        items: config.blocks.min(config.messages.items),
        bytes: config.messages.body_bytes.min(config.messages.work_bytes),
    };
    let owner = Importer::new(
        node.db.clone(),
        fixtures::execution(&network),
        fixtures::rules(node.db.view().unwrap().identity().genesis),
        config,
    )
    .unwrap();
    let capacity = owner.available();
    for block in &blocks[..2] {
        let report = within(
            owner
                .import_block(block.encode().unwrap(), u64::MAX - 600_000)
                .unwrap()
                .wait(),
        )
        .await
        .unwrap();
        assert_eq!(report.accepted.len(), 1);
        assert!(matches!(
            report.accepted[0].outcome,
            Outcome::Committed { .. }
        ));
    }
    assert_eq!(node.db.view().unwrap().status().tip, Some(micro_hash));

    // The public query succeeds with the database's ordinary limits and owns
    // its one read slot until the actual retained reply is released.
    let held = within(
        owner
            .http_cache_query(Weight::Block)
            .unwrap()
            .submit(|reader| (reader.top_header(), reader.top_key_block()))
            .unwrap()
            .wait_retained(),
    )
    .await
    .unwrap();
    assert_eq!(held.value.0, Ok(Some(blocks[1].header())));
    assert_eq!(held.value.1, Ok(Some(key.header())));
    assert_eq!(owner.available().0, 0);
    assert!(matches!(
        owner.http_cache_query(Weight::Block),
        Err(Error::Busy)
    ));
    drop(held);
    assert_eq!(owner.available(), capacity);
    owner.stop();
    within(owner.join()).await;
    drop(owner);

    // A database reopen validates its complete tip, and ordinary import uses
    // the configured record limit for writes too. Use the supported per-view
    // read limit over these unchanged committed bytes instead. This refusal
    // exercises Metadata directly, not a public Importer query or a fake Reader.
    {
        let committed = node.db.view().unwrap();
        assert_eq!(
            committed.block(micro_hash).unwrap(),
            Some(blocks[1].clone())
        );
        let record = ae_tx::storage::encode(
            &micro.transactions[0],
            committed.config().transaction_record(),
        )
        .unwrap();
        let reads = ReadConfig {
            max_transaction_record_bytes: record.len().checked_sub(1).unwrap(),
            ..committed.config().clone()
        };
        let view = View::load_with_config(committed.source().clone(), reads).unwrap();
        assert_eq!(view.status(), committed.status());
        assert_eq!(view.block(key_hash).unwrap(), Some(key.clone()));
        let mut metadata = Metadata {
            source: Some(Source::Chain(view)),
            limits,
        };
        assert_eq!(metadata.top_header(), Ok(Some(blocks[1].header())));
        assert_eq!(metadata.header(key_hash), Ok(Some(key.header())));
        assert_eq!(
            metadata.top_key_block(),
            Err(Error::Storage(repository::Error::TransactionStorage(
                ae_tx::storage::Error::ResourceLimit,
            ))),
        );
        // Failed full reconstruction neither substitutes the previous key nor
        // changes the readable header or stored transaction.
        assert_eq!(metadata.top_header(), Ok(Some(blocks[1].header())));
        assert_eq!(metadata.header(key_hash), Ok(Some(key.header())));
        assert_eq!(
            committed.block(micro_hash).unwrap(),
            Some(blocks[1].clone())
        );
    }
    node.stop_worker();
}
