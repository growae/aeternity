mod common;
use ae_chain::{block::Block, repository as repo};
use ae_storage::hyperchain;
use ae_sync::chain::{self, Importer, query::blocks::Request};
use common::hyperchain::{Node, Parent, parents::Pair};

#[tokio::test]
async fn history_queries_keep_full_bodies_and_shared_read_credits_through_shutdown() {
    let node = Node::new(0);
    let blocks = node.blocks();
    let owner =
        hyperchain::Owner::start(node.db.clone(), node.config.clone(), Parent::default()).unwrap();
    for block in &blocks {
        owner
            .insert(block, 1_000_000, repo::ledger::Origin::Gossip)
            .unwrap();
    }
    drop(owner);
    let pair = Pair::new(false);
    let (importer, accepted) = Importer::new_hyperchain_scoped(
        node.db.clone(),
        node.config.clone(),
        pair.inputs(),
        chain::Config {
            jobs: 1,
            ..Default::default()
        },
    )
    .unwrap();
    let before = node.db.view().unwrap().status();
    let expected: Vec<_> = blocks
        .iter()
        .filter(|b| matches!(b, Block::Micro(_)) && (1..=3).contains(&b.header().common().height))
        .map(|b| b.encode().unwrap())
        .collect();
    assert!(!expected.is_empty());
    let held = importer
        .micro_blocks_between(1, 3)
        .unwrap()
        .wait_retained()
        .await
        .unwrap();
    assert_eq!(
        held.value
            .iter()
            .map(|b| b.encode().unwrap())
            .collect::<Vec<_>>(),
        expected
    );
    assert!(matches!(
        importer.micro_blocks_between(1, 3),
        Err(chain::Error::Busy)
    ));
    assert!(matches!(
        importer.blocks(Request::Top),
        Err(chain::Error::Busy)
    ));
    drop(held);
    assert!(matches!(
        importer.micro_blocks_between(10, 99).unwrap().wait().await,
        Err(chain::Error::Storage(repo::Error::MissingCanonicalKey(99)))
    ));
    let held = importer
        .micro_blocks_between(1, 3)
        .unwrap()
        .wait_retained()
        .await
        .unwrap();
    assert_eq!(node.db.view().unwrap().status(), before);
    importer.stop();
    importer.join().await;
    assert!(matches!(
        importer.micro_blocks_between(1, 3),
        Err(chain::Error::Closed)
    ));
    assert_eq!(
        held.value
            .iter()
            .map(|b| b.encode().unwrap())
            .collect::<Vec<_>>(),
        expected
    );
    drop((held, accepted));
}
