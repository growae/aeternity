use super::*;
use ae_sync::quota::{ReadError, Selection, Source};
use std::sync::atomic::{AtomicUsize, Ordering};
#[tokio::test]
async fn received_quota_is_late_wide_and_precedes_empty_peer_reads_while_created_bypasses() {
    within(async {
        let node = Node::new();
        let running = Running::start(&node, 0).await;
        let reads = Arc::new(AtomicUsize::new(0));
        let count = reads.clone();
        let source: Arc<dyn Source> = Arc::new(move || {
            count.fetch_add(1, Ordering::SeqCst);
            Err(ReadError::Value)
        });
        let cfg = Config {
            peer_limit: 8,
            received_peers: 16,
            ..Default::default()
        };
        assert!(matches!(
            running.conductor(&node, None, cfg.clone()),
            Err(Error::Configuration)
        ));
        let (mut h, s) = conductor::create_with_quota(
            node.db.clone(),
            running.network.clone(),
            running.sync.clone(),
            None,
            cfg,
            Some(source),
        )
        .unwrap();
        assert_eq!(reads.load(Ordering::SeqCst), 0);
        let task = tokio::spawn(s.run());
        let importer = download_importer(&node, Default::default());
        let blocks = common::ledger_fixtures::blocks(&NetworkProfile::mainnet());
        importer
            .import_created_block(blocks[0].encode().unwrap(), u64::MAX - 600_000)
            .unwrap()
            .wait()
            .await
            .unwrap();
        let first = observed(&mut h, 1).await;
        assert_eq!((reads.load(Ordering::SeqCst), first.sent), (0, 0));
        importer
            .import_block(blocks[1].encode().unwrap(), u64::MAX - 600_000)
            .unwrap()
            .wait()
            .await
            .unwrap();
        let ended = within(task).await.unwrap();
        assert_eq!(ended.last_error, Some(Error::Selection(ReadError::Value)));
        assert_eq!(ended.cursor, first.cursor);
        assert_eq!((ended.records, ended.sent, ended.failed), (1, 0, 0));
        assert!(ended.joined);
        assert_eq!(reads.load(Ordering::SeqCst), 1);
        importer.stop();
        importer.join().await;
        running.stop().await;
        let node = Node::new();
        let mut running = Running::start(&node, 2).await;
        let reads = Arc::new(AtomicUsize::new(0));
        let count = reads.clone();
        let source: Arc<dyn Source> = Arc::new(move || {
            count.fetch_add(1, Ordering::SeqCst);
            Selection::captured(num_bigint::BigInt::from(1) << 256usize)
        });
        let (mut h, s) = conductor::create_with_quota(
            node.db.clone(),
            running.network.clone(),
            running.sync.clone(),
            None,
            Config::default(),
            Some(source),
        )
        .unwrap();
        let task = tokio::spawn(s.run());
        let importer = download_importer(&node, Default::default());
        importer
            .import_block(blocks[0].encode().unwrap(), u64::MAX - 600_000)
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert_eq!(observed(&mut h, 1).await.sent, 2);
        assert_eq!(reads.load(Ordering::SeqCst), 1);
        assert_eq!(
            running
                .drain_blocks(&node)
                .await
                .iter()
                .map(Vec::len)
                .sum::<usize>(),
            2
        );
        importer.stop();
        importer.join().await;
        stop(h, task).await;
        running.stop().await;
    })
    .await;
}
