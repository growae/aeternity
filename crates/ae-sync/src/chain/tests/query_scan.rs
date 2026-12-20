use super::*;
use crate::jobs;
use repository::retention::Tree;

#[tokio::test]
async fn scan_waits_for_shared_queue_and_releases_cancelled_reads() {
    let (_temp, importer) = setup(Config {
        jobs: 1,
        ..Default::default()
    });
    let mut config = crate::gc_scan::Config::default();
    config.policy.rate = None;
    let owner = jobs::Owner::new(config.policy, config.limits).unwrap();
    let queue = owner.handle();
    let held = queue.ask().await.unwrap();
    let worker = crate::blocking::Pool::new(1, 1, 128 << 20).unwrap();
    let scan = |tree| {
        importer
            .scan_key_tree(
                &worker,
                tree,
                Some(queue.clone()),
                Duration::from_secs(10),
                || true,
            )
            .unwrap()
    };
    let available = worker.available();
    let read = importer.current().unwrap().wait_retained().await.unwrap();
    assert_eq!(within(scan(Tree::Calls).wait()).await, Ok(0));
    drop(read);
    let pending = scan(Tree::Accounts);
    within(async {
        while queue.status().waiting != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    // Ordinary status reads must still complete during a rate-limited scan.
    within(importer.current().unwrap().wait()).await.unwrap();
    assert!(matches!(
        importer.scan_key_tree(&worker, Tree::Calls, None, Duration::from_secs(10), || true),
        Err(Error::Busy)
    ));
    drop(pending);
    within(async {
        while queue.status().waiting != 0 || worker.available() != available {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert_eq!(queue.status().active, 1);
    drop(held);
    assert!(within(scan(Tree::Accounts).wait()).await.unwrap() > 100);
    assert_eq!(queue.status().active, 0);
    assert_eq!(
        within(
            importer
                .scan_key_tree(
                    &worker,
                    Tree::Accounts,
                    None,
                    Duration::from_secs(10),
                    || false
                )
                .unwrap()
                .wait()
        )
        .await,
        Err(Error::Stale)
    );
    worker.stop();
    within(worker.join()).await;
    importer.stop();
    within(importer.join()).await;
    within(owner.shutdown()).await;
}
