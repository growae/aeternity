use super::*;
use crate::test_support::{Node, ledger_fixtures as fixtures};
use ae_p2p::noise;
use ae_protocol::NetworkProfile;

async fn setup() -> (
    Node,
    Arc<Context<Otp26>>,
    watch::Sender<bool>,
    network::Service,
) {
    let config = Config {
        read_jobs: 2,
        read_threads: 1,
        read_bytes: 160 << 20,
        timeout: Duration::from_secs(2),
        ..Default::default()
    };
    setup_with(config).await
}

async fn setup_with(
    config: Config,
) -> (
    Node,
    Arc<Context<Otp26>>,
    watch::Sender<bool>,
    network::Service,
) {
    let node = Node::new();
    let profile = NetworkProfile::mainnet();
    let importer = Importer::new(
        node.db.clone(),
        fixtures::execution(&profile),
        fixtures::rules(node.db.view().unwrap().identity().genesis),
        Default::default(),
    )
    .unwrap();
    let mut network_config = network::Config {
        listen: None,
        ..Default::default()
    };
    network_config.startup.include_default_peers = false;
    network_config.registry.policy.maximum_outbound = 0.into();
    network_config.registry.policy.maximum_probes = 0.into();
    let (network, _events, _pool, service) = network::create(
        node.db.clone(),
        node.client(),
        Arc::new(noise::Identity::from_secret([1; 32])),
        profile,
        network_config,
    )
    .await
    .unwrap();
    let reads = config.read_pool().unwrap();
    let (stop, requested) = watch::channel(false);
    let regulator_owner = crate::jobs::Owner::new(
        crate::chain::sync::default_regulator_policy(),
        Default::default(),
    )
    .unwrap();
    let context = Arc::new(Context {
        regulator: crate::chain::sync::Regulator::new(regulator_owner.handle()),
        importer: Arc::new(importer),
        network,
        config,
        reads,
        policy_source: None,
        stopped: AtomicBool::new(false),
        requested,
        wake: watch::channel(()).0,
        shared: Mutex::new(shared::Book::new()),
        headers: Mutex::new(BTreeMap::new()),
    });
    (node, context, stop, service)
}
async fn finish(context: Arc<Context<Otp26>>, service: network::Service) {
    context.stopped.store(true, Ordering::Release);
    context.reads.stop();
    context.reads.join().await;
    context.importer.stop();
    context.importer.join().await;
    context.network.shutdown();
    assert!(service.run().await.status.joined);
}
#[tokio::test]
async fn live_queries_read_current_storage_and_retire_completed_unread_results() {
    let (_node, context, stop, service) = setup().await;
    let inactive = context.clone().progress().unwrap().wait().await.unwrap();
    assert_eq!(inactive, lifecycle::progress(&[], 0, 0).unwrap());
    assert_eq!(context.estimate(42), Ok(None));
    assert_eq!(context.clone().height().unwrap().wait().await, Ok(0));
    let block = fixtures::blocks(&NetworkProfile::mainnet()).remove(0);
    context
        .importer
        .import_block(block.encode().unwrap(), u64::MAX - 600_000)
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(context.clone().height().unwrap().wait().await, Ok(1));
    let ((client, _events, driver), (remote, _events2, driver2)) =
        crate::test_support::pair(7, 8).await;
    let driver = tokio::spawn(driver.run());
    let driver2 = tokio::spawn(driver2.run());
    let header = fixtures::blocks(&NetworkProfile::mainnet())[2].header();
    let limits = coordination::Limits::default();
    let task = coordination::Chain::from_header(42, client.peer(), &header, limits).unwrap();
    context
        .shared
        .lock()
        .unwrap()
        .join(&task, &client, limits, 1)
        .unwrap();
    let progress = context.clone().progress().unwrap().wait().await.unwrap();
    assert_eq!(
        (progress.syncing, progress.task, progress.target),
        (true, Some(42), 2)
    );
    assert_eq!(progress.percent, 50.0);
    assert_eq!(
        context.estimate(42),
        Err(Error::Statistics(statistics::Error::UndefinedEstimate))
    );
    context
        .importer
        .database()
        .rollback(repository::rollback::Target::Height(0), Default::default())
        .unwrap();
    assert_eq!(
        context
            .clone()
            .progress()
            .unwrap()
            .wait()
            .await
            .unwrap()
            .percent,
        0.0
    );
    let unread = context.clone().height().unwrap();
    context.reads.drain().await;
    stop.send_replace(true);
    assert_eq!(unread.wait().await, Err(Error::Closed));
    assert!(matches!(context.clone().progress(), Err(Error::Closed)));
    assert_eq!(context.estimate(42), Err(Error::Closed));
    client.shutdown();
    remote.shutdown();
    driver.await.unwrap();
    driver2.await.unwrap();
    finish(context, service).await;
}

#[tokio::test]
async fn live_progress_is_idle_between_a_failed_import_and_a_fresh_task() {
    use crate::chain;
    use shared::{Assignment::Run, Membership, Operation, Payload};

    let (_node, context, _stop, service) = setup().await;
    let blocks = fixtures::blocks(&NetworkProfile::mainnet());
    context
        .importer
        .import_block(blocks[0].encode().unwrap(), u64::MAX - 600_000)
        .unwrap()
        .wait()
        .await
        .unwrap();
    let selected = Point {
        height: 1,
        hash: blocks[0].hash().unwrap(),
    };
    let ((first, _events, _driver), (other, _events2, _driver2)) =
        crate::test_support::pair(7, 8).await;
    let limits = context.config.coordination_limits();
    let join = |id, client: &net::Client| {
        let task = coordination::Chain::from_header(id, client.peer(), &blocks[2].header(), limits)
            .unwrap();
        let joined = context
            .shared
            .lock()
            .unwrap()
            .join(&task, client, limits, 1)
            .unwrap();
        assert!(matches!(joined, shared::Join::Joined(actual) if actual == id));
        Membership::new(context.clone(), client.clone(), id)
    };
    let progress = || context.clone().progress().unwrap().wait();
    let member = join(42, &first);
    let active = lifecycle::Progress {
        syncing: true,
        percent: 50.0,
        target: 2,
        task: Some(42),
    };
    assert_eq!(progress().await.unwrap(), active);
    {
        let mut book = context.shared.lock().unwrap();
        let Run(agree, Operation::Agree(target)) = book.next(42, &first, &context).unwrap() else {
            panic!("expected agreement")
        };
        book.agreed(&agree, selected, selected, selected).unwrap();
        let Run(fill, Operation::Fill { .. }) = book.next(42, &first, &context).unwrap() else {
            panic!("expected successor request")
        };
        book.successors(&fill, vec![target], limits).unwrap();
        let Run(get, Operation::Get { point, reserved }) = book.next(42, &first, &context).unwrap()
        else {
            panic!("expected generation request")
        };
        drop(reserved);
        book.received(&get, point, Payload::Local(point)).unwrap();
        let Run(post, Operation::Post(mut items)) = book.next(42, &first, &context).unwrap() else {
            panic!("expected generation post")
        };
        // Inject the failure at the posting boundary. No second block was committed.
        let failure = Error::Import(chain::Failure {
            progress: Some(Default::default()),
            error: chain::Error::Validation {
                operational: true,
                reason: "fixture".into(),
            },
        });
        let (item, _) = items.pop().unwrap();
        book.post_failed(&post, item, failure.clone(), items)
            .unwrap();
        assert!(matches!(book.snapshot(42, &first), Err(error) if error == failure));
    }
    drop(member);
    // aec_sync:sync_progress reports idle even when the node is behind.
    // Both HTTP status versions use this live query, independently of height.
    assert_eq!(
        progress().await.unwrap(),
        lifecycle::Progress {
            syncing: false,
            percent: 100.0,
            target: 0,
            task: None,
        }
    );
    assert_eq!(context.estimate(42), Ok(None));
    assert_eq!(context.clone().height().unwrap().wait().await, Ok(1));
    let retry = join(43, &other);
    assert_eq!(
        progress().await.unwrap(),
        lifecycle::Progress {
            task: Some(43),
            ..active
        }
    );
    assert_eq!(context.clone().height().unwrap().wait().await, Ok(1));
    drop(retry);
    finish(context, service).await;
}

#[tokio::test]
async fn late_peer_can_advance_to_a_higher_tip_after_another_peer_finishes() {
    use shared::{
        Assignment::{Finished, Run},
        Join, Operation, Payload,
    };

    let (_node, context, _stop, service) = setup().await;
    let ((first, _events, _driver), (newer, _events2, _driver2)) =
        crate::test_support::pair(7, 8).await;
    let limits = context.config.coordination_limits();
    let blocks = fixtures::blocks(&NetworkProfile::mainnet());
    let low =
        coordination::Chain::from_header(1, first.peer(), &blocks[0].header(), limits).unwrap();
    let high =
        coordination::Chain::from_header(2, newer.peer(), &blocks[2].header(), limits).unwrap();
    let one = low.target();
    let two = high.target();
    context
        .importer
        .import_block(blocks[0].encode().unwrap(), u64::MAX - 600_000)
        .unwrap()
        .wait()
        .await
        .unwrap();
    let get = {
        let mut book = context.shared.lock().unwrap();
        assert!(matches!(
            book.join(&low, &first, limits, 1),
            Ok(Join::Joined(1))
        ));
        let Run(agree, Operation::Agree(_)) = book.next(1, &first, &context).unwrap() else {
            panic!("expected agreement")
        };
        book.agreed(&agree, one, one, one).unwrap();
        let Run(fill, Operation::Fill { .. }) = book.next(1, &first, &context).unwrap() else {
            panic!("expected first successor request")
        };
        book.successors(&fill, vec![], limits).unwrap();
        let Run(forward, Operation::Forward(hash)) = book.next(1, &first, &context).unwrap() else {
            panic!("expected first peer's final generation")
        };
        assert_eq!(hash, one.hash);
        // Hold the first peer's reply until its task has a second peer
        // and an outstanding successor request for a higher key block.
        assert!(matches!(
            book.join(&high, &newer, limits, 2),
            Ok(Join::Joined(1))
        ));
        let Run(next, Operation::Fill { from, target }) = book.next(1, &newer, &context).unwrap()
        else {
            panic!("expected the higher peer's successor request")
        };
        assert_eq!((from, target), (one.hash, two.hash));
        book.forwarded(&forward, one).unwrap();
        assert!(matches!(book.next(1, &first, &context), Ok(Finished)));
        book.detach(1, &first, limits);
        book.successors(&next, vec![two], limits).unwrap();
        let Run(get, Operation::Get { point, reserved }) = book.next(1, &newer, &context).unwrap()
        else {
            panic!("the first peer's completion discarded the higher generation")
        };
        assert_eq!(point, two);
        drop(reserved);
        get
    };
    let progress = context.clone().progress().unwrap().wait().await.unwrap();
    assert_eq!(
        (progress.task, progress.target, progress.percent),
        (Some(1), 2, 50.0)
    );
    // Exercise the local generation path after the key becomes available.
    for block in &blocks[1..=2] {
        context
            .importer
            .import_block(block.encode().unwrap(), u64::MAX - 600_000)
            .unwrap()
            .wait()
            .await
            .unwrap();
    }
    {
        let mut book = context.shared.lock().unwrap();
        book.received(&get, two, Payload::Local(two)).unwrap();
        let Run(post, Operation::Post(items)) = book.next(1, &newer, &context).unwrap() else {
            panic!("expected the higher generation to be posted")
        };
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].0.point, two);
        book.posted(&post, two, two).unwrap();
        book.post_complete(&post, &[], 3).unwrap();
        let Run(fill, Operation::Fill { from, .. }) = book.next(1, &newer, &context).unwrap()
        else {
            panic!("expected successors at the new cursor")
        };
        assert_eq!(from, two.hash);
        book.successors(&fill, vec![], limits).unwrap();
        let Run(forward, Operation::Forward(hash)) = book.next(1, &newer, &context).unwrap() else {
            panic!("expected the higher peer's final generation")
        };
        assert_eq!(hash, two.hash);
        book.forwarded(&forward, two).unwrap();
        assert!(matches!(book.next(1, &newer, &context), Ok(Finished)));
        book.detach(1, &newer, limits);
        assert_eq!(book.statistics().terminated, 1);
    }
    assert_eq!(context.clone().height().unwrap().wait().await, Ok(2));
    finish(context, service).await;
}

#[tokio::test]
async fn live_query_capacity_cancellation_and_recovery_belong_to_the_sync_owner() {
    let (_node, context, _stop, service) = setup().await;
    let (entered_tx, entered) = tokio::sync::oneshot::channel();
    let (release, blocked) = std::sync::mpsc::channel();
    let active = context
        .reads
        .submit(1, move |_| {
            entered_tx.send(()).unwrap();
            blocked.recv().unwrap();
        })
        .unwrap();
    entered.await.unwrap();
    let queued = context.clone().height().unwrap();
    assert!(matches!(context.clone().progress(), Err(Error::Busy)));
    drop(queued);
    release.send(()).unwrap();
    active.await.unwrap();
    context.reads.drain().await;
    assert_eq!(context.reads.available(), (2, context.config.read_bytes));
    assert_eq!(context.clone().height().unwrap().wait().await, Ok(0));
    *context.importer.context.recovery.lock().unwrap() =
        Some(super::super::super::Error::RecoveryRequired);
    assert!(matches!(
        context.clone().progress(),
        Err(Error::Policy(super::super::super::Error::RecoveryRequired))
    ));
    finish(context, service).await;
}

async fn assert_pending<F: std::future::Future>(mut future: std::pin::Pin<&mut F>) {
    std::future::poll_fn(|cx| {
        assert!(future.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
}

#[tokio::test]
async fn waiting_read_uses_the_committed_height_after_capacity_returns() {
    let (_node, context, stop, service) = setup().await;
    let owner = Arc::downgrade(&(context.clone() as Arc<dyn Source>));
    let all_bytes = context.reads.reserve(context.config.read_bytes).unwrap();
    assert!(matches!(context.clone().progress(), Err(Error::Busy)));
    let mut queued = Box::pin(reserve_live(
        &owner,
        stop.subscribe(),
        context.config.timeout,
    ));
    // One slot is held by the producer. The queued read is waiting for bytes.
    assert_pending(queued.as_mut()).await;
    assert_eq!(context.reads.available(), (0, 0));
    let block = fixtures::blocks(&NetworkProfile::mainnet()).remove(0);
    context
        .importer
        .import_block(block.encode().unwrap(), u64::MAX - 600_000)
        .unwrap()
        .wait()
        .await
        .unwrap();
    drop(all_bytes);
    let (source, slot) = queued.await.unwrap();
    let height = source.read_height(slot).unwrap().wait().await.unwrap();
    assert_eq!(height, 1);
    context.reads.drain().await;
    assert_eq!(context.reads.available(), (2, context.config.read_bytes));
    finish(context, service).await;
}

#[tokio::test]
async fn live_wait_timeout_cancellation_and_shutdown_return_all_credits() {
    let (_node, context, stop, service) = setup().await;
    let owner = Arc::downgrade(&(context.clone() as Arc<dyn Source>));
    let all_bytes = context.reads.reserve(context.config.read_bytes).unwrap();
    assert!(matches!(
        reserve_live(&owner, stop.subscribe(), Duration::ZERO).await,
        Err(Error::Busy)
    ));
    assert_eq!(context.reads.available(), (1, 0));
    let mut queued = Box::pin(reserve_live(
        &owner,
        stop.subscribe(),
        context.config.timeout,
    ));
    assert_pending(queued.as_mut()).await;
    assert_eq!(context.reads.available(), (0, 0));
    drop(queued);
    assert_eq!(context.reads.available(), (1, 0));
    let mut waiting = Box::pin(reserve_live(
        &owner,
        stop.subscribe(),
        context.config.timeout,
    ));
    assert_pending(waiting.as_mut()).await;
    stop.send_replace(true);
    assert!(matches!(waiting.await, Err(Error::Closed)));
    drop(all_bytes);
    assert_eq!(context.reads.available(), (2, context.config.read_bytes));
    finish(context, service).await;
}

#[tokio::test]
async fn live_queries_charge_the_header_and_bounded_task_snapshot() {
    let (_node, context, stop, service) = setup().await;
    let owner = Arc::downgrade(&(context.clone() as Arc<dyn Source>));
    let header = context
        .importer
        .database()
        .read_config()
        .header_read_weight()
        .unwrap();
    let bytes = header + context.config.peers * std::mem::size_of::<lifecycle::Task>();
    let full = context.reads.available();
    let held = context.reads.reserve(full.1 - bytes).unwrap();
    let query = context.clone().progress().unwrap();
    assert_eq!(context.reads.available(), (0, 0));
    assert_eq!(
        query.wait().await.unwrap(),
        lifecycle::progress(&[], 0, 0).unwrap()
    );
    assert_eq!(context.reads.available(), (1, bytes));
    let (source, slot) = reserve_live(&owner, stop.subscribe(), Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(source.read_height(slot).unwrap().wait().await, Ok(0));
    drop(held);

    // Neither the synchronous nor waiting entry point can borrow the
    // decoder's last byte or exceed the configured slot count.
    let held = context.reads.reserve(full.1 - bytes + 1).unwrap();
    assert!(matches!(context.clone().height(), Err(Error::Busy)));
    assert!(matches!(
        reserve_live(&owner, stop.subscribe(), Duration::ZERO).await,
        Err(Error::Busy)
    ));
    assert_eq!(context.reads.available(), (1, bytes - 1));
    drop(held);
    assert_eq!(context.reads.available(), full);
    finish(context, service).await;
}

#[tokio::test]
async fn queued_peer_reads_do_not_block_live_progress_and_height() {
    use std::{future::Future, task::Poll};

    let (_node, context, stop, service) = setup_with(Config::default()).await;
    let owner = Arc::downgrade(&(context.clone() as Arc<dyn Source>));
    let full = context.reads.available();
    let weight = context.config.read_weight().unwrap();
    assert!(weight <= full.1 && full.1 < weight * 2);
    let peer = context.reads.reserve_wait(weight).await.unwrap();
    let mut queued = Box::pin(context.reads.reserve_wait(weight));
    std::future::poll_fn(|cx| {
        assert!(queued.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;

    let (source, slot) = reserve_live(&owner, stop.subscribe(), Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(
        source.read_progress(slot).unwrap().wait().await.unwrap(),
        lifecycle::progress(&[], 0, 0).unwrap()
    );
    assert_eq!(context.clone().height().unwrap().wait().await, Ok(0));
    assert_eq!(context.reads.available(), (full.0 - 1, full.1 - weight));
    drop(peer);
    drop(queued.await.unwrap());
    assert_eq!(context.reads.available(), full);
    finish(context, service).await;
}
