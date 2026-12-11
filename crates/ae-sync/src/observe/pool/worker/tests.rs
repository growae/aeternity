use super::*;
use std::sync::mpsc;

fn manual() -> Options {
    Options {
        interval_ms: None,
        ..Default::default()
    }
}
fn settle(client: &Client, predicate: impl Fn(&Info) -> bool) {
    let until = Instant::now() + Duration::from_secs(3);
    while !predicate(&client.info()) {
        assert!(
            Instant::now() < until,
            "pool metric callback timeout: {:?}",
            client.info()
        );
        thread::sleep(Duration::from_millis(1));
    }
}
type Reply = mpsc::Sender<Result<BigInt, Error>>;
fn controlled(options: Options, limits: reporter::Limits) -> (Owner, mpsc::Receiver<Reply>) {
    let (send, receive) = mpsc::channel();
    let source = Arc::new(move || {
        let (reply, value) = mpsc::channel();
        send.send(reply).map_err(|_| Error::Source)?;
        value
            .recv_timeout(Duration::from_secs(3))
            .map_err(|_| Error::Source)?
    });
    (
        Owner::with_source(source, options, limits).unwrap(),
        receive,
    )
}
fn pending(client: &Client) -> Data {
    client.get(&Points::Many(Probe::default_points())).unwrap()
}

#[test]
fn overlapping_callbacks_reset_and_configuration_keep_native_completion_order() {
    let (mut owner, reads) = controlled(manual(), Default::default());
    let client = owner.client();
    assert!(pending(&client).is_empty());
    assert_eq!(client.sample().unwrap(), 1);
    let first = reads.recv_timeout(Duration::from_secs(3)).unwrap();
    assert_eq!(client.sample().unwrap(), 2);
    let second = reads.recv_timeout(Duration::from_secs(3)).unwrap();
    second.send(Ok(22.into())).unwrap();
    settle(&client, |i| i.completed == 1);
    assert_eq!(
        pending(&client),
        vec![(Part::atom("pending_txs"), 22.into())]
    );
    first.send(Ok(11.into())).unwrap();
    settle(&client, |i| i.completed == 2);
    assert_eq!(client.info().stale, 1);
    assert_eq!(
        pending(&client),
        vec![(Part::atom("pending_txs"), 22.into())]
    );
    client.sample().unwrap();
    let third = reads.recv_timeout(Duration::from_secs(3)).unwrap();
    client.reset().unwrap();
    assert!(pending(&client).is_empty());
    client
        .configure(&Options {
            datapoints: vec![],
            ..manual()
        })
        .unwrap();
    third.send(Ok(33.into())).unwrap();
    settle(&client, |i| i.completed == 3);
    assert!(client.get(&Points::default_points()).unwrap().is_empty());
    assert_eq!(
        pending(&client),
        vec![(Part::atom("pending_txs"), 33.into())]
    );
    client.sample().unwrap();
    settle(&client, |i| i.completed == 4);
    assert!(pending(&client).is_empty());
    assert!(reads.try_recv().is_err());
    owner.finish();
    let info = client.info();
    assert!(info.joined && !info.running && info.pending == 0 && info.pending_bytes == 0);
    assert_eq!(client.get(&Points::default_points()), Err(Error::Closed));
}

#[test]
fn callback_failure_and_queue_refusal_preserve_cache_and_join_accepted_work() {
    let limits = reporter::Limits {
        requests: 1,
        ..Default::default()
    };
    let (mut owner, reads) = controlled(manual(), limits);
    let client = owner.client();
    client.sample().unwrap();
    reads
        .recv_timeout(Duration::from_secs(3))
        .unwrap()
        .send(Ok(7.into()))
        .unwrap();
    settle(&client, |i| i.completed == 1);
    let sequence = client.sample().unwrap();
    let failed = reads.recv_timeout(Duration::from_secs(3)).unwrap();
    assert_eq!(client.sample(), Err(Error::Busy));
    assert_eq!(client.info().latest, Some(sequence));
    failed.send(Err(Error::Source)).unwrap();
    settle(&client, |i| i.completed == 2);
    assert_eq!(
        pending(&client),
        vec![(Part::atom("pending_txs"), 7.into())]
    );
    assert_eq!(client.info().failed, 1);
    client.sample().unwrap();
    let accepted = reads.recv_timeout(Duration::from_secs(3)).unwrap();
    client.shutdown();
    assert_eq!(client.sample(), Err(Error::Closed));
    accepted.send(Ok(9.into())).unwrap();
    owner.finish();
    assert_eq!(client.info().completed, 3);
    assert_eq!(client.info().pending_bytes, 0);
    assert!(client.info().joined);
}

#[test]
fn native_immediate_sampling_and_pending_timer_options_are_distinct() {
    let (mut owner, reads) = controlled(
        Options {
            interval_ms: Some(40),
            ..Default::default()
        },
        Default::default(),
    );
    let client = owner.client();
    let initial = reads.recv_timeout(Duration::from_secs(3)).unwrap();
    client.configure(&manual()).unwrap();
    initial.send(Ok(1.into())).unwrap();
    // Changing to infinity leaves the already scheduled timer. Its callback
    // runs once and sees infinity when deciding whether to schedule another.
    reads
        .recv_timeout(Duration::from_secs(3))
        .unwrap()
        .send(Ok(2.into()))
        .unwrap();
    settle(&client, |i| i.completed == 2 && !i.timer_pending);
    assert!(reads.recv_timeout(Duration::from_millis(100)).is_err());
    assert_eq!(client.info().accepted, 2);
    client
        .configure(&Options {
            interval_ms: Some(1),
            ..Default::default()
        })
        .unwrap();
    assert!(
        reads.recv_timeout(Duration::from_millis(30)).is_err(),
        "setopts does not create a timer from infinity"
    );
    client.sample().unwrap();
    reads
        .recv_timeout(Duration::from_secs(3))
        .unwrap()
        .send(Ok(3.into()))
        .unwrap();
    settle(&client, |i| i.completed == 3);
    assert!(
        reads.recv_timeout(Duration::from_millis(30)).is_err(),
        "manual sampling does not start a timer"
    );
    owner.finish();
    assert!(client.info().joined);
}

#[tokio::test]
async fn sampling_uses_current_pool_tables_across_visibility_and_worker_replacement() {
    use crate::test_support::{Node, transaction, within};
    let mut node = Node::new();
    let (binding_owner, binding) = bindings::Owner::new(&node.db);
    let mut owner = Owner::spawn(binding.clone(), manual(), Default::default()).unwrap();
    let client = owner.client();
    let sample = |expected: u64| {
        let before = client.info().completed;
        client.sample().unwrap();
        settle(&client, |i| i.completed == before + 1);
        assert_eq!(
            pending(&client),
            vec![(Part::atom("pending_txs"), expected.into())]
        );
    };
    sample(0);
    let old = node.client();
    binding_owner.install(bindings::Pool::new(old.clone()), 1);
    within(old.force_push(transaction()).unwrap())
        .await
        .unwrap();
    sample(1);
    within(
        old.candidate(1_000_000, Default::default(), Default::default())
            .unwrap(),
    )
    .await
    .unwrap();
    within(old.force_push(transaction()).unwrap())
        .await
        .unwrap();
    assert_eq!(old.info().pool.active + old.info().pool.visited, 2);
    sample(2);
    binding_owner.withdraw();
    assert!(binding.current().is_none());
    sample(2);
    node.stop_worker();
    sample(0);
    let worker = ae_storage::pool::worker::Worker::spawn(
        node.db.clone(),
        ae_protocol::NetworkProfile::mainnet(),
        Default::default(),
        ae_storage::pool::worker::Settings {
            origins_interval: None,
            ..Default::default()
        },
    )
    .unwrap();
    let next = worker.client();
    binding_owner.install(bindings::Pool::new(next.clone()), 2);
    sample((next.info().pool.active + next.info().pool.visited) as u64);
    binding_owner.close();
    sample((next.info().pool.active + next.info().pool.visited) as u64);
    owner.finish();
    worker.shutdown().unwrap();
    assert!(client.info().joined && !old.same_worker(&next));
}
