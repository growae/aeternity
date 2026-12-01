use super::*;
use ae_p2p::connection_policy::{Error, Reader, Source, Timeout};
use std::time::Instant;

struct Policy {
    value: Mutex<Result<Duration, Error>>,
    reads: Mutex<Vec<Instant>>,
}
impl Policy {
    fn new(value: Result<Duration, Error>) -> Arc<Self> {
        Arc::new(Self {
            value: Mutex::new(value),
            reads: Mutex::new(Vec::new()),
        })
    }
    fn config(self: &Arc<Self>) -> observe::Config {
        observe::Config {
            interval: Duration::from_secs(30),
            peer_count_policy: Some(Reader::new(self.clone())),
            ..Default::default()
        }
    }
}
impl Source for Policy {
    fn timeout(&self, which: Timeout) -> Result<Duration, Error> {
        assert_eq!(which, Timeout::PeerCount);
        self.reads.lock().unwrap().push(Instant::now());
        *self.value.lock().unwrap()
    }
    fn share(&self) -> Result<ae_types::Unsigned, Error> {
        panic!("unused share")
    }
    fn connected_percent(&self) -> Result<u8, Error> {
        panic!("unused percentage")
    }
}

#[tokio::test]
async fn live_peer_count_policy_keeps_armed_timer_and_fails_after_logging() {
    for failure in [Error::Value, Error::Unavailable] {
        let node = Node::new();
        let policy = Policy::new(Ok(Duration::from_millis(200)));
        let mut run = start_monitor(&node, Default::default(), policy.config()).await;
        let mut feed = run.observer.subscribe(None).unwrap();
        await_status(&mut run.observer, |_| {
            policy.reads.lock().unwrap().len() == 1
        })
        .await;
        // Changing the source must not cancel the first deadline or read early.
        *policy.value.lock().unwrap() = Err(failure);
        let status = await_status(&mut run.observer, |s| s.joined).await;
        assert_eq!(status.last_error, Some(observe::Error::Policy(failure)));
        assert_eq!(status.peer_count_samples, 1);
        let reads = policy.reads.lock().unwrap().clone();
        assert_eq!(reads.len(), 2);
        assert!(reads[1].duration_since(reads[0]) >= Duration::from_millis(200));
        let mut categories = Vec::new();
        while let Some(delivery) = within(feed.recv()).await {
            if let observe::Delivery::Record(record) = delivery {
                categories.push(record.category);
            }
        }
        assert_eq!(categories.iter().filter(|c| **c == "peers").count(), 1);
        assert_eq!(categories.last(), Some(&"observer"));
        run.stop().await;
        assert_eq!(policy.reads.lock().unwrap().len(), 2);
    }
}

#[tokio::test]
async fn peer_count_policy_updates_each_next_delay_and_skips_disabled_or_stopped_services() {
    let node = Node::new();
    let policy = Policy::new(Ok(Duration::from_millis(200)));
    let mut run = start_monitor(&node, Default::default(), policy.config()).await;
    await_status(&mut run.observer, |_| {
        policy.reads.lock().unwrap().len() == 1
    })
    .await;
    *policy.value.lock().unwrap() = Ok(Duration::ZERO);
    await_status(&mut run.observer, |s| s.peer_count_samples >= 3).await;
    let status = run.stop().await;
    let reads = policy.reads.lock().unwrap().clone();
    assert_eq!(reads.len() as u64, status.peer_count_samples + 1);
    assert!(reads[1].duration_since(reads[0]) >= Duration::from_millis(200));
    for disabled in [true, false] {
        let policy = Policy::new(Err(Error::Unavailable));
        let mut config = policy.config();
        if disabled {
            config.peer_count_interval = None;
        }
        let mut run = start_monitor(&node, Default::default(), config).await;
        if disabled {
            await_status(&mut run.observer, |s| s.samples > 0).await;
        } else {
            // No await between spawn and shutdown on the current-thread executor.
            run.observer.shutdown();
        }
        assert_eq!(run.stop().await.peer_count_samples, 0);
        assert!(policy.reads.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn invalid_initial_peer_count_policy_joins_workers_without_logging_peers() {
    let node = Node::new();
    let policy = Policy::new(Err(Error::Value));
    let mut run = start_monitor(&node, Default::default(), policy.config()).await;
    let status = await_status(&mut run.observer, |s| s.joined).await;
    assert_eq!(
        status.last_error,
        Some(observe::Error::Policy(Error::Value))
    );
    assert_eq!(run.stop().await.peer_count_samples, 0);
    assert_eq!(policy.reads.lock().unwrap().len(), 1);
}
