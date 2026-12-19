use super::*;
use policy::configuration::{Operational, Source, Unavailable};
use std::sync::Mutex;

#[test]
fn standalone_peer_selection_retries_at_the_original_millisecond_boundaries() {
    use discovery::{Pool, Selection, Target};

    let connections = crate::runtime::connection::Config::default();
    assert_eq!(connections.gossip.policy.max_peers, 16);
    let defaults = connections.network.registry.policy.pool;
    assert_eq!(defaults.maximum_update_lapse, 10_800_000);
    assert_eq!(defaults.verified_probability, 1.0);
    assert_eq!(defaults.maximum_rejections, 7);
    let mut custom = defaults.clone();
    custom.standby_times = vec![2, 5];
    custom.maximum_rejections = 3;

    for (settings, delays) in [
        (
            defaults,
            vec![5_000, 15_000, 30_000, 60_000, 120_000, 300_000, 600_000],
        ),
        (custom, vec![2, 5, 5]),
    ] {
        let mut pool = Pool::new(settings).unwrap();
        let peer = peer(1, false);
        let mut now = 0;
        pool.update(now, peer.clone()).unwrap();
        let select =
            |pool: &mut Pool, time| pool.random_select(time, Target::Both, |_| true).unwrap();
        assert_eq!(select(&mut pool, now), Selection::Selected(peer.clone()));
        for delay in delays {
            pool.reject(now, peer.id).unwrap();
            assert_eq!(select(&mut pool, now), Selection::Wait(delay));
            now += delay;
            assert_eq!(select(&mut pool, now - 1), Selection::Wait(1));
            assert_eq!(select(&mut pool, now), Selection::Selected(peer.clone()));
        }
        pool.reject(now, peer.id).unwrap();
        assert_eq!(select(&mut pool, now), Selection::Unavailable);
        assert!(pool.find(peer.id).is_none());
    }
}

struct Wall {
    now: Mutex<num_bigint::BigInt>,
    reads: std::sync::atomic::AtomicUsize,
}
impl clock::Source for Wall {
    fn now(&self) -> num_bigint::BigInt {
        self.reads.fetch_add(1, Ordering::Relaxed);
        self.now.lock().unwrap().clone()
    }
}

#[test]
fn wall_clock_and_unblock_policy_are_captured_once_for_durable_recovery() {
    for fault in [Fault::Before, Fault::Absent, Fault::After] {
        let temp = Temp::new();
        let database = db(&temp);
        let mut core = faulty(database);
        let clock = Arc::new(Wall {
            now: Mutex::new(100.into()),
            reads: Default::default(),
        });
        core.wall_clock = Some(clock::Reader::new(clock.clone()));
        let mut policy = Operational::from(&policy::Config::default());
        policy.unblock_interval = 5.into();
        let live = Arc::new(Live(Mutex::new(Some(Arc::new(policy.clone())))));
        core.policy_source = Some(live.clone());
        core.apply(0, Command::Add(peer(1, false))).unwrap();
        drain(&mut core);
        core.store.fault = fault;
        assert!(
            core.apply(0, Command::Block(policy::Info::from(&peer(1, false))))
                .is_err()
        );
        let reads = clock.reads.load(Ordering::Relaxed);
        *clock.now.lock().unwrap() = 105.into();
        policy.unblock_interval = (-1).into();
        *live.0.lock().unwrap() = Some(Arc::new(policy));
        core.recover().unwrap();
        assert_eq!(clock.reads.load(Ordering::Relaxed), reads);
        assert_eq!(
            core.apply(1, Command::IsBlocked(key(1))).unwrap(),
            Outcome::Bool(matches!(fault, Fault::After))
        );
        *clock.now.lock().unwrap() = 99.into();
        assert_eq!(
            core.apply(2, Command::IsBlocked(key(1))).unwrap(),
            Outcome::Bool(matches!(fault, Fault::After))
        );
        *clock.now.lock().unwrap() = 106.into();
        assert_eq!(
            core.apply(3, Command::IsBlocked(key(1))).unwrap(),
            Outcome::Bool(false)
        );
        let reads = clock.reads.load(Ordering::Relaxed);
        *live.0.lock().unwrap() = None;
        core.apply(4, Command::Shutdown).unwrap();
        assert_eq!(clock.reads.load(Ordering::Relaxed), reads);
    }
}

struct Live(Mutex<Option<Arc<Operational>>>);
impl Source for Live {
    fn read(&self, _: bool) -> Result<Arc<Operational>, Unavailable> {
        self.0.lock().unwrap().clone().ok_or(Unavailable)
    }
}
impl Live {
    fn set(&self, n: usize) {
        let mut p = Operational::from(&policy::Config::default());
        p.maximum_outbound = n.into();
        *self.0.lock().unwrap() = Some(Arc::new(p));
    }
}

#[test]
fn live_policy_is_captured_for_durable_recovery_and_unavailable_sources_do_not_commit() {
    for fault in [Fault::Before, Fault::Absent, Fault::After] {
        let temp = Temp::new();
        let database = db(&temp);
        let mut core = faulty(database);
        let live = Arc::new(Live(Mutex::new(None)));
        live.set(17);
        core.policy_source = Some(live.clone());
        let old = core.registry.configuration().maximum_outbound.clone();
        core.store.fault = fault;
        assert!(core.apply(0, Command::Add(peer(1, false))).is_err());
        assert_eq!(core.registry.configuration().maximum_outbound, old);
        live.set(23);
        let recovered = core.recover().unwrap();
        if matches!(fault, Fault::After) {
            assert!(matches!(recovered, Recovery::Committed(_)));
            assert_eq!(core.registry.configuration().maximum_outbound, 17);
        } else {
            assert_eq!(core.registry.configuration().maximum_outbound, old);
        }
        core.apply(0, Command::IsBlocked(key(2))).unwrap();
        assert_eq!(core.registry.configuration().maximum_outbound, 23);
        let revision = core.registry.revision();
        let delivery = core.sequence;
        *live.0.lock().unwrap() = None;
        assert!(matches!(
            core.apply(0, Command::Add(peer(3, false))),
            Err(Error::PolicySource)
        ));
        assert_eq!(core.registry.revision(), revision);
        assert_eq!(core.sequence, delivery);
        assert!(core.registry.pool().find(key(3)).is_none());
        core.apply(0, Command::Shutdown).unwrap();
        assert!(core.registry.is_closed());
    }
}

#[tokio::test]
async fn live_metrics_do_not_commit_state_and_startup_consumes_latest_policy() {
    let temp = Temp::new();
    let database = db(&temp);
    let live = Arc::new(Live(Mutex::new(None)));
    live.set(0);
    let mut cfg = config();
    cfg.policy_source = Some(live.clone());
    let mut owner = service(database, cfg);
    owner
        .configure_startup(
            0,
            crate::registry::startup::Configuration {
                include_default_peers: false,
                ..Default::default()
            },
            Default::default(),
        )
        .unwrap();
    assert_eq!(owner.policy().configuration().maximum_outbound, 0);
    assert!(
        owner
            .policy()
            .timers()
            .all(|t| !matches!(t.callback, policy::TimerCallback::Connect))
    );
    let mut worker = worker::Worker::start(owner, Default::default()).unwrap();
    let client = worker.client();
    let before = client.inspect().unwrap().await.unwrap();
    live.set(41);
    assert_eq!(
        client.metrics().unwrap().await.unwrap().maximum_outbound,
        41
    );
    let after = client.inspect().unwrap().await.unwrap();
    assert_eq!(before, after);
    *live.0.lock().unwrap() = None;
    assert!(matches!(
        client.metrics().unwrap().await,
        Err(worker::Error::Service(Error::PolicySource))
    ));
    // Pure pool inspection does not need operational configuration.
    client.pool_counts().unwrap().await.unwrap();
    worker.stop();
    worker.join().await.unwrap();
}
