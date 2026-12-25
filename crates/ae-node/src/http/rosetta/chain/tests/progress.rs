// Read ownership across Rosetta network/status and peer sync.
use super::*;
use crate::{
    bootstrap::configured,
    configuration::{
        Configuration,
        execution::Specification,
        resolution::{Context, Directories},
    },
    runtime, test_execution_profile as profile,
};
use ae_state::Trees;
use ae_sync::{blocking, chain::sync, keys};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{sync::oneshot, time::timeout};

struct Clock;
impl ae_sync::chain::pow::generator::Clock for Clock {
    fn unix_millis(&self) -> i128 {
        1_000_000
    }
}

fn start(directory: &std::path::Path) -> runtime::Running {
    std::fs::write(directory.join("alloc.json"), "{}").unwrap();
    let config = Configuration::from_value(json!({
        "fork_management":{"network_id":"ae_rosetta_sync"},
        "system":{"custom_prefunded_accs_file":"alloc.json"},
        "chain":{"persist":false,"hard_forks":{"1":0,"6":1},
                 "consensus":{"0":{"type":"on_demand"}}}
    }))
    .unwrap();
    let context = Context::new(Directories {
        home: "release".into(),
        data: "data".into(),
        log: "log".into(),
    })
    .unwrap();
    let trees = Trees {
        accounts: Default::default(),
        calls: Default::default(),
        channels: Default::default(),
        contracts: Default::default(),
        names: Default::default(),
        oracles: Default::default(),
    };
    let open = configured::Prepared::load(
        &config.resolve(&context).unwrap(),
        None,
        directory,
        &trees,
        &Specification::from_value(&profile::default_value()).unwrap(),
        Default::default(),
        &6_000_000.into(),
        Default::default(),
        Default::default(),
    )
    .unwrap()
    .open("chain", Default::default())
    .unwrap();
    let prepared = runtime::Prepared::new(open, Default::default()).unwrap();
    let mut config = crate::pow::Config::with_production(crate::pow::Commands::new(
        ae_types::AccountPublicKey([42; 32]),
    ));
    config.workers.keys = Some(keys::Config::new(
        directory.join("keys"),
        b"isolated rosetta fixture".to_vec(),
    ));
    config.workers.admission.origins_interval = None;
    config.connections.network.listen = None;
    config.connections.network.startup.include_default_peers = false;
    config.connections.network.registry.policy.maximum_outbound = 0.into();
    config.connections.network.registry.policy.maximum_probes = 0.into();
    config.connections.sync.read_threads = 1;
    config.connections.sync.read_jobs = 1;
    prepared
        .launch(
            runtime::Settings::OnDemand(Box::new(runtime::OnDemand {
                config,
                clock: Arc::new(Clock),
            })),
            || Ok(Default::default()),
        )
        .unwrap()
}

fn request(
    pool: &blocking::Pool,
    parent: &runtime::Handle,
    budget: Duration,
) -> (oneshot::Receiver<()>, blocking::Pending<Result<Value>>) {
    let parent = parent.clone();
    let executor = tokio::runtime::Handle::current();
    let (enter, entered) = oneshot::channel();
    let request = pool
        .submit(1, move |cancel| {
            let mut live = Live::new(
                parent.clone(),
                parent.importer(),
                cancel,
                Instant::now() + budget,
                executor,
            );
            live.check()?;
            enter.send(()).unwrap();
            live.sync()
        })
        .unwrap();
    (entered, request)
}

#[tokio::test]
async fn rosetta_waits_for_the_captured_sync_owner_and_releases_admission() {
    let directory = std::env::temp_dir().join(format!("ae-rosetta-sync-{}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let running = start(&directory);
    let mut parent = running.handle();
    timeout(Duration::from_secs(15), async {
        while !parent.status().ready {
            assert!(parent.status().running && parent.status().failure.is_none());
            parent.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    let pool = blocking::Pool::new(1, 1, 1).unwrap();
    // Development mode has no peer sync owner. The isolated on-demand
    // chain uses normal service mode, with no listeners or outbound peers.
    let generation = parent
        .connections()
        .expect("normal sync owner")
        .current()
        .expect("ready sync worker");
    let owner = &generation.sync;
    // An unread result holds the sole sync read slot, including after the
    // storage worker finishes. The Rosetta worker has its own admission.
    let held = owner.progress().unwrap();
    assert!(matches!(owner.progress(), Err(sync::Error::Busy)));
    let (entered, mut response) = request(&pool, &parent, Duration::from_secs(4));
    entered.await.unwrap();
    let early = timeout(Duration::from_millis(50), &mut response).await;
    let stalled = pool.available() == (0, 0) && matches!(owner.progress(), Err(sync::Error::Busy));
    let current = held.wait().await.unwrap();
    let result = match early {
        Ok(result) => result,
        Err(_) => response.await,
    }
    .unwrap();
    let expected = sync_status(
        current.syncing,
        &json!(current.percent),
        json!(current.target),
    );
    let returned = pool.available();
    // Time-limited admission cannot consume or cancel someone else's ticket.
    let held = owner.progress().unwrap();
    let (entered, waiting) = request(&pool, &parent, Duration::from_millis(600));
    entered.await.unwrap();
    let saturated = waiting.await.unwrap();
    assert!(matches!(owner.progress(), Err(sync::Error::Busy)));
    assert_eq!(held.wait().await.unwrap(), current);
    assert_eq!(owner.progress().unwrap().wait().await.unwrap(), current);

    pool.stop();
    pool.join().await;
    let exit = timeout(Duration::from_secs(15), running.shutdown())
        .await
        .unwrap()
        .unwrap();
    assert!(exit.status().joined);
    let _ = std::fs::remove_dir_all(directory);
    assert_eq!(result.unwrap(), expected);
    assert!(stalled);
    assert_eq!(returned, (1, 1));
    assert!(matches!(saturated, Err(Error::Capacity)));
}
