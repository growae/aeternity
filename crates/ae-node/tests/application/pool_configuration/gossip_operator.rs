use super::*;
use ae_mempool::gossip::{CapacityReadError, CapacitySource, CapacityUnavailable};
use ae_node::application::command::Command as OperatorCommand;
use ae_types::Hash256;
use std::{collections::BTreeMap, ffi::OsString, path::Path};

async fn replacement(connection: &ae_sync::runtime::connection::Handle, number: u64) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let status = connection.status();
        assert!(status.running && status.error.is_none(), "{status:?}");
        if status.ready && connection.current().is_some_and(|g| g.number > number) {
            return;
        }
        assert!(Instant::now() < deadline, "{status:?}");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}
async fn lifecycle() {
    let lab = Lab::new("on_demand", true);
    let mut config = lab.config();
    config["chain"]["persist"] = json!(false);
    config["system"]["offline_mode"] = json!(false);
    config["mining"]["strictly_follow_top"] = json!(true);
    config["sync"]["max_outbound"] = json!(0);
    lab.write("node.json", &config);
    std::fs::write(
        lab.0.join("cache.config"),
        "[{aecore,[{sync_max_tcp_probes,0},{cache_size,1.5}]}].",
    )
    .unwrap();
    let values = lab
        .command()
        .get_args()
        .map(ToOwned::to_owned)
        .chain([OsString::from("-config"), OsString::from("cache")])
        .collect::<Vec<_>>();
    let OperatorCommand::Run(args) = OperatorCommand::parse(values).unwrap() else {
        panic!("run expected")
    };
    let env = BTreeMap::from([(OsString::from("HOME"), lab.0.as_os_str().into())]);
    let executable = Path::new(env!("CARGO_BIN_EXE_ae-node"));
    let snapshot = args.capture_operator(&lab.0, &env, executable).unwrap();
    let original = args
        .clone()
        .stage_with_operator(&lab.0, &env, executable, &snapshot)
        .unwrap();
    assert!(!lab.0.join("chain").exists());
    assert!(!lab.0.join("keys").exists());
    std::fs::write(
        lab.0.join("cache.config"),
        "[{aecore,[{sync_max_tcp_probes,0},{cache_size,1.0}]}].",
    )
    .unwrap();
    let retained = args
        .clone()
        .stage_with_operator(&lab.0, &env, executable, &snapshot)
        .unwrap();
    let running = launch(&retained).await;
    let parent = running.handle();
    let storage = running.storage().clone();
    let source = storage.configuration();
    let connection = parent.pow().unwrap().connections().unwrap();
    let generation = connection.current().unwrap().number;
    let cache = pool(&running).gossip_cache();
    let database = storage.database().view().unwrap().status();
    assert_eq!(source.capacity(), Err(CapacityUnavailable));
    assert_eq!(source.threshold().unwrap().as_float(), Some(1.5));
    for i in 1..=3 {
        assert!(!cache.check(Hash256([i; 32])));
    }
    assert!(cache.check(Hash256([2; 32])));
    assert_eq!(cache.stats().unwrap().miss, 3.into());
    assert_eq!(cache.stats().unwrap().hit, 1.into());
    patch(&running, json!({"mempool":{"tx_ttl":40}}));
    assert_eq!(source.threshold().unwrap().as_float(), Some(1.5));
    let workers = parent.pow().unwrap().workers().unwrap();
    workers
        .restart(
            ae_sync::runtime::workers::Child::Admission,
            workers.status().admission_generation,
        )
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(connection.current().unwrap().number, generation);
    assert!(cache.check(Hash256([2; 32])));
    let before = source.snapshot().unwrap();
    stop(running).await;
    assert!(parent.status().joined);
    let fresh = args.capture_operator(&lab.0, &env, executable).unwrap();
    let candidate = args
        .stage_with_operator(&lab.0, &env, executable, &fresh)
        .unwrap();
    let mut failed = candidate
        .bind(&storage)
        .unwrap()
        .activate()
        .unwrap()
        .launch()
        .unwrap();
    let failed_parent = failed.handle();
    let refusal = failed.start_http().await.err().unwrap();
    assert_eq!(refusal.phase, "configuration publication");
    assert!(
        refusal
            .detail()
            .contains("gossip cache input requires coherent context replacement")
    );
    let after = source.snapshot().unwrap();
    assert_eq!(after.revision, before.revision);
    assert_eq!(
        after.configuration.user_map(),
        before.configuration.user_map()
    );
    assert_eq!(source.threshold().unwrap().as_float(), Some(1.5));
    stop(failed).await;
    assert!(failed_parent.status().joined);
    let mut recovered = original
        .bind(&storage)
        .unwrap()
        .activate()
        .unwrap()
        .launch()
        .unwrap();
    let http = recovered.start_http().await.unwrap();
    patch(&recovered, json!({"mempool":{"cache_size":3}}));
    assert_eq!(*source.capacity().unwrap(), 3.into());
    let cache = pool(&recovered).gossip_cache();
    for i in 1..=3 {
        assert!(!cache.check(Hash256([i; 32])));
    }
    assert!(cache.check(Hash256([1; 32])));
    assert_eq!(storage.database().view().unwrap().status(), database);
    let recovered_parent = recovered.handle();
    stop(recovered).await;
    assert!(recovered_parent.status().joined);
    for listener in http {
        assert!(listener.status().joined);
    }
    drop(storage);
    assert_eq!(source.threshold(), Err(CapacityReadError::Unavailable));

    // An unavailable captured expansion must not become a startup failure.
    // It is consumed by the actual managed check, then recovery keeps the pool.
    let lab = Lab::new("on_demand", true);
    let mut config = lab.config();
    config["chain"]["persist"] = json!(false);
    config["system"]["offline_mode"] = json!(false);
    config["mining"]["strictly_follow_top"] = json!(true);
    lab.write("node.json", &config);
    std::fs::write(lab.0.join("cache.config"), r#"[{aecore,[{sync_max_tcp_probes,0},{cache_size,{'$value',"$env(loop)"}},{loop,{'$value',"$env(loop)"}}]}]."#).unwrap();
    let values = lab
        .command()
        .get_args()
        .map(ToOwned::to_owned)
        .chain([OsString::from("-config"), OsString::from("cache")])
        .collect::<Vec<_>>();
    let OperatorCommand::Run(args) = OperatorCommand::parse(values).unwrap() else {
        panic!("run expected")
    };
    let env = BTreeMap::from([(OsString::from("HOME"), lab.0.as_os_str().into())]);
    let snapshot = args.capture_operator(&lab.0, &env, executable).unwrap();
    let plan = args
        .stage_with_operator(&lab.0, &env, executable, &snapshot)
        .unwrap();
    let running = launch(&plan).await;
    let parent = running.handle();
    let source = running.storage().configuration();
    let client = pool(&running);
    let cache = client.gossip_cache();
    let connection = parent.pow().unwrap().connections().unwrap();
    let old = connection.current().unwrap();
    assert!(old.cache.as_ref().unwrap().is_running());
    assert_eq!(cache.stats().unwrap(), Default::default());
    assert_eq!(source.threshold(), Err(CapacityReadError::Expansion));
    assert!(old.cache.as_ref().unwrap().is_running());
    assert!(!cache.check(Hash256([9; 32])));
    assert!(!old.cache.as_ref().unwrap().is_running());
    patch(&running, json!({"mempool":{"cache_size":2}}));
    replacement(&connection, old.number).await;
    assert!(pool(&running).same_worker(&client));
    assert!(!cache.check(Hash256([9; 32])));
    assert!(cache.check(Hash256([9; 32])));
    old.cache.as_ref().unwrap().shutdown();
    assert!(connection.current().unwrap().cache.unwrap().is_running());
    stop(running).await;
    assert!(parent.status().joined);
    assert_eq!(cache.stats(), Err(worker::Error::CacheUnavailable));
}
#[tokio::test]
async fn captured_gossip_capacity_is_late_retained_and_atomically_reflected() {
    tokio::time::timeout(Duration::from_secs(30), lifecycle())
        .await
        .unwrap();
}
