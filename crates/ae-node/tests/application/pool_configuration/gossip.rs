use super::*;
use ae_mempool::gossip::{CapacitySource, CapacityUnavailable};
use ae_types::Hash256;

async fn replacement(connections: &ae_sync::runtime::connection::Handle, old: u64) {
    let end = Instant::now() + Duration::from_secs(10);
    loop {
        let status = connections.status();
        assert!(status.running && status.error.is_none(), "{status:?}");
        if status.ready && connections.current().is_some_and(|g| g.number > old) {
            return;
        }
        assert!(Instant::now() < end, "{status:?}");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

#[tokio::test]
async fn live_gossip_capacity_restarts_connections_and_preserves_pool_and_chain() {
    for persist in [false, true] {
        for kind in ["on_demand", "pow_cuckoo"] {
            let lab = Lab::new(kind, true);
            let mut config = lab.config();
            config["chain"]["persist"] = json!(persist);
            config["mempool"] = json!({"cache_size":0});
            lab.write("node.json", &config);
            let plan = stage(&lab).unwrap();
            let running = launch(&plan).await;
            let client = pool(&running);
            let cache = client.gossip_cache();
            let connection = running.handle().pow().unwrap().connections().unwrap();
            let old = connection.current().unwrap();
            let before = running.storage().database().view().unwrap().status();
            assert_eq!(cache.stats().unwrap(), Default::default());
            assert!(!cache.check(Hash256([1; 32])));
            assert!(!old.cache.as_ref().unwrap().is_running());
            patch(&running, json!({"mempool":{"cache_size":2}}));
            replacement(&connection, old.number).await;
            assert!(pool(&running).same_worker(&client));
            assert!(!cache.check(Hash256([1; 32])));
            assert!(!cache.check(Hash256([2; 32])));
            let wide = (num_bigint::BigInt::from(1) << 256usize).to_string();
            let negative: Value = serde_json::from_str(&format!("-{wide}")).unwrap();
            patch(&running, json!({"mempool":{"cache_size":negative}}));
            assert!(cache.check(Hash256([2; 32])));
            assert!(!cache.check(Hash256([3; 32])));
            assert!(cache.check(Hash256([3; 32])));
            let wide: Value = serde_json::from_str(&"9".repeat(4096)).unwrap();
            patch(&running, json!({"mempool":{"cache_size":wide}}));
            assert!(!cache.check(Hash256([4; 32])));
            patch(&running, json!({"mempool":{"cache_size":1}}));
            assert!(!cache.check(Hash256([5; 32])));
            assert!(cache.check(Hash256([3; 32])));
            assert_eq!(cache.stats().unwrap().hit, 3.into());
            assert_eq!(cache.stats().unwrap().miss, 5.into());
            let second = connection.current().unwrap();
            cache.reset().unwrap();
            patch(&running, json!({"mempool":{"cache_size":-1}}));
            assert!(!cache.check(Hash256([8; 32])));
            assert!(!second.cache.as_ref().unwrap().is_running());
            patch(&running, json!({"mempool":{"cache_size":1}}));
            replacement(&connection, second.number).await;
            old.cache.as_ref().unwrap().shutdown();
            second.cache.as_ref().unwrap().shutdown();
            assert!(connection.current().unwrap().cache.unwrap().is_running());
            assert!(!cache.check(Hash256([8; 32])));
            assert!(cache.check(Hash256([8; 32])));
            assert!(pool(&running).same_worker(&client));
            assert_eq!(
                running.storage().database().view().unwrap().status(),
                before
            );
            stop(running).await;
            assert_eq!(cache.stats(), Err(worker::Error::CacheUnavailable));
        }
    }
}

#[tokio::test]
async fn gossip_capacity_file_changes_and_rollback_retain_live_configuration_authority() {
    for persist in [false, true] {
        for changed in [false, true] {
            let lab = Lab::new("pow_cuckoo", true);
            let mut config = lab.config();
            config["chain"]["persist"] = json!(persist);
            config["mempool"] = json!({"cache_size":2});
            lab.write("node.json", &config);
            let original = stage(&lab).unwrap();
            let running = launch(&original).await;
            let storage = running.storage().clone();
            let source = storage.configuration();
            patch(&running, json!({"mempool":{"cache_size":3}}));
            let retained = source.capacity().unwrap();
            let mut guard = source.begin_transition().unwrap();
            config["mempool"]["tx_ttl"] = json!(40);
            if changed {
                config["mempool"]["cache_size"] = json!(1);
            }
            lab.write("node.json", &config);
            let candidate = stage(&lab).unwrap();
            let bound = candidate.clone().bind_reload(&storage, &guard).unwrap();
            stop(running).await;
            let mut running = bound.activate().unwrap().launch().unwrap();
            running.start_http().await.unwrap();
            assert_eq!(*source.capacity().unwrap(), 3.into());
            running
                .apply_reload(&original, &candidate, &mut guard)
                .await
                .unwrap();
            assert_eq!(
                *source.capacity().unwrap(),
                if changed { 1.into() } else { 3.into() }
            );
            assert_eq!(*retained, 3.into());
            let cache = pool(&running).gossip_cache();
            assert!(!cache.check(Hash256([1; 32])));
            assert!(!cache.check(Hash256([2; 32])));
            assert_eq!(cache.check(Hash256([1; 32])), !changed);
            stop(running).await;
            guard.prepare_rollback().unwrap();
            assert_eq!(*source.capacity().unwrap(), 3.into());
            let mut recovered = original
                .clone()
                .bind_reload(&storage, &guard)
                .unwrap()
                .activate()
                .unwrap()
                .launch()
                .unwrap();
            recovered.start_http().await.unwrap();
            recovered.recover_reload(&mut guard).await.unwrap();
            guard.commit().unwrap();
            let cache = pool(&recovered).gossip_cache();
            for i in 1..=3 {
                assert!(!cache.check(Hash256([i; 32])));
            }
            assert!(cache.check(Hash256([1; 32])));
            stop(recovered).await;
            drop(storage);
            assert_eq!(source.capacity(), Err(CapacityUnavailable));
        }
    }
}
