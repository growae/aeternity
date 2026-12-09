use super::*;
use ae_mempool::gossip::{CapacityUnavailable, Transactional};
use num_bigint::BigInt;
use serde_json::{Value, json};
fn hash(n: u64) -> ae_types::Hash256 {
    let mut bytes = [0; 32];
    bytes[24..].copy_from_slice(&n.to_be_bytes());
    ae_types::Hash256(bytes)
}
#[test]
fn live_capacity_and_empty_eviction_match_native_registered_cache_traces() {
    let data: Value = serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/erlang_gossip_policy.json"
    ))
    .unwrap();
    let mut compared = 0;
    for row in data["rows"].as_array().unwrap() {
        let values = Arc::new(Mutex::new((None::<BigInt>, None::<BigInt>)));
        let read = values.clone();
        let source = Arc::new(move || {
            let v = read.lock().unwrap();
            Ok(Arc::new(
                v.0.as_ref()
                    .or(v.1.as_ref())
                    .cloned()
                    .unwrap_or_else(|| 200.into()),
            ))
        });
        let (cache, mut controller) = GossipCache::managed_with_source(source, 100_000).unwrap();
        let mut owner = None;
        for step in row["steps"].as_array().unwrap() {
            match step["op"].as_str().unwrap() {
                "user" => {
                    values.lock().unwrap().0 = Some(step["value"].to_string().parse().unwrap())
                }
                "env" => {
                    values.lock().unwrap().1 = Some(step["value"].to_string().parse().unwrap())
                }
                "clear_user" => values.lock().unwrap().0 = None,
                "start" => {
                    drop(owner.take());
                    owner = Some(controller.start().unwrap());
                }
                "stop" => drop(owner.take()),
                "reset" => cache.reset().unwrap(),
                "check" => {
                    let running = owner.as_ref().is_some_and(CacheOwner::is_running);
                    assert_eq!(
                        cache.check(hash(step["hash"].as_u64().unwrap())),
                        step["hit"].as_bool().unwrap(),
                        "{row}: {step}"
                    );
                    assert_eq!(
                        running && !owner.as_ref().unwrap().is_running(),
                        step["empty_eviction_crash"].as_bool().unwrap()
                    );
                }
                other => panic!("{other}"),
            }
            if step["state"].is_null() {
                assert_eq!(cache.stats(), Err(Error::CacheUnavailable));
                assert_eq!(step["stats"], "timeout");
            } else {
                let instance = cache.instance().unwrap();
                let c = instance.lock().unwrap();
                assert_eq!(
                    json!({"size":c.len(), "queue":c.entries().map(|h|u64::from_be_bytes(h.0[24..].try_into().unwrap())).collect::<Vec<_>>(),"hit":c.stats().hit.to_u64().unwrap(),"miss":c.stats().miss.to_u64().unwrap()}),
                    step["state"],
                    "{step}"
                );
                assert_eq!(
                    json!({"hit":c.stats().hit.to_u64().unwrap(),"miss":c.stats().miss.to_u64().unwrap()}),
                    step["stats"]
                );
            }
            compared += 1;
        }
    }
    assert_eq!(compared, 73);
}

#[test]
fn capacity_reads_precede_hits_and_failed_transactions_preserve_cache_incarnations() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let value = Arc::new(Mutex::new(Some(Arc::new(BigInt::from(2)))));
    let count = Arc::new(AtomicUsize::new(0));
    let source = {
        let value = value.clone();
        let count = count.clone();
        Arc::new(move || {
            count.fetch_add(1, Ordering::SeqCst);
            value.lock().unwrap().clone().ok_or(CapacityUnavailable)
        })
    };
    let (cache, mut controller) = GossipCache::managed_with_source(source, 2).unwrap();
    let first = controller.start().unwrap();
    assert_eq!(
        cache.reconfigure(1),
        Err(Error::Cache(ae_mempool::gossip::Error::SourceBound))
    );
    assert_eq!(count.load(Ordering::SeqCst), 0);
    assert!(!cache.check(hash(1)));
    let before = cache.stats().unwrap();
    *value.lock().unwrap() = None;
    cache.transact(Box::new(|check| {
        assert!(!check(hash(1)));
        assert!(!check(hash(2)));
        false
    }));
    assert!(first.is_running());
    assert_eq!(count.load(Ordering::SeqCst), 2);
    assert_eq!(cache.stats().unwrap(), before);
    cache.transact(Box::new(|check| {
        assert!(!check(hash(1)));
        true
    }));
    assert!(!first.is_running());
    assert_eq!(
        controller.configure_idle(1),
        Err(CacheConfigurationError::Capacity(
            ae_mempool::gossip::Error::SourceBound
        ))
    );
    let second = controller.start().unwrap();
    drop(first);
    assert!(second.is_running());
    assert_eq!(count.load(Ordering::SeqCst), 3);
    *value.lock().unwrap() = Some(Arc::new(0.into()));
    cache.transact(Box::new(|check| {
        assert!(!check(hash(1)));
        false
    }));
    assert!(second.is_running());
    assert_eq!(cache.stats().unwrap(), Stats::default());
    assert!(!cache.check(hash(1)));
    assert!(!second.is_running());
    *value.lock().unwrap() = Some(Arc::new(BigInt::from(1) << 256usize));
    let third = controller.start().unwrap();
    assert!(!cache.check(hash(1)));
    assert!(!cache.check(hash(2)));
    assert!(cache.check(hash(1)));
    assert!(!cache.check(hash(3)));
    assert!(!third.is_running());
    assert_eq!(cache.stats(), Err(Error::CacheUnavailable));
}

#[test]
fn typed_capacity_callback_errors_precede_hits_and_keep_transaction_custody() {
    use ae_mempool::gossip::{Capacity, CapacityReadError, CapacitySource};
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Typed {
        calls: AtomicUsize,
        value: Mutex<Result<Arc<Capacity>, CapacityReadError>>,
    }
    impl CapacitySource for Typed {
        fn capacity(&self) -> Result<Arc<BigInt>, CapacityUnavailable> {
            panic!("managed typed checks must not use the integer compatibility accessor")
        }
        fn threshold(&self) -> Result<Arc<Capacity>, CapacityReadError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.value.lock().unwrap().clone()
        }
    }
    let source = Arc::new(Typed {
        calls: AtomicUsize::new(0),
        value: Mutex::new(Ok(Arc::new(Capacity::float(1.5).unwrap()))),
    });
    let (cache, mut controller) = GossipCache::managed_with_source(source.clone(), 3).unwrap();
    let first = controller.start().unwrap();
    cache.reset().unwrap();
    assert_eq!(cache.stats().unwrap(), Stats::default());
    assert_eq!(source.calls.load(Ordering::SeqCst), 0);
    assert!(!cache.check(hash(1)));
    assert!(!cache.check(hash(2)));
    assert!(cache.check(hash(1)));
    let before = cache.stats().unwrap();
    *source.value.lock().unwrap() = Err(CapacityReadError::Expansion);
    cache.transact(Box::new(|check| {
        assert!(!check(hash(1)));
        assert!(!check(hash(2)));
        false
    }));
    assert_eq!(source.calls.load(Ordering::SeqCst), 4);
    assert_eq!(cache.stats().unwrap(), before);
    assert!(first.is_running());
    assert!(!cache.check(hash(1)));
    assert_eq!(source.calls.load(Ordering::SeqCst), 5);
    assert!(!first.is_running());
    assert_eq!(cache.stats(), Err(Error::CacheUnavailable));
    *source.value.lock().unwrap() = Ok(Arc::new(Capacity::non_numeric()));
    let second = controller.start().unwrap();
    drop(first);
    assert!(second.is_running());
    assert_eq!(source.calls.load(Ordering::SeqCst), 5);
    for n in 1..=3 {
        assert!(!cache.check(hash(n)));
    }
    assert!(cache.check(hash(1)));
    assert!(!cache.check(hash(4)));
    assert!(!second.is_running());
    assert_eq!(source.calls.load(Ordering::SeqCst), 10);
    *source.value.lock().unwrap() = Ok(Arc::new(Capacity::float(-0.25).unwrap()));
    let third = controller.start().unwrap();
    drop(second);
    assert!(!cache.check(hash(1)));
    assert!(!third.is_running());
    assert_eq!(source.calls.load(Ordering::SeqCst), 11);
    controller.shutdown();
    assert!(!cache.check(hash(1)));
    assert_eq!(source.calls.load(Ordering::SeqCst), 11);
}
