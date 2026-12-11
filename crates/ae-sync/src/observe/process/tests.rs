use super::*;
use crate::observe::reporter::Points;
use std::sync::{
    atomic::{AtomicU64, Ordering},
    mpsc,
};

fn snapshot(n: u64) -> Snapshot {
    Snapshot {
        memory: Ok(Memory {
            resident_bytes: n,
            virtual_bytes: n + 10,
            threads: 3,
        }),
        cpu: Ok(Cpu {
            user_us: n + 20,
            system_us: n + 30,
        }),
        disk_io: Ok(DiskIo {
            read_bytes: n + 40,
            write_bytes: n + 50,
        }),
    }
}
fn until(mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(3);
    while !condition() {
        assert!(Instant::now() < deadline, "collector did not settle");
        thread::sleep(Duration::from_millis(1));
    }
}
fn value(store: &registry::Store, suffix: &str) -> Result<registry::Reading, registry::Error> {
    store.get_value(&name(suffix), &Points::One(Part::atom("value")))
}
fn reading(n: u64) -> registry::Reading {
    registry::Reading::Values(vec![(
        Part::atom("value"),
        registry::Value::Integer(n.into()),
    )])
}
fn store() -> Arc<registry::Store> {
    Arc::new(registry::Store::new(Default::default()).unwrap())
}
fn start(store: &Arc<registry::Store>, source: Source) -> Owner {
    Owner::start(
        store,
        source,
        Duration::from_millis(10),
        Duration::from_millis(10),
    )
    .unwrap()
}

#[test]
fn unavailable_groups_keep_actual_values_and_recovery_publishes_availability() {
    let store = store();
    let phase = Arc::new(AtomicU64::new(0));
    let input = phase.clone();
    let mut owner = start(
        &store,
        Arc::new(move || {
            let mut s = snapshot(42);
            if input.load(Ordering::Acquire) != 1 {
                s.memory = Err(SourceError::Io(std::io::ErrorKind::PermissionDenied));
            }
            s
        }),
    );
    let client = owner.client();
    until(|| client.info().samples >= 1);
    assert_eq!(
        value(&store, "memory.resident_bytes"),
        Err(registry::Error::NotFound)
    );
    assert_eq!(value(&store, "memory.available"), Ok(reading(0)));
    assert_eq!(value(&store, "cpu.user_us"), Ok(reading(62)));
    phase.store(1, Ordering::Release);
    until(|| value(&store, "memory.available") == Ok(reading(1)));
    assert_eq!(value(&store, "memory.resident_bytes"), Ok(reading(42)));
    let before = client.info().samples;
    phase.store(2, Ordering::Release);
    until(|| client.info().samples > before && client.info().last.unwrap().memory.is_err());
    assert_eq!(value(&store, "memory.available"), Ok(reading(0)));
    assert_eq!(value(&store, "memory.resident_bytes"), Ok(reading(42)));
    assert!(client.info().failed_groups >= 2);
    owner.finish();
    assert!(client.info().joined && !client.info().running);
}

#[test]
fn gauge_deletion_disable_and_name_collision_do_not_transfer_metric_ownership() {
    let store = store();
    store
        .create_measured_gauge(&name("cpu.user_us"), 999)
        .unwrap();
    let mut owner = start(&store, Arc::new(|| snapshot(100)));
    let client = owner.client();
    until(|| client.info().samples >= 2);
    assert_eq!(value(&store, "cpu.user_us"), Ok(reading(999)));
    assert_eq!(
        client.info().last_error,
        Some(Error::Registry(registry::Error::Exists))
    );
    store.remove(&name("memory.resident_bytes")).unwrap();
    store
        .set_enabled(&name("memory.virtual_bytes"), false)
        .unwrap();
    let before = client.info().samples;
    until(|| client.info().samples > before);
    assert_eq!(
        value(&store, "memory.resident_bytes"),
        Err(registry::Error::NotFound)
    );
    assert_eq!(
        value(&store, "memory.virtual_bytes"),
        Ok(registry::Reading::Disabled)
    );
    store
        .create_measured_gauge(&name("memory.resident_bytes"), 777)
        .unwrap();
    store
        .set_enabled(&name("memory.virtual_bytes"), true)
        .unwrap();
    let before = client.info().samples;
    until(|| client.info().samples > before);
    assert_eq!(value(&store, "memory.resident_bytes"), Ok(reading(777)));
    assert_eq!(value(&store, "memory.virtual_bytes"), Ok(reading(110)));
    assert!(matches!(
        Owner::spawn(&store),
        Err(Error::Registry(registry::Error::Exists))
    ));
    owner.finish();
}

#[test]
fn shutdown_joins_an_inflight_collection_without_publishing_its_late_result() {
    let store = store();
    let (entered, wait_entered) = mpsc::sync_channel(1);
    let (release, released) = mpsc::sync_channel(1);
    let released = Mutex::new(released);
    let mut owner = start(
        &store,
        Arc::new(move || {
            entered.send(()).unwrap();
            released.lock().unwrap().recv().unwrap();
            snapshot(77)
        }),
    );
    let client = owner.client();
    wait_entered.recv_timeout(Duration::from_secs(2)).unwrap();
    let (finished, wait_finished) = mpsc::sync_channel(1);
    let join = thread::spawn(move || {
        owner.finish();
        finished.send(()).unwrap();
    });
    until(|| client.info().closing);
    assert!(wait_finished.try_recv().is_err());
    release.send(()).unwrap();
    wait_finished.recv_timeout(Duration::from_secs(2)).unwrap();
    join.join().unwrap();
    assert_eq!(client.info().samples, 0);
    assert!(client.info().joined);
    assert_eq!(
        value(&store, "memory.resident_bytes"),
        Err(registry::Error::NotFound)
    );
}

#[test]
fn collector_panic_is_visible_and_sampler_does_not_retain_registry() {
    let registry = store();
    let mut failed = start(
        &registry,
        Arc::new(|| panic!("controlled collector failure")),
    );
    let client = failed.client();
    until(|| !client.info().running);
    assert_eq!(client.info().last_error, Some(Error::Panicked));
    failed.finish();
    let registry = store();
    let weak = Arc::downgrade(&registry);
    let mut owner = start(&registry, Arc::new(|| snapshot(1)));
    let client = owner.client();
    until(|| client.info().samples >= 1);
    drop(registry);
    until(|| weak.upgrade().is_none() && !client.info().running);
    assert_eq!(
        client.info().last_error,
        Some(Error::Registry(registry::Error::Closed))
    );
    owner.finish();
}
