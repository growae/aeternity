use super::*;
use crate::observe::reporter::{Clock, Time};
use std::{
    sync::{
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::Duration,
};

fn statistics(n: u64) -> Statistics {
    Statistics {
        processes: (n + 1).into(),
        io_in: (n + 2).into(),
        io_out: (n + 3).into(),
        memory_total: (n + 4).into(),
        memory_processes: (n + 5).into(),
        memory_processes_used: (n + 6).into(),
        memory_system: (n + 7).into(),
        memory_atom: (n + 8).into(),
        memory_atom_used: (n + 9).into(),
        memory_binary: (n + 10).into(),
        memory_ets: (n + 11).into(),
    }
}
struct Gate {
    entered: mpsc::Sender<()>,
    release: mpsc::Receiver<()>,
}
#[derive(Default)]
struct Input {
    value: AtomicU64,
    calls: AtomicUsize,
    times: Mutex<Vec<Instant>>,
    gate: Mutex<Option<Gate>>,
    fail: AtomicBool,
    panic: AtomicBool,
    post_on_register: AtomicBool,
    close_on_register: AtomicBool,
    fail_registration: AtomicBool,
    registered: Arc<AtomicUsize>,
    released: Arc<AtomicUsize>,
}
struct Bound(Arc<AtomicUsize>);
impl Drop for Bound {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}
impl Input {
    fn block(&self) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
        let (entered, wait) = mpsc::channel();
        let (release, ready) = mpsc::channel();
        assert!(
            self.gate
                .lock()
                .unwrap()
                .replace(Gate {
                    entered,
                    release: ready
                })
                .is_none()
        );
        (wait, release)
    }
}
impl Source for Input {
    fn statistics(&self) -> Result<Statistics, SourceError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.times.lock().unwrap().push(Instant::now());
        let gate = self.gate.lock().unwrap().take();
        if let Some(gate) = gate {
            gate.entered.send(()).unwrap();
            gate.release.recv_timeout(Duration::from_secs(10)).unwrap();
        }
        assert!(
            !self.panic.load(Ordering::SeqCst),
            "controlled collector failure"
        );
        if self.fail.load(Ordering::SeqCst) {
            return Err(SourceError::Failed);
        }
        Ok(statistics(self.value.load(Ordering::SeqCst)))
    }
    fn register(
        &self,
        client: Client,
        triggers: &'static [(&'static str, Option<u64>)],
    ) -> Result<Box<dyn Registration>, SourceError> {
        assert_eq!(triggers, &TRIGGERS);
        if self.fail_registration.load(Ordering::SeqCst) {
            return Err(SourceError::Unavailable);
        }
        self.registered.fetch_add(1, Ordering::SeqCst);
        if self.post_on_register.load(Ordering::SeqCst) {
            drop(client.monitor("long_gc").unwrap());
        }
        if self.close_on_register.load(Ordering::SeqCst) {
            client.shutdown();
        }
        Ok(Box::new(Bound(self.released.clone())))
    }
}
#[derive(Default)]
struct OutputLog {
    ensured: Mutex<Vec<Name>>,
    emitted: Mutex<Data>,
    fail_ensure: AtomicBool,
    fail_emit: AtomicBool,
}
impl Output for OutputLog {
    fn ensure(&self, name: &Name) -> Result<(), OutputError> {
        if self.fail_ensure.load(Ordering::SeqCst) {
            return Err(OutputError::Failed);
        }
        self.ensured.lock().unwrap().push(name.clone());
        Ok(())
    }
    fn emit(&self, point: &Point, value: &BigInt) -> Result<(), OutputError> {
        self.emitted
            .lock()
            .unwrap()
            .push((point.clone(), value.clone()));
        if self.fail_emit.load(Ordering::SeqCst) {
            Err(OutputError::Failed)
        } else {
            Ok(())
        }
    }
}
struct ManualClock {
    origin: Instant,
    ms: AtomicU64,
}
impl ManualClock {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            origin: Instant::now(),
            ms: AtomicU64::new(0),
        })
    }
    fn set(&self, ms: u64, client: &Client) {
        self.ms.store(ms, Ordering::SeqCst);
        client.wake();
    }
}
impl Clock for ManualClock {
    fn now(&self) -> Time {
        let ms = self.ms.load(Ordering::SeqCst);
        Time {
            monotonic: self.origin + Duration::from_millis(ms),
            unix_microseconds: i128::from(ms) * 1000,
        }
    }
}
fn until(mut condition: impl FnMut() -> bool) {
    let end = Instant::now() + Duration::from_secs(3);
    while !condition() {
        assert!(Instant::now() < end);
        thread::sleep(Duration::from_millis(1));
    }
}
fn read(client: &Client, points: &[Point]) -> Data {
    client.get(Some(points)).unwrap().blocking_wait().unwrap()
}
fn point(suffix: &[&str]) -> Point {
    Point::List(super::super::name(suffix))
}
fn counter(client: &Client) -> BigInt {
    read(client, &[Point::updates()])[0].1.clone()
}

#[test]
fn original_public_process_loop_reads_options_reset_and_output_match_fixture() {
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/erlang_runtime_metrics_framework.json"
    ))
    .unwrap();
    let row = &fixture["cases"][0];
    assert_eq!(row["public_default_empty"], true);
    assert_eq!(row["timer_delays"], serde_json::json!([2000, 5000]));
    let source = Arc::new(Input::default());
    let output = Arc::new(OutputLog::default());
    let clock = ManualClock::new();
    let mut owner =
        Owner::with_clock(source.clone(), output.clone(), Default::default(), clock).unwrap();
    let client = owner.client();
    assert!(
        client
            .get(None)
            .unwrap()
            .blocking_wait()
            .unwrap()
            .is_empty()
    );
    let initial_updates = counter(&client);
    assert_eq!(initial_updates, 0.into());
    let data = client.datapoints().unwrap().blocking_wait().unwrap();
    assert_eq!(
        data.len(),
        row["datapoints_count"].as_u64().unwrap() as usize
    );
    assert!(matches!(&data[0].0, Point::Atom(n) if n=="updates"));
    assert!(data[1..].iter().all(|(p, _)| matches!(p, Point::List(_))));
    client.monitor("long_gc").unwrap().blocking_wait().unwrap();
    let event_updates = counter(&client);
    assert_eq!(event_updates, 1.into());
    source.value.store(100, Ordering::SeqCst);
    client.refresh().unwrap().blocking_wait().unwrap();
    assert_eq!(
        read(&client, &[point(&["procs"]), Point::updates()]),
        vec![
            (Point::updates(), 1.into()),
            (point(&["procs"]), 101.into())
        ]
    );
    assert!(
        client
            .get(None)
            .unwrap()
            .blocking_wait()
            .unwrap()
            .is_empty()
    );
    client.set_options(&[]).unwrap().blocking_wait().unwrap();
    assert_eq!(
        client.datapoints().unwrap().blocking_wait().unwrap().len(),
        17
    );
    assert_eq!(
        client
            .synchronous_options_reply(&[])
            .unwrap()
            .blocking_wait()
            .unwrap(),
        vec![(Point::updates(), 1.into())]
    );
    assert_eq!(
        client.datapoints().unwrap().blocking_wait().unwrap().len(),
        17
    );
    source.value.store(200, Ordering::SeqCst);
    client.reset().unwrap().blocking_wait().unwrap();
    assert_eq!(
        read(&client, &[point(&["procs"]), Point::updates()]),
        vec![
            (Point::updates(), 0.into()),
            (point(&["procs"]), 201.into())
        ]
    );
    let reset_data = client.datapoints().unwrap().blocking_wait().unwrap();
    client.sample().unwrap().blocking_wait().unwrap();
    client.update().unwrap().blocking_wait().unwrap();
    let final_data = client.datapoints().unwrap().blocking_wait().unwrap();
    let reset_updates = counter(&client);
    assert_eq!(reset_updates, 0.into());
    assert_eq!(final_data, reset_data);
    assert_eq!(source.calls.load(Ordering::SeqCst), 3);
    assert_eq!(
        client.info().timers_pending,
        2,
        "reset does not add or replace timers"
    );
    assert_eq!(output.ensured.lock().unwrap().len(), 16);
    assert_eq!(output.emitted.lock().unwrap().len(), 17);
    assert!(
        output
            .emitted
            .lock()
            .unwrap()
            .contains(&(Point::updates(), 1.into()))
    );
    owner.finish();
    assert!(client.info().joined);
    assert_eq!(source.released.load(Ordering::SeqCst), 1);
    let emitted = output.emitted.lock().unwrap();
    let observed = serde_json::json!({
        "id": "public_default_and_option_layers",
        "datapoints_are_pairs": matches!(&data[0].0, Point::Atom(n) if n=="updates")
            && data[1..].iter().all(|(p, _)| matches!(p, Point::List(_))),
        "datapoints_count": data.len(),
        "emits_updates_atom": emitted.contains(&(Point::updates(), event_updates.clone())),
        "emitted_values": emitted.len(),
        "ensured_gauges": output.ensured.lock().unwrap().len(),
        "explicit_updates": [initial_updates.to_string().parse::<u64>().unwrap(),
            event_updates.to_string().parse::<u64>().unwrap(),
            reset_updates.to_string().parse::<u64>().unwrap()],
        "joined": client.info().joined && source.released.load(Ordering::SeqCst)==1,
        "periodic_refresh_preserves_event_count": emitted.contains(&(Point::updates(), event_updates)),
        "public_default_empty": true, // Both default reads above are asserted empty.
        "public_options_ignored": true, // Live metadata stayed at seventeen pairs.
        "reset_recollects_statistics": reset_data.contains(&(point(&["procs"]), 201.into())),
        "synchronous_options_return_new_state": true, // Filtered reply above contains only updates.
        "synchronous_options_store_new_state": false, // Live metadata above remains unchanged.
        "timer_delays": [FIRST_UPDATE.as_millis() as u64, UPDATE_INTERVAL.as_millis() as u64],
        "unsupported_sample_update_preserve_state": final_data==reset_data
    });
    assert_eq!(observed, *row);
}

#[test]
fn two_then_five_second_updates_reach_actual_registry_gauges_and_join() {
    let source = Arc::new(Input::default());
    let store = Arc::new(registry::Store::new(Default::default()).unwrap());
    let output = Arc::new(RegistryOutput::new(&store));
    let start = Instant::now();
    let mut owner = Owner::spawn(source.clone(), output, Default::default()).unwrap();
    let client = owner.client();
    let gauge = |suffix: &[&str]| {
        let registry::Reading::Values(values) = store
            .get_value(
                &super::super::name(suffix),
                &reporter::Points::One(crate::routing::Part::atom("value")),
            )
            .unwrap()
        else {
            panic!("enabled gauge")
        };
        values[0].1.clone()
    };
    assert_eq!(gauge(&["procs"]), registry::Value::Integer(0.into()));
    assert_eq!(source.calls.load(Ordering::SeqCst), 1);
    source.value.store(10, Ordering::SeqCst);
    until(|| client.info().refreshes == 1);
    assert!(start.elapsed() >= FIRST_UPDATE);
    assert_eq!(gauge(&["procs"]), registry::Value::Integer(11.into()));
    client.monitor("long_gc").unwrap().blocking_wait().unwrap();
    source.value.store(20, Ordering::SeqCst);
    let end = Instant::now() + Duration::from_secs(7);
    while client.info().refreshes < 2 {
        assert!(Instant::now() < end);
        thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(gauge(&["procs"]), registry::Value::Integer(21.into()));
    assert_eq!(
        gauge(&["monitor", "long_gc"]),
        registry::Value::Integer(1.into())
    );
    let times = source.times.lock().unwrap();
    assert_eq!(times.len(), 3);
    assert!(times[2].duration_since(times[1]) >= Duration::from_millis(4900));
    drop(times);
    assert_eq!(client.info().timer_fires, 2);
    assert_eq!(client.info().output_errors, 0);
    owner.finish();
    assert!(client.info().joined);
    assert_eq!(client.info().timers_pending, 0);
    assert_eq!(client.info().retained_bytes, 0);
    assert_eq!(source.released.load(Ordering::SeqCst), 1);
    assert_eq!(
        Arc::strong_count(&store),
        1,
        "output stores a weak registry handle"
    );
    drop(store);
}

#[test]
fn earlier_commands_run_before_due_timer_and_later_events_follow_its_sample() {
    let source = Arc::new(Input::default());
    let output = Arc::new(OutputLog::default());
    let clock = ManualClock::new();
    let mut owner = Owner::with_clock(
        source.clone(),
        output.clone(),
        Default::default(),
        clock.clone(),
    )
    .unwrap();
    let client = owner.client();
    let (entered, release) = source.block();
    let resetting = client.reset().unwrap();
    entered.recv_timeout(Duration::from_secs(3)).unwrap();
    clock.set(1000, &client);
    let before = client.monitor("long_gc").unwrap();
    clock.set(3000, &client);
    let after = client.monitor("busy_port").unwrap();
    release.send(()).unwrap();
    resetting.blocking_wait().unwrap();
    before.blocking_wait().unwrap();
    after.blocking_wait().unwrap();
    assert_eq!(counter(&client), 2.into());
    let frame = output.emitted.lock().unwrap();
    assert_eq!(frame.len(), 17);
    assert!(frame.contains(&(Point::updates(), 1.into())));
    assert!(frame.contains(&(point(&["monitor", "long_gc"]), 1.into())));
    assert!(frame.contains(&(point(&["monitor", "busy_port"]), 0.into())));
    drop(frame);
    assert_eq!(client.info().timer_fires, 1);
    owner.finish();
}

#[test]
fn update_deadlines_survive_blocked_collection_and_timer_admission_is_bounded() {
    let source = Arc::new(Input::default());
    let output = Arc::new(OutputLog::default());
    let clock = ManualClock::new();
    let limits = reporter::Limits {
        intervals: 2,
        ..Default::default()
    };
    let mut owner =
        Owner::with_clock(source.clone(), output.clone(), limits, clock.clone()).unwrap();
    let client = owner.client();
    let (entered, release) = source.block();
    let refresh = client.refresh().unwrap();
    entered.recv_timeout(Duration::from_secs(3)).unwrap();
    assert_eq!(
        client.info().timers_pending,
        2,
        "five-second deadline exists before collection returns"
    );
    clock.set(6000, &client);
    let barrier = client.datapoints().unwrap();
    release.send(()).unwrap();
    refresh.blocking_wait().unwrap();
    barrier.blocking_wait().unwrap();
    assert_eq!(client.info().refreshes, 3);
    assert_eq!(client.info().timer_fires, 2);
    assert_eq!(client.info().timers_pending, 2);
    let reads = client.info().source_reads;
    assert_eq!(client.refresh().unwrap().blocking_wait(), Err(Error::Busy));
    assert_eq!(client.info().source_reads, reads);
    assert!(client.info().ready);
    clock.set(11000, &client);
    client.datapoints().unwrap().blocking_wait().unwrap();
    assert_eq!(client.info().refreshes, 5);
    assert_eq!(client.info().timer_fires, 4);
    assert_eq!(client.info().timers_pending, 2);
    assert_eq!(output.emitted.lock().unwrap().len(), 5 * 17);
    owner.finish();
}

#[test]
fn shutdown_drains_accepted_work_joins_registration_and_keeps_unread_replies_charged() {
    let source = Arc::new(Input::default());
    let output = Arc::new(OutputLog::default());
    let clock = ManualClock::new();
    let limits = reporter::Limits {
        requests: 2,
        ..Default::default()
    };
    let mut owner =
        Owner::with_clock(source.clone(), output.clone(), limits, clock.clone()).unwrap();
    let client = owner.client();
    let (entered, release) = source.block();
    let reset = client.reset().unwrap();
    entered.recv_timeout(Duration::from_secs(3)).unwrap();
    let values = client.datapoints().unwrap();
    assert!(matches!(client.monitor("long_gc"), Err(Error::Busy)));
    client.shutdown();
    assert!(matches!(client.get(None), Err(Error::Closed)));
    let (finished, wait) = mpsc::channel();
    let joining = thread::spawn(move || {
        owner.finish();
        finished.send(()).unwrap();
    });
    assert!(wait.recv_timeout(Duration::from_millis(20)).is_err());
    assert_eq!(source.released.load(Ordering::SeqCst), 0);
    release.send(()).unwrap();
    wait.recv_timeout(Duration::from_secs(3)).unwrap();
    joining.join().unwrap();
    let done = client.info();
    assert!(done.joined && !done.running);
    assert_eq!(done.pending, 2);
    assert!(done.pending_bytes > 0);
    assert_eq!(done.retained_bytes, 0);
    assert_eq!(source.released.load(Ordering::SeqCst), 1);
    reset.blocking_wait().unwrap();
    assert_eq!(values.blocking_wait().unwrap().len(), 17);
    assert_eq!(client.info().pending, 0);
    assert_eq!(client.info().pending_bytes, 0);
    let mut replacement =
        Owner::with_clock(source.clone(), output, Default::default(), clock).unwrap();
    assert_eq!(counter(&replacement.client()), 0.into());
    assert!(matches!(client.monitor("long_gc"), Err(Error::Closed)));
    replacement.finish();
    assert_eq!(source.released.load(Ordering::SeqCst), 2);
}

#[test]
fn collector_failure_stops_owner_and_releases_queued_calls_and_registration() {
    for panic in [false, true] {
        let source = Arc::new(Input::default());
        let output = Arc::new(OutputLog::default());
        let mut owner = Owner::with_clock(
            source.clone(),
            output,
            Default::default(),
            ManualClock::new(),
        )
        .unwrap();
        let client = owner.client();
        let (entered, release) = source.block();
        let reset = client.reset().unwrap();
        entered.recv_timeout(Duration::from_secs(3)).unwrap();
        let queued = client.datapoints().unwrap();
        source.panic.store(panic, Ordering::SeqCst);
        source.fail.store(!panic, Ordering::SeqCst);
        release.send(()).unwrap();
        let error = if panic {
            Error::Panicked
        } else {
            Error::Source(SourceError::Failed)
        };
        assert_eq!(reset.blocking_wait(), Err(error.clone()));
        assert_eq!(queued.blocking_wait(), Err(Error::Closed));
        owner.finish();
        assert_eq!(client.info().last_error, Some(error));
        assert!(client.info().joined);
        assert_eq!(client.info().pending, 0);
        assert_eq!(source.released.load(Ordering::SeqCst), 1);
    }
}

#[test]
fn unexpected_monitor_key_terminates_owner_but_output_failures_are_best_effort() {
    let source = Arc::new(Input::default());
    let output = Arc::new(OutputLog::default());
    output.fail_emit.store(true, Ordering::SeqCst);
    let mut owner = Owner::with_clock(
        source.clone(),
        output,
        Default::default(),
        ManualClock::new(),
    )
    .unwrap();
    let client = owner.client();
    source.value.store(40, Ordering::SeqCst);
    client.refresh().unwrap().blocking_wait().unwrap();
    assert_eq!(
        read(&client, &[point(&["procs"])]),
        vec![(point(&["procs"]), 41.into())]
    );
    assert_eq!(client.info().output_errors, 17);
    assert_eq!(client.info().last_output_error, Some(OutputError::Failed));
    assert!(client.info().ready);
    let expected = Error::Callback(super::super::Error::MissingStatistic(super::super::name(
        &["monitor", "unknown"],
    )));
    assert_eq!(
        client.monitor("unknown").unwrap().blocking_wait(),
        Err(expected.clone())
    );
    owner.finish();
    assert_eq!(client.info().last_error, Some(expected));
    assert_eq!(source.released.load(Ordering::SeqCst), 1);
}

#[test]
fn startup_callbacks_and_failures_preserve_registration_ownership() {
    let source = Arc::new(Input::default());
    source.post_on_register.store(true, Ordering::SeqCst);
    let mut owner = Owner::with_clock(
        source.clone(),
        Arc::new(OutputLog::default()),
        Default::default(),
        ManualClock::new(),
    )
    .unwrap();
    assert_eq!(counter(&owner.client()), 1.into());
    owner.finish();
    assert_eq!(source.released.load(Ordering::SeqCst), 1);
    for mode in 0..4 {
        let source = Arc::new(Input::default());
        let output = Arc::new(OutputLog::default());
        let expected = match mode {
            0 => {
                source.fail.store(true, Ordering::SeqCst);
                Error::Source(SourceError::Failed)
            }
            1 => {
                output.fail_ensure.store(true, Ordering::SeqCst);
                Error::Output(OutputError::Failed)
            }
            2 => {
                source.fail_registration.store(true, Ordering::SeqCst);
                Error::Source(SourceError::Unavailable)
            }
            _ => {
                source.close_on_register.store(true, Ordering::SeqCst);
                Error::Closed
            }
        };
        let result = Owner::with_clock(
            source.clone(),
            output,
            Default::default(),
            ManualClock::new(),
        );
        assert!(matches!(result,Err(ref error) if *error==expected));
        assert_eq!(
            source.released.load(Ordering::SeqCst),
            usize::from(mode == 3)
        );
    }
}

#[test]
fn invalid_requests_are_rejected_before_queue_admission_and_registry_is_not_retained() {
    let source = Arc::new(Input::default());
    let output = Arc::new(OutputLog::default());
    let mut owner =
        Owner::with_clock(source, output, Default::default(), ManualClock::new()).unwrap();
    let client = owner.client();
    let initial = client.info().accepted;
    assert!(matches!(
        client.get(Some(&vec![Point::updates(); 65])),
        Err(Error::Limit)
    ));
    assert!(matches!(
        client.set_options(&[Point::Binary(vec![0; 65536])]),
        Err(Error::Limit)
    ));
    assert!(matches!(
        client.monitor(&"x".repeat(256)),
        Err(Error::Limit)
    ));
    assert_eq!(client.info().accepted, initial);
    assert_eq!(client.info().pending, 0);
    owner.finish();
    let store = Arc::new(registry::Store::new(Default::default()).unwrap());
    let output = RegistryOutput::new(&store);
    drop(store);
    assert_eq!(
        output.ensure(&super::super::name(&["procs"])),
        Err(OutputError::Unavailable)
    );
    assert_eq!(
        output.emit(&point(&["procs"]), &1.into()),
        Err(OutputError::Unavailable)
    );
}
