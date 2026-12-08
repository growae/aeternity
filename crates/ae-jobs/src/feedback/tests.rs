use super::*;
use std::{future::Future, pin::Pin, task::Poll};

fn policy(counter: i64, rate: Option<i64>) -> Policy {
    Policy {
        counter: Some(counter.into()),
        rate: rate.map(Into::into),
        max_size: Some(16.into()),
        max_time_ms: None,
    }
}
fn settings(counter: i64, rate: i64) -> Settings {
    Settings {
        counter_modifiers: vec![(b"mempool".to_vec(), counter.into())],
        rate_modifiers: vec![(b"mempool".to_vec(), rate.into())],
        bounds: Bounds::default(),
    }
}
fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap()
}
fn owner(policy: Policy, settings: Settings) -> Owner {
    Owner::with_clock(
        policy,
        Limits {
            active: 16,
            waiting: 16,
        },
        settings,
        Instant::now(),
        1_000_000_000,
    )
    .unwrap()
}
async fn once<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
    let mut future = future;
    std::future::poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx))).await
}
async fn until(mut ready: impl FnMut() -> bool) {
    for _ in 0..128 {
        if ready() {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("feedback driver did not reach the finite fixture barrier");
}
fn timer(handle: &Handle) -> Option<Timer> {
    handle.0.feedback.as_ref().unwrap().lock().unwrap().timer
}

#[test]
fn local_feedback_preserves_presets_record_order_and_atomic_refusal() {
    assert_eq!(clock_origin(UNIX_EPOCH), Err(Error::Clock));
    let native_epoch = UNIX_EPOCH + Duration::from_secs(1_258_000_000);
    assert_eq!(clock_origin(native_epoch), Err(Error::Clock));
    assert_eq!(clock_origin(native_epoch + Duration::from_micros(1)), Ok(1));
    let mut mode = Mode::new(
        &policy(5, None),
        Settings {
            counter_modifiers: vec![
                (b"mempool".to_vec(), 15.into()),
                (b"mempool".to_vec(), 99.into()),
            ],
            ..Settings::default()
        },
        1_000_000_000,
    )
    .unwrap();
    for (level, expected) in [(0, 5), (1, 4), (2, 3), (3, 3), (4, 2)] {
        mode.update(b"mempool", &level.into()).unwrap();
        let counter = mode.counter.as_ref().unwrap();
        assert_eq!(counter.effective.limit(), &BigInt::from(expected));
        assert_eq!(counter.modifiers.preset(), &BigInt::from(5));
        assert_eq!(mode.check_interval_ms, Some(200.0));
    }
    mode.update(b"mempool", &2.into()).unwrap();
    mode.revisit = false;
    mode.update(b"mempool", &3.into()).unwrap();
    assert!(
        mode.revisit,
        "equal numeric limits retain native record ordering"
    );
    mode.revisit = false;
    mode.update(b"mempool", &2.into()).unwrap();
    assert!(!mode.revisit);
    mode.update(b"mempool", &2.into()).unwrap();
    assert!(
        !mode.revisit,
        "repeating a level does not accumulate corrections"
    );
    mode.update(b"mempool", &0.into()).unwrap();
    assert!(mode.counter.as_ref().unwrap().modifiers.active().is_empty());
    assert_eq!(
        mode.counter.as_ref().unwrap().effective.limit(),
        &BigInt::from(5)
    );

    let mut both = Mode::new(&policy(5, Some(10)), settings(15, 200), 1_000_000_000).unwrap();
    assert_eq!(
        both.update(b"mempool", &1.into()),
        Err(Error::UnsupportedRate)
    );
    for record in [both.counter.as_ref().unwrap(), both.rate.as_ref().unwrap()] {
        assert!(record.modifiers.active().is_empty());
        assert_eq!(record.effective.limit(), record.modifiers.preset());
    }
    assert_eq!(
        both.update(b"mempool", &(BigInt::from(1) << 4097)),
        Err(Error::Scalar(scalar::Error::Limit))
    );
    assert!(both.counter.as_ref().unwrap().modifiers.active().is_empty());
    assert!(both.rate.as_ref().unwrap().modifiers.active().is_empty());
}

#[test]
fn local_feedback_retains_active_leases_fifo_and_joined_close() {
    runtime().block_on(async {
        let owner = owner(
            policy(2, None),
            Settings {
                counter_modifiers: vec![(b"mempool".to_vec(), 100.into())],
                ..Settings::default()
            },
        );
        let handle = owner.handle();
        let first = handle.ask().await.unwrap();
        let second = handle.ask().await.unwrap();
        handle.set_local(b"mempool", &1.into()).unwrap();
        let mut third = Box::pin(handle.ask());
        assert!(once(third.as_mut()).await.is_pending());
        let (entry, since, latest) = {
            let state = handle.0.state.lock().unwrap();
            let entry = state.queue.front().unwrap().clone();
            (entry.clone(), entry.since, state.last_dispatch)
        };
        assert_eq!(
            handle.status(),
            Status {
                active: 2,
                waiting: 1,
                closed: false
            }
        );
        assert_eq!(
            timer(&handle),
            None,
            "counter depletion without max_time has no timer"
        );
        drop(first);
        until(|| !handle.0.feedback.as_ref().unwrap().lock().unwrap().revisit).await;
        assert!(once(third.as_mut()).await.is_pending());
        {
            let state = handle.0.state.lock().unwrap();
            assert!(Arc::ptr_eq(state.queue.front().unwrap(), &entry));
            assert_eq!(state.queue.front().unwrap().since, since);
            assert_eq!(state.last_dispatch, latest);
        }
        handle.set_local(b"mempool", &0.into()).unwrap();
        until(|| entry.state.load(Ordering::Relaxed) == ACTIVE).await;
        assert_eq!(handle.status().active, 2);
        // The granted but unpolled future still owns its lease.
        drop(third);
        assert_eq!(handle.status().active, 1);
        let third = handle.ask().await.unwrap();
        let mut fourth = Box::pin(handle.ask());
        assert!(once(fourth.as_mut()).await.is_pending());
        owner.close();
        assert!(matches!(
            once(fourth.as_mut()).await,
            Poll::Ready(Err(Error::Queue(crate::Error::Closed)))
        ));
        let mut finish = Box::pin(owner.finish());
        assert!(once(finish.as_mut()).await.is_pending());
        assert_eq!(
            handle.status(),
            Status {
                active: 2,
                waiting: 0,
                closed: true
            }
        );
        drop(second);
        assert!(once(finish.as_mut()).await.is_pending());
        drop(third);
        finish.await.unwrap();
        owner.finish().await.unwrap();
        let driver = owner.driver.lock().await;
        assert_eq!(driver.result, Some(Ok(())));
        assert!(driver.task.is_finished());
        assert_eq!(handle.status().active, 0);
    });
}

#[test]
fn local_feedback_rate_updates_keep_pending_timer_and_startup_interval() {
    runtime().block_on(async {
        let owner = owner(
            policy(5, Some(10)),
            Settings {
                counter_modifiers: vec![(b"counter".to_vec(), 15.into())],
                rate_modifiers: vec![(b"rate".to_vec(), 100.into())],
                bounds: Bounds::default(),
            },
        );
        let handle = owner.handle();
        let first = handle.ask().await.unwrap();
        tokio::time::advance(Duration::from_micros(1)).await;
        let mut second = Box::pin(handle.ask());
        assert!(once(second.as_mut()).await.is_pending());
        let original = timer(&handle).unwrap();
        let latest = handle.0.state.lock().unwrap().last_dispatch;
        // Rate 20 is already eligible at 50 ms, but the existing 100 ms check
        // stays armed. Counter increase also cannot request a timer revisit.
        handle.set_local(b"rate", &(-1).into()).unwrap();
        assert!(
            !handle.0.feedback.as_ref().unwrap().lock().unwrap().revisit,
            "rate-only update never schedules a revisit"
        );
        handle.set_local(b"counter", &(-1).into()).unwrap();
        assert_eq!(timer(&handle), Some(original));
        assert!(!handle.0.feedback.as_ref().unwrap().lock().unwrap().revisit);
        assert_eq!(
            handle
                .0
                .feedback
                .as_ref()
                .unwrap()
                .lock()
                .unwrap()
                .check_interval_ms,
            Some(100.0)
        );
        for _ in 0..8 {
            handle.0.changed();
            tokio::task::yield_now().await;
            assert_eq!(timer(&handle), Some(original));
            assert!(once(second.as_mut()).await.is_pending());
        }
        tokio::time::advance(Duration::from_millis(60)).await;
        assert!(once(second.as_mut()).await.is_pending());
        assert_eq!(handle.0.state.lock().unwrap().last_dispatch, latest);
        // Restore then increase the rate: neither operation resets the timer.
        handle.set_local(b"rate", &0.into()).unwrap();
        assert_eq!(timer(&handle), Some(original));
        handle.set_local(b"rate", &(-1).into()).unwrap();
        assert_eq!(timer(&handle), Some(original));
        tokio::time::advance(Duration::from_millis(41)).await;
        until(|| handle.status().waiting == 0).await;
        let second = second.await.unwrap();
        assert_eq!(handle.status().active, 2);
        assert!(handle.0.state.lock().unwrap().last_dispatch > latest);
        drop(first);
        drop(second);
        owner.finish().await.unwrap();
    });
}

#[test]
fn local_feedback_distinguishes_absent_zero_and_recoverable_zero_rate() {
    runtime().block_on(async {
        let absent = owner(policy(5, None), Settings::default());
        let a = absent.handle();
        let leases = [
            a.ask().await.unwrap(),
            a.ask().await.unwrap(),
            a.ask().await.unwrap(),
        ];
        assert_eq!(a.status().active, 3);
        drop(leases);
        absent.finish().await.unwrap();
        let zero = owner(policy(5, Some(0)), Settings::default());
        let z = zero.handle();
        let mut pending = Box::pin(z.ask());
        assert!(once(pending.as_mut()).await.is_pending());
        assert_eq!(z.status().active, 0);
        // Native epoch and never-dispatched zero produce a self-check, not
        // an armed 200 ms timer. Observe three actual cooperative checks.
        assert_eq!(timer(&z), None);
        assert!(z.0.feedback.as_ref().unwrap().lock().unwrap().immediate);
        let zero_time = Instant::now();
        let mut progress = z.0.changes.subscribe();
        for _ in 0..3 {
            until(|| progress.has_changed().unwrap()).await;
            let _ = progress.borrow_and_update();
            assert!(once(pending.as_mut()).await.is_pending());
            assert_eq!(
                z.status(),
                Status {
                    active: 0,
                    waiting: 1,
                    closed: false
                }
            );
            assert_eq!(timer(&z), None);
        }
        assert_eq!(Instant::now(), zero_time);
        zero.close();
        assert!(matches!(
            pending.await,
            Err(Error::Queue(crate::Error::Closed))
        ));
        zero.finish().await.unwrap();

        let owner = owner(
            policy(5, Some(10)),
            Settings {
                rate_modifiers: vec![(b"mempool".to_vec(), 100.into())],
                ..Settings::default()
            },
        );
        let handle = owner.handle();
        let held = handle.ask().await.unwrap();
        tokio::time::advance(Duration::from_micros(1)).await;
        handle.set_local(b"mempool", &1.into()).unwrap();
        let mut waiting = Box::pin(handle.ask());
        assert!(once(waiting.as_mut()).await.is_pending());
        let old = timer(&handle).unwrap();
        let last = handle.0.state.lock().unwrap().last_dispatch;
        handle.set_local(b"mempool", &0.into()).unwrap();
        assert_eq!(timer(&handle), Some(old));
        assert_eq!(handle.0.state.lock().unwrap().last_dispatch, last);
        assert!(once(waiting.as_mut()).await.is_pending());
        tokio::time::advance(Duration::from_millis(101)).await;
        until(|| handle.status().waiting == 0).await;
        let waiting = waiting.await.unwrap();
        drop(waiting);
        drop(held);
        owner.finish().await.unwrap();
    });
}

#[test]
fn local_feedback_checks_on_eleventh_backlogged_arrival_and_keeps_local_bounds() {
    runtime().block_on(async {
        let owner = Owner::with_clock(
            policy(1, None),
            Limits {
                active: 2,
                waiting: 12,
            },
            Settings::default(),
            Instant::now(),
            1_000_000_000,
        )
        .unwrap();
        let handle = owner.handle();
        let held = handle.ask().await.unwrap();
        let mut waiting = Vec::new();
        for index in 0..12 {
            let mut request = Box::pin(handle.ask());
            assert!(once(request.as_mut()).await.is_pending());
            waiting.push(request);
            let mode = handle.0.feedback.as_ref().unwrap().lock().unwrap();
            assert_eq!(mode.arrivals, if index == 11 { 0 } else { index });
            assert_eq!(mode.timer.is_some(), (1..11).contains(&index));
        }
        assert_eq!(
            handle.status(),
            Status {
                active: 1,
                waiting: 12,
                closed: false
            }
        );
        let mut over_limit = Box::pin(handle.ask());
        assert!(matches!(
            once(over_limit.as_mut()).await,
            Poll::Ready(Err(Error::Queue(crate::Error::Capacity)))
        ));
        assert_eq!(owner.owner.0.limits.active, 2);
        assert_eq!(owner.owner.0.limits.waiting, 12);
        // One real release dispatches oldest only; cancelling its granted
        // future returns capacity and the following queued request stays FIFO.
        let oldest = handle
            .0
            .state
            .lock()
            .unwrap()
            .queue
            .front()
            .unwrap()
            .clone();
        drop(held);
        until(|| oldest.state.load(Ordering::Relaxed) == ACTIVE).await;
        let Poll::Ready(Ok(granted)) = once(waiting[0].as_mut()).await else {
            panic!("oldest not granted")
        };
        assert!(Arc::ptr_eq(&granted.entry, &oldest));
        assert!(once(waiting[1].as_mut()).await.is_pending());
        owner.close();
        drop(granted);
        drop(waiting);
        owner.finish().await.unwrap();
        assert_eq!(
            handle.status(),
            Status {
                active: 0,
                waiting: 0,
                closed: true
            }
        );
    });
}

#[test]
fn local_feedback_revisit_rechecks_timer_after_a_new_arrival() {
    runtime().block_on(async {
        let owner = owner(policy(1, None), Settings::default());
        let handle = owner.handle();
        let held = handle.ask().await.unwrap();
        let mut first = Box::pin(handle.ask());
        assert!(once(first.as_mut()).await.is_pending());
        assert_eq!(timer(&handle), None);
        drop(held);
        assert!(handle.0.feedback.as_ref().unwrap().lock().unwrap().revisit);
        // Poll synchronously before the driver handles the posted revisit.
        // This ordinary backlogged arrival arms the startup check timer.
        let mut second = Box::pin(handle.ask());
        assert!(once(second.as_mut()).await.is_pending());
        let armed = timer(&handle).unwrap();
        until(|| !handle.0.feedback.as_ref().unwrap().lock().unwrap().revisit).await;
        assert_eq!(timer(&handle), Some(armed));
        assert_eq!(
            handle.status(),
            Status {
                active: 0,
                waiting: 2,
                closed: false
            }
        );
        assert!(once(first.as_mut()).await.is_pending());
        assert!(once(second.as_mut()).await.is_pending());
        tokio::time::advance(Duration::from_millis(1001)).await;
        until(|| handle.status().active == 1).await;
        let first = first.await.unwrap();
        assert!(once(second.as_mut()).await.is_pending());
        owner.close();
        assert!(matches!(
            second.await,
            Err(Error::Queue(crate::Error::Closed))
        ));
        drop(first);
        owner.finish().await.unwrap();
    });
}

#[test]
fn local_feedback_timeout_is_strict_and_queued_cancellation_returns_capacity() {
    runtime().block_on(async {
        let mut p = policy(1, None);
        p.max_time_ms = Some(10.into());
        p.max_size = Some(1.into());
        let owner = owner(p, Settings::default());
        let handle = owner.handle();
        let held = handle.ask().await.unwrap();
        let mut pending = Box::pin(handle.ask());
        assert!(once(pending.as_mut()).await.is_pending());
        let entry = handle
            .0
            .state
            .lock()
            .unwrap()
            .queue
            .front()
            .unwrap()
            .clone();
        let mut rejected = Box::pin(handle.ask());
        assert!(matches!(
            once(rejected.as_mut()).await,
            Poll::Ready(Err(Error::Queue(crate::Error::Rejected)))
        ));
        drop(pending);
        assert_eq!(handle.status().waiting, 0);
        let mut pending = Box::pin(handle.ask());
        assert!(once(pending.as_mut()).await.is_pending());
        assert!(!Arc::ptr_eq(
            handle.0.state.lock().unwrap().queue.front().unwrap(),
            &entry
        ));
        tokio::time::advance(Duration::from_millis(10)).await;
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        assert!(
            once(pending.as_mut()).await.is_pending(),
            "equality is not expiration"
        );
        tokio::time::advance(Duration::from_millis(1)).await;
        until(|| handle.status().waiting == 0).await;
        assert!(matches!(
            pending.await,
            Err(Error::Queue(crate::Error::Timeout))
        ));
        assert_eq!(handle.status().active, 1);
        drop(held);
        owner.finish().await.unwrap();
    });
}

fn legacy_record_error_order_is_preserved() {
    let bounded = Bounds {
        entries: 1,
        ..Bounds::default()
    };
    let rows = || vec![(b"cpu".to_vec(), 1.into()), (b"other".to_vec(), 2.into())];
    let absent = Policy {
        counter: None,
        ..policy(1, Some(1))
    };
    let mut huge = policy(1, Some(1));
    huge.counter = Some(BigInt::from(1) << 2048);
    let mut oversized_preset = policy(1, Some(1));
    oversized_preset.counter = Some(BigInt::from(1) << 4096);
    let limit = Error::Scalar(scalar::Error::Limit);
    let configuration = Error::Queue(crate::Error::Configuration);
    let cases = [
        (
            absent.clone(),
            Settings {
                counter_modifiers: rows(),
                bounds: bounded,
                ..Default::default()
            },
            Some(configuration),
        ),
        (
            policy(1, Some(1)),
            Settings {
                counter_modifiers: rows(),
                bounds: bounded,
                ..Default::default()
            },
            Some(limit),
        ),
        (
            huge,
            Settings {
                rate_modifiers: rows(),
                bounds: bounded,
                ..Default::default()
            },
            Some(Error::Scalar(scalar::Error::Native(
                scalar::NativeFault::Badarith,
            ))),
        ),
        (
            oversized_preset,
            Settings {
                rate_modifiers: rows(),
                bounds: bounded,
                ..Default::default()
            },
            Some(limit),
        ),
        (
            absent.clone(),
            Settings {
                counter_modifiers: rows(),
                rate_modifiers: rows(),
                bounds: bounded,
            },
            Some(configuration),
        ),
        (
            absent.clone(),
            Settings {
                counter_modifiers: rows(),
                bounds: Bounds {
                    entries: 0,
                    ..bounded
                },
                ..Default::default()
            },
            Some(limit),
        ),
        (absent, Settings::default(), None),
        (
            policy(1, None),
            Settings {
                rate_modifiers: rows(),
                bounds: bounded,
                ..Default::default()
            },
            Some(configuration),
        ),
        (
            policy(-1, Some(1)),
            Settings {
                rate_modifiers: rows(),
                bounds: bounded,
                ..Default::default()
            },
            Some(limit),
        ),
        (
            policy(-1, Some(1)),
            Settings::default(),
            Some(Error::UnsupportedRate),
        ),
    ];
    let typed = |settings: Settings| IndicatorSettings {
        counter_modifiers: settings
            .counter_modifiers
            .into_iter()
            .map(|(k, v)| (Indicator::Binary(k), v))
            .collect(),
        rate_modifiers: settings
            .rate_modifiers
            .into_iter()
            .map(|(k, v)| (Indicator::Binary(k), v))
            .collect(),
        bounds: settings.bounds,
    };
    for (policy, settings, expected) in cases {
        assert_eq!(Mode::new(&policy, settings.clone(), 1).err(), expected);
        assert_eq!(
            validate(policy.clone(), Limits::default(), settings.clone()).err(),
            expected
        );
        assert_eq!(
            validate_indicators(policy.clone(), Limits::default(), typed(settings.clone())).err(),
            expected
        );
        // Constructor clock/runtime refusal still precedes policy preflight.
        assert_eq!(
            Owner::with_clock(
                policy.clone(),
                Limits::default(),
                settings.clone(),
                Instant::now(),
                0
            )
            .err(),
            Some(Error::Clock)
        );
        assert_eq!(
            Owner::with_clock(
                policy.clone(),
                Limits::default(),
                settings.clone(),
                Instant::now(),
                1
            )
            .err(),
            Some(Error::Driver)
        );
        runtime().block_on(async {
            let legacy = Owner::with_clock(
                policy.clone(),
                Limits::default(),
                settings.clone(),
                Instant::now(),
                1,
            );
            assert_eq!(legacy.as_ref().err().copied(), expected);
            if let Ok(owner) = legacy {
                owner.finish().await.unwrap();
            }
            let typed_owner = Owner::with_indicator_clock(
                policy,
                Limits::default(),
                typed(settings),
                Instant::now(),
                1,
            );
            assert_eq!(typed_owner.as_ref().err().copied(), expected);
            if let Ok(owner) = typed_owner {
                owner.finish().await.unwrap();
            }
        });
    }
}

#[test]
fn cpu_indicator_updates_are_explicit_and_legacy_binary_updates_stay_binary() {
    legacy_record_error_order_is_preserved();
    runtime().block_on(async {
        let typed_owner = Owner::with_indicator_clock(
            policy(2, None),
            Limits {
                active: 4,
                waiting: 4,
            },
            IndicatorSettings {
                counter_modifiers: vec![(Indicator::Cpu, 50.into())],
                ..Default::default()
            },
            Instant::now(),
            1_000_000_000,
        )
        .unwrap();
        let handle = typed_owner.handle();
        handle.set_local(b"cpu", &1.into()).unwrap();
        handle.set_local(b"cpu.level", &1.into()).unwrap();
        let a = handle.ask().await.unwrap();
        let b = handle.ask().await.unwrap();
        assert_eq!(handle.status().active, 2);
        handle.set_indicator(&Indicator::Cpu, &1.into()).unwrap();
        assert_eq!(
            handle.status().active,
            2,
            "lowering the counter never revokes accepted leases"
        );
        let mut next = Box::pin(handle.ask());
        assert!(once(next.as_mut()).await.is_pending());
        drop(a);
        assert!(once(next.as_mut()).await.is_pending());
        drop(b);
        let c = next.await.unwrap();
        drop(c);
        typed_owner.finish().await.unwrap();
        let legacy = owner(
            policy(2, None),
            Settings {
                counter_modifiers: vec![(b"cpu".to_vec(), 50.into())],
                ..Default::default()
            },
        );
        let handle = legacy.handle();
        handle.set_indicator(&Indicator::Cpu, &1.into()).unwrap();
        let a = handle.ask().await.unwrap();
        let b = handle.ask().await.unwrap();
        assert_eq!(handle.status().active, 2);
        handle.set_local(b"cpu", &1.into()).unwrap();
        let mut next = Box::pin(handle.ask());
        assert!(once(next.as_mut()).await.is_pending());
        drop(a);
        assert!(once(next.as_mut()).await.is_pending());
        drop(b);
        let c = next.await.unwrap();
        drop(c);
        legacy.finish().await.unwrap();
    });
}

#[derive(Debug, PartialEq)]
struct BatchRecordSnapshot {
    preset: BigInt,
    configured: Vec<(Indicator, BigInt)>,
    active: Vec<(Indicator, BigInt)>,
    limit: BigInt,
    interval: Option<f64>,
}
fn batch_record_snapshot(record: &Record) -> BatchRecordSnapshot {
    BatchRecordSnapshot {
        preset: record.modifiers.preset().clone(),
        configured: record.modifiers.configured().to_vec(),
        active: record.modifiers.active().to_vec(),
        limit: record.effective.limit().clone(),
        interval: record.effective.interval_ms(),
    }
}
#[derive(Debug, PartialEq)]
struct BatchModeSnapshot {
    counter: Option<BatchRecordSnapshot>,
    rate: Option<BatchRecordSnapshot>,
    origin: u64,
    interval: Option<f64>,
    timer: Option<Timer>,
    sequence: u64,
    immediate: bool,
    revisit: bool,
    arrivals: usize,
    failure: Option<Error>,
}
fn batch_snapshot(mode: &Mode) -> BatchModeSnapshot {
    BatchModeSnapshot {
        counter: mode.counter.as_ref().map(batch_record_snapshot),
        rate: mode.rate.as_ref().map(batch_record_snapshot),
        origin: mode.origin,
        interval: mode.check_interval_ms,
        timer: mode.timer,
        sequence: mode.sequence,
        immediate: mode.immediate,
        revisit: mode.revisit,
        arrivals: mode.arrivals,
        failure: mode.failure,
    }
}
fn batch_key(key: &[u8]) -> Indicator {
    Indicator::Binary(key.to_vec())
}

#[test]
fn local_feedback_batch_swap_preserves_single_key_refusal_and_owner_state() {
    runtime().block_on(async {
        let mempool = batch_key(b"mempool.size");
        let owner = Owner::with_indicator_clock(
            policy(2, Some(10)),
            Limits {
                active: 2,
                waiting: 1,
            },
            IndicatorSettings {
                rate_modifiers: vec![(Indicator::Cpu, 100.into()), (mempool.clone(), 100.into())],
                ..Default::default()
            },
            Instant::now(),
            1_000_000_000,
        )
        .unwrap();
        let handle = owner.handle();
        handle.set_indicator(&mempool, &1.into()).unwrap();
        let mut changes = handle.0.changes.subscribe();
        let before = batch_snapshot(&handle.0.feedback.as_ref().unwrap().lock().unwrap());
        assert_eq!(
            handle.set_indicator(&Indicator::Cpu, &1.into()),
            Err(Error::UnsupportedRate)
        );
        assert_eq!(
            batch_snapshot(&handle.0.feedback.as_ref().unwrap().lock().unwrap()),
            before
        );
        assert!(!changes.has_changed().unwrap());
        handle
            .set_indicators(&[(Indicator::Cpu, 1.into()), (mempool, 0.into())])
            .unwrap();
        assert!(changes.has_changed().unwrap());
        drop(changes.borrow_and_update());
        {
            let mode = handle.0.feedback.as_ref().unwrap().lock().unwrap();
            let rate = mode.rate.as_ref().unwrap();
            assert_eq!(rate.effective.limit(), &BigInt::from(0));
            assert_eq!(rate.effective.interval_ms(), None);
            assert_eq!(rate.modifiers.active(), &[(Indicator::Cpu, 100.into())]);
            assert_eq!(mode.check_interval_ms, before.interval);
            assert_eq!(mode.timer, before.timer);
            assert_eq!(mode.revisit, before.revisit);
        }
        // Failure/closed ordering precedes the new borrowed-input preflight.
        owner.close();
        drop(changes.borrow_and_update());
        let oversized = vec![(Indicator::Cpu, BigInt::from(1) << 4097)];
        assert_eq!(
            handle.set_indicators(&oversized),
            Err(Error::Queue(crate::Error::Closed))
        );
        assert!(!changes.has_changed().unwrap());
        {
            let mut mode = handle.0.feedback.as_ref().unwrap().lock().unwrap();
            mode.failure = Some(Error::UnsupportedRate);
        }
        assert_eq!(
            handle.set_indicators(&oversized),
            Err(Error::UnsupportedRate)
        );
        // Restore the test-injected failure so ordinary shutdown still joins.
        handle.0.feedback.as_ref().unwrap().lock().unwrap().failure = None;
        owner.finish().await.unwrap();
    });
}

#[test]
fn local_feedback_batch_bounds_and_late_refusals_leave_both_records_unchanged() {
    let a = batch_key(b"a");
    let b = batch_key(b"b");
    let bounds = Bounds {
        entries: 2,
        text_bytes: 2,
        integer_bits: 8,
    };
    let mut mode = Mode::new_keyed(
        &policy(5, Some(10)),
        IndicatorSettings {
            counter_modifiers: vec![(a.clone(), 1.into()), (b.clone(), 1.into())],
            rate_modifiers: vec![(a.clone(), 100.into()), (b.clone(), 100.into())],
            bounds,
        },
        1_000_000_000,
    )
    .unwrap();
    mode.update_indicators(&[(b.clone(), 1.into())]).unwrap();
    let before = batch_snapshot(&mode);
    let cases = [
        (
            vec![(a.clone(), 1.into()), (b.clone(), 1.into())],
            Error::UnsupportedRate,
        ),
        // Input fits eight bits; the later rate correction3*100 does not.
        (
            vec![(a.clone(), 3.into())],
            Error::Scalar(scalar::Error::Limit),
        ),
        (
            vec![(a.clone(), 0.into()); 3],
            Error::Scalar(scalar::Error::Limit),
        ),
        (
            vec![(batch_key(b"xxx"), 0.into())],
            Error::Scalar(scalar::Error::Limit),
        ),
        (
            vec![(a.clone(), BigInt::from(1) << 8)],
            Error::Scalar(scalar::Error::Limit),
        ),
    ];
    for (input, expected) in cases {
        let retained_input = input.clone();
        assert_eq!(mode.update_indicators(&input), Err(expected));
        assert_eq!(batch_snapshot(&mode), before);
        assert_eq!(input, retained_input);
    }
    // All three new borrowed-input allowances can be met exactly, including
    // repeated/unknown keys. Zero weights retain no correction or owned key.
    let mut boundary = Mode::new_keyed(
        &policy(5, None),
        IndicatorSettings {
            counter_modifiers: vec![(a.clone(), 0.into()), (b.clone(), 0.into())],
            bounds,
            ..Default::default()
        },
        1_000_000_000,
    )
    .unwrap();
    boundary
        .update_indicators(&[(a, 255.into()), (b, 255.into())])
        .unwrap();
    assert_eq!(
        boundary.counter.as_ref().unwrap().effective.limit(),
        &BigInt::from(5)
    );
    assert!(
        boundary
            .counter
            .as_ref()
            .unwrap()
            .modifiers
            .active()
            .is_empty()
    );
    let before = batch_snapshot(&boundary);
    boundary.update_indicators(&[]).unwrap();
    assert_eq!(batch_snapshot(&boundary), before);
}

#[test]
fn local_feedback_batch_preserves_pending_timer_lease_and_final_record_revisit() {
    runtime().block_on(async {
        let counter = batch_key(b"counter");
        let a = batch_key(b"a");
        let b = batch_key(b"b");
        let owner = Owner::with_indicator_clock(
            policy(2, Some(10)),
            Limits {
                active: 2,
                waiting: 1,
            },
            IndicatorSettings {
                counter_modifiers: vec![(counter.clone(), 15.into())],
                rate_modifiers: vec![(a.clone(), 100.into()), (b.clone(), 100.into())],
                ..Default::default()
            },
            Instant::now(),
            1_000_000_000,
        )
        .unwrap();
        let handle = owner.handle();
        let held = handle.ask().await.unwrap();
        tokio::time::advance(Duration::from_micros(1)).await;
        let mut waiting = Box::pin(handle.ask());
        assert!(once(waiting.as_mut()).await.is_pending());
        let original_timer = timer(&handle).unwrap();
        let (entry, last_dispatch) = {
            let state = handle.0.state.lock().unwrap();
            (state.queue.front().unwrap().clone(), state.last_dispatch)
        };
        handle.set_indicator(&a, &1.into()).unwrap();
        handle
            .set_indicators(&[(b.clone(), 1.into()), (a, 0.into()), (counter, (-1).into())])
            .unwrap();
        assert_eq!(handle.status().active, 1);
        assert_eq!(handle.status().waiting, 1);
        assert_eq!(timer(&handle), Some(original_timer));
        {
            let mode = handle.0.feedback.as_ref().unwrap().lock().unwrap();
            assert!(
                !mode.revisit,
                "a pending timer suppresses a counter revisit"
            );
            assert_eq!(mode.check_interval_ms, Some(100.0));
        }
        for _ in 0..8 {
            tokio::task::yield_now().await;
            assert!(once(waiting.as_mut()).await.is_pending());
            assert_eq!(timer(&handle), Some(original_timer));
        }
        {
            let state = handle.0.state.lock().unwrap();
            assert!(Arc::ptr_eq(state.queue.front().unwrap(), &entry));
            assert_eq!(state.last_dispatch, last_dispatch);
        }
        handle.set_indicators(&[(b, 0.into())]).unwrap();
        assert_eq!(timer(&handle), Some(original_timer));
        tokio::time::advance(Duration::from_millis(101)).await;
        until(|| entry.state.load(Ordering::Relaxed) == ACTIVE).await;
        let second = waiting.await.unwrap();
        assert_eq!(handle.status().active, 2);
        drop(held);
        drop(second);
        owner.finish().await.unwrap();
    });
    let key = batch_key(b"mempool");
    let mut mode = Mode::new(
        &policy(5, None),
        Settings {
            counter_modifiers: vec![(b"mempool".to_vec(), 15.into())],
            ..Default::default()
        },
        1_000_000_000,
    )
    .unwrap();
    mode.update(b"mempool", &2.into()).unwrap();
    mode.revisit = false;
    mode.update_indicators(&[(key.clone(), 3.into())]).unwrap();
    assert_eq!(
        mode.counter.as_ref().unwrap().effective.limit(),
        &BigInt::from(3)
    );
    assert!(
        mode.revisit,
        "equal limits still compare the whole final counter record"
    );
    mode.revisit = false;
    mode.update_indicators(&[(key.clone(), 4.into()), (key, 2.into())])
        .unwrap();
    assert_eq!(
        mode.counter.as_ref().unwrap().effective.limit(),
        &BigInt::from(3)
    );
    assert!(
        !mode.revisit,
        "only the old and final counter records control revisit"
    );
}

#[test]
fn local_feedback_batch_records_match_original_native_capture() {
    use serde_json::Value;
    fn key(value: &Value, native: bool) -> Indicator {
        if value.get("atom").is_some() {
            assert_eq!(value["atom"], "cpu");
            Indicator::Cpu
        } else if native {
            let bytes = value["binary_hex"].as_str().unwrap().as_bytes();
            assert_eq!(bytes.len() % 2, 0);
            Indicator::Binary(
                bytes
                    .chunks_exact(2)
                    .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
                    .collect(),
            )
        } else {
            Indicator::Binary(value["binary"].as_str().unwrap().as_bytes().to_vec())
        }
    }
    fn pairs(value: &Value, native: bool) -> Vec<(Indicator, BigInt)> {
        let values = if native { &value["list"] } else { value };
        values
            .as_array()
            .unwrap()
            .iter()
            .map(|pair| {
                let pair = if native { &pair["tuple"] } else { pair };
                let number = if native {
                    pair[1]["integer"].as_str().unwrap().to_owned()
                } else {
                    pair[1].to_string()
                };
                (key(&pair[0], native), number.parse().unwrap())
            })
            .collect()
    }
    fn field<'a>(value: &'a Value, name: &str) -> &'a Value {
        &value["map"]
            .as_array()
            .unwrap()
            .iter()
            .find(|pair| pair[0]["atom"] == name)
            .unwrap()[1]
    }
    fn record(input: &Value) -> Record {
        let modifiers = IndicatorModifiers::new(
            input["preset"].to_string().parse().unwrap(),
            pairs(&input["weights"], false),
            pairs(&input["active"], false),
            Bounds::default(),
        )
        .unwrap();
        let effective = modifiers.effective().unwrap();
        Record {
            modifiers,
            effective,
        }
    }
    fn assert_record(actual: &Record, expected: &Value, counter: bool) {
        let fields = expected["tuple"].as_array().unwrap();
        let native_rate = if counter {
            assert_eq!(fields.len(), 8);
            assert_eq!(fields[0]["atom"], "cr");
            assert_eq!(fields[2]["integer"], "1");
            assert_eq!(fields[3]["integer"], "0");
            assert_eq!(fields[5]["atom"], "undefined");
            assert!(fields[6]["list"].as_array().unwrap().is_empty());
            assert_eq!(fields[7]["atom"], "false");
            &fields[4]
        } else {
            assert_eq!(fields.len(), 3);
            assert_eq!(fields[0]["atom"], "rr");
            &fields[2]
        };
        assert_eq!(fields[1]["atom"], "tx_pool_push");
        let rate = native_rate["tuple"].as_array().unwrap();
        assert_eq!(rate.len(), 6);
        assert_eq!(rate[0]["atom"], "rate");
        assert_eq!(
            *actual.effective.limit(),
            rate[1]["integer"]
                .as_str()
                .unwrap()
                .parse::<BigInt>()
                .unwrap()
        );
        assert_eq!(
            *actual.modifiers.preset(),
            rate[2]["integer"]
                .as_str()
                .unwrap()
                .parse::<BigInt>()
                .unwrap()
        );
        match actual.effective.interval_ms() {
            None => assert_eq!(rate[3]["atom"], "undefined"),
            Some(interval) => assert_eq!(
                interval.to_bits(),
                rate[3]["float"]
                    .as_str()
                    .unwrap()
                    .parse::<f64>()
                    .unwrap()
                    .to_bits()
            ),
        }
        assert_eq!(actual.modifiers.configured(), pairs(&rate[4], true));
        assert_eq!(actual.modifiers.active(), pairs(&rate[5], true));
    }
    let fixture: Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/erlang_local_feedback_batches.json"
    ))
    .unwrap();
    let rows = fixture["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 8);
    let mut final_rate_refusals = 0;
    for row in rows {
        let input = &row["input"];
        assert_eq!(row["outcome"]["kind"], "return");
        let observed = &row["outcome"]["value"];
        let counter = input["kind"] == "counter";
        let updates = pairs(&input["updates"], false);
        let initial = record(input);
        assert_record(&initial, field(observed, "initial"), counter);
        let staged = initial.updated_batch(&updates, Bounds::default()).unwrap();
        assert_record(&staged, field(observed, "batch"), counter);
        let increased = field(observed, "record_increased")["atom"] == "true";
        assert_eq!(initial.cmp(&staged).is_lt(), increased);
        let sequential = field(observed, "sequential")["list"].as_array().unwrap();
        assert_eq!(sequential.len(), updates.len());
        let mut prior = record(input);
        for ((key, level), expected) in updates.iter().zip(sequential) {
            prior = prior
                .updated(Input::Indicator(key), level, Bounds::default())
                .unwrap();
            assert_record(&prior, expected, counter);
        }
        assert_record(&prior, field(observed, "sequential_final"), counter);
        let preset = initial.modifiers.preset().clone();
        let configured = initial.modifiers.configured().to_vec();
        let mut mode = Mode::new_keyed(
            &Policy {
                counter: counter.then_some(preset.clone()),
                rate: (!counter).then_some(preset),
                max_size: Some(16.into()),
                max_time_ms: None,
            },
            IndicatorSettings {
                counter_modifiers: if counter { configured.clone() } else { vec![] },
                rate_modifiers: if counter { vec![] } else { configured },
                bounds: Bounds::default(),
            },
            1_000_000_000,
        )
        .unwrap();
        if counter {
            mode.counter = Some(initial);
        } else {
            mode.rate = Some(initial);
        }
        let before = batch_snapshot(&mode);
        if !counter && staged.effective.limit().sign() == Sign::Minus {
            assert_eq!(
                mode.update_indicators(&updates),
                Err(Error::UnsupportedRate)
            );
            assert_eq!(batch_snapshot(&mode), before);
            final_rate_refusals += 1;
        } else {
            mode.update_indicators(&updates).unwrap();
            let actual = if counter {
                mode.counter.as_ref().unwrap()
            } else {
                mode.rate.as_ref().unwrap()
            };
            assert_record(actual, field(observed, "batch"), counter);
            assert_eq!(mode.revisit, counter && increased);
            assert_eq!(mode.check_interval_ms, before.interval);
            assert_eq!(mode.timer, before.timer);
        }
    }
    assert_eq!(
        final_rate_refusals, 1,
        "negative native pure records remain distinct from local live-rate refusal"
    );
}
