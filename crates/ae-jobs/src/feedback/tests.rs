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
