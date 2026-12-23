use super::*;
use serde_json::Value;
impl Default for Policy {
    fn default() -> Self {
        Self {
            counter: Some(10.into()),
            rate: None,
            max_size: Some(5.into()),
            max_time_ms: None,
        }
    }
}
#[test]
fn native_rate_counter_and_expiration_vectors_are_unchanged() {
    let data: Value = serde_json::from_str(include_str!(
        "../../ae-node/tests/fixtures/erlang_channel_websocket_jobs.json"
    ))
    .unwrap();
    for row in data["rate"].as_array().unwrap() {
        let rate = row[0].as_f64().unwrap();
        let elapsed = row[1].as_i64().unwrap();
        assert_eq!(
            rate_quota(1000.0 / rate, (elapsed >= 0).then_some(elapsed as u64)),
            row[2].as_u64().unwrap() as usize,
            "{row}"
        );
    }
    for row in data["counter"].as_array().unwrap() {
        let limit = row[0].as_i64().unwrap();
        let active = row[1].as_u64().unwrap() as usize;
        assert_eq!(
            bound(&Some(limit.into())).saturating_sub(active),
            row[2].as_u64().unwrap() as usize,
            "{row}"
        );
    }
    for row in data["expired"].as_array().unwrap() {
        assert_eq!(
            expired(
                row[0].as_u64().unwrap(),
                row[1].as_u64().unwrap(),
                row[2].as_i64().unwrap()
            ),
            row[3] == 1,
            "{row}"
        );
    }
}

#[test]
fn accumulated_rate_credits_dispatch_fifo_burst_and_reset_fraction() {
    let owner = Owner::new(
        Policy {
            counter: Some(2.into()),
            rate: Some(3.into()),
            ..Default::default()
        },
        Limits::default(),
    )
    .unwrap();
    let mut state = owner.0.state.lock().unwrap();
    let entries = (0..4)
        .map(|_| {
            Arc::new(Entry {
                state: AtomicU8::new(WAITING),
                since: 0,
            })
        })
        .collect::<Vec<_>>();
    state.queue.extend(entries.iter().cloned());
    assert!(state.pump(0, owner.0.limits));
    assert_eq!(state.active, 1);
    assert!(!state.pump(333_333, owner.0.limits));
    assert!(state.pump(333_334, owner.0.limits));
    assert_eq!(state.active, 2);
    state.active = 0;
    assert!(state.pump(1_333_334, owner.0.limits));
    assert_eq!(state.active, 2);
    assert!(state.queue.is_empty());
    assert!(
        entries
            .iter()
            .all(|e| e.state.load(Ordering::Relaxed) == ACTIVE)
    );
    assert_eq!(rate_quota(state.interval_ms.unwrap(), Some(333_333)), 0);
    drop(state);
}

async fn poll_once<F: std::future::Future>(
    mut f: std::pin::Pin<&mut F>,
) -> std::task::Poll<F::Output> {
    std::future::poll_fn(|cx| std::task::Poll::Ready(f.as_mut().poll(cx))).await
}
fn timed(size: usize) -> Policy {
    Policy {
        counter: Some(1.into()),
        max_time_ms: Some(320.into()),
        max_size: Some(size.into()),
        rate: None,
    }
}

#[tokio::test(start_paused = true)]
async fn timed_counter_expires_the_head_before_granting_a_younger_request() {
    for size in [1, 2] {
        let owner = Owner::new(timed(size), Limits::default()).unwrap();
        let queue = owner.handle();
        let holder = queue.ask().await.unwrap();
        let mut head = Box::pin(queue.ask());
        assert!(poll_once(head.as_mut()).await.is_pending());
        tokio::time::advance(Duration::from_millis(25)).await;
        drop(holder);
        tokio::time::advance(Duration::from_millis(36)).await;
        assert!(poll_once(head.as_mut()).await.is_pending());
        assert_eq!(queue.status().active, 0);
        let mut second = Box::pin(queue.ask());
        if size == 1 {
            assert!(matches!(
                poll_once(second.as_mut()).await,
                std::task::Poll::Ready(Err(Error::Rejected))
            ));
        } else {
            assert!(poll_once(second.as_mut()).await.is_pending());
        }
        assert_eq!(queue.status().waiting, size);
        tokio::time::advance(Duration::from_millis(259)).await;
        assert!(poll_once(head.as_mut()).await.is_pending());
        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(matches!(head.await, Err(Error::Timeout)));
        if size == 2 {
            drop(second.await.unwrap());
        }
        assert_eq!(queue.status().waiting, 0);
        drop(queue.ask().await.unwrap());
        owner.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn timed_counter_cancellation_and_shutdown_clear_the_wait() {
    let owner = Owner::new(timed(2), Limits::default()).unwrap();
    let queue = owner.handle();
    let holder = queue.ask().await.unwrap();
    let mut head = Box::pin(queue.ask());
    assert!(poll_once(head.as_mut()).await.is_pending());
    drop(holder);
    drop(head);
    assert_eq!(queue.status().waiting, 0);
    let holder = queue.ask().await.unwrap();
    let mut last = Box::pin(queue.ask());
    assert!(poll_once(last.as_mut()).await.is_pending());
    drop(holder);
    owner.close();
    assert!(matches!(last.await, Err(Error::Closed)));
    owner.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn omitted_wait_limit_or_local_active_limit_allows_prompt_release() {
    for policy in [
        Policy {
            max_time_ms: None,
            ..timed(1)
        },
        Policy {
            counter: Some(2.into()),
            ..timed(1)
        },
    ] {
        let owner = Owner::new(
            policy,
            Limits {
                active: 1,
                waiting: 1,
            },
        )
        .unwrap();
        let queue = owner.handle();
        let holder = queue.ask().await.unwrap();
        let mut first = Box::pin(queue.ask());
        assert!(poll_once(first.as_mut()).await.is_pending());
        tokio::time::advance(Duration::from_millis(25)).await;
        drop(holder);
        let std::task::Poll::Ready(Ok(lease)) = poll_once(first.as_mut()).await else {
            panic!("release should grant immediately");
        };
        drop(lease);
        owner.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn eleventh_additional_enqueue_checks_the_counter_and_rearms_the_timer() {
    let owner = Owner::new(
        Policy {
            max_time_ms: Some(1200.into()),
            ..timed(12)
        },
        Limits::default(),
    )
    .unwrap();
    let queue = owner.handle();
    let holder = queue.ask().await.unwrap();
    let mut waiters = VecDeque::new();
    let mut first = Box::pin(queue.ask());
    assert!(poll_once(first.as_mut()).await.is_pending());
    waiters.push_back(first);
    drop(holder);
    for index in 1..12 {
        tokio::time::advance(Duration::from_millis(40)).await;
        let mut request = Box::pin(queue.ask());
        assert!(poll_once(request.as_mut()).await.is_pending());
        waiters.push_back(request);
        if index <= 10 {
            assert_eq!(queue.status().waiting, index + 1);
        }
    }
    assert_eq!(queue.status().waiting, 11);
    drop(waiters.pop_front().unwrap().await.unwrap());
    assert_eq!(queue.status().active, 0);
    tokio::time::advance(Duration::from_millis(801)).await;
    for index in 1..12 {
        if index > 1 && index % 2 == 1 {
            tokio::time::advance(Duration::from_millis(80)).await;
        }
        let mut request = waiters.pop_front().unwrap();
        let std::task::Poll::Ready(result) = poll_once(request.as_mut()).await else {
            panic!("waiter {index} has no outcome")
        };
        if index % 2 == 1 {
            assert!(matches!(result, Err(Error::Timeout)));
        } else {
            drop(result.unwrap());
        }
    }
    assert_eq!(queue.status().waiting, 0);
    drop(queue.ask().await.unwrap());
    owner.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn mixed_counter_expiry_preserves_the_first_timer_and_later_rate_credit() {
    use std::task::Poll;

    // The first arrival is either immediately after a grant or after credit
    // has accumulated while the single native counter is still occupied.
    for (interval, ready, size, next) in [
        (100, true, 1, Err(Error::Rejected)),
        (100, true, 2, Ok(201)),
        (100, false, 1, Err(Error::Rejected)),
        (100, false, 2, Ok(201)),
        (250, true, 1, Err(Error::Rejected)),
        (250, true, 2, Ok(201)),
        (250, false, 1, Err(Error::Rejected)),
        (250, false, 2, Ok(250)),
    ] {
        let owner = Owner::new(
            Policy {
                rate: Some((1000u64 / interval).into()),
                max_time_ms: Some(200.into()),
                ..timed(size)
            },
            Limits::default(),
        )
        .unwrap();
        let queue = owner.handle();
        let holder = queue.ask().await.unwrap();
        if ready {
            tokio::time::advance(Duration::from_millis(interval + 40)).await;
        }
        let mut head = Box::pin(queue.ask());
        assert!(poll_once(head.as_mut()).await.is_pending());
        tokio::time::advance(Duration::from_millis(25)).await;
        drop(holder);
        tokio::time::advance(Duration::from_millis(115)).await;
        assert!(poll_once(head.as_mut()).await.is_pending());
        assert_eq!(queue.status().active, 0);
        let mut later = Box::pin(queue.ask());
        let initial = poll_once(later.as_mut()).await;
        if next.is_err() {
            assert!(matches!(initial, Poll::Ready(Err(Error::Rejected))));
        } else {
            assert!(initial.is_pending());
        }
        assert_eq!(queue.status().waiting, size);
        tokio::time::advance(Duration::from_millis(60)).await;
        assert!(poll_once(head.as_mut()).await.is_pending());
        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(matches!(
            poll_once(head.as_mut()).await,
            Poll::Ready(Err(Error::Timeout))
        ));
        if let Ok(ms) = next {
            if ms > 201 {
                assert!(poll_once(later.as_mut()).await.is_pending());
                tokio::time::advance(Duration::from_millis(ms - 201)).await;
            }
            assert!(matches!(
                poll_once(later.as_mut()).await,
                Poll::Ready(Ok(_))
            ));
        }
        assert_eq!((queue.status().waiting, queue.status().active), (0, 0));
        owner.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn mixed_untimed_and_rate_only_queues_keep_their_dispatch_order() {
    // Expected grant times in milliseconds from the first waiter. A timeout
    // precedes release at the next rate interval in the last finite case.
    for (counter, ready, interval, finite, first_ms, second_ms) in [
        (true, true, 100, false, 25, 140),
        (true, true, 250, false, 25, 275),
        (true, false, 100, false, 100, 200),
        (true, false, 250, false, 250, 500),
        (false, true, 100, false, 0, 140),
        (false, true, 250, false, 0, 250),
        (false, false, 100, false, 100, 200),
        (false, false, 250, false, 250, 500),
        (false, true, 100, true, 0, 140),
        (false, true, 250, true, 0, 250),
        (false, false, 100, true, 100, 200),
        (false, false, 250, true, 201, 250),
    ] {
        let owner = Owner::new(
            Policy {
                counter: counter.then(|| 1.into()),
                rate: Some((1000u64 / interval).into()),
                max_time_ms: finite.then(|| 200.into()),
                max_size: Some(2.into()),
            },
            Limits::default(),
        )
        .unwrap();
        let queue = owner.handle();
        let mut holder = Some(queue.ask().await.unwrap());
        if ready {
            tokio::time::advance(Duration::from_millis(interval + 40)).await;
        }
        let mut first = Box::pin(queue.ask());
        let mut second = Box::pin(queue.ask());
        let mut previous = 0;
        for now in [0, 25, 60, 100, 140, 165, 200, 201, 250, 275, 500] {
            tokio::time::advance(Duration::from_millis(now - previous)).await;
            previous = now;
            if now == 25 {
                drop(holder.take());
            }
            if now <= first_ms {
                let result = poll_once(first.as_mut()).await;
                if now < first_ms {
                    assert!(result.is_pending());
                } else if first_ms == 201 {
                    assert!(matches!(
                        result,
                        std::task::Poll::Ready(Err(Error::Timeout))
                    ));
                } else {
                    assert!(matches!(result, std::task::Poll::Ready(Ok(_))));
                }
            }
            if (140..=second_ms).contains(&now) {
                let result = poll_once(second.as_mut()).await;
                if now < second_ms {
                    assert!(result.is_pending());
                } else {
                    assert!(matches!(result, std::task::Poll::Ready(Ok(_))));
                }
            }
        }
        assert_eq!((queue.status().waiting, queue.status().active), (0, 0));
        owner.shutdown().await;
    }
}

#[test]
fn static_rate_dispatch_consumes_at_most_one_hundred_jobs_per_fetch() {
    let owner = Owner::new(
        Policy {
            counter: None,
            rate: Some(500.into()),
            max_time_ms: None,
            max_size: None,
        },
        Limits::default(),
    )
    .unwrap();
    let mut state = owner.0.state.lock().unwrap();
    state.last_dispatch = Some(0);
    for _ in 0..105 {
        state.queue.push_back(Arc::new(Entry {
            state: AtomicU8::new(WAITING),
            since: 1,
        }));
    }
    assert!(state.pump(1_000_000, owner.0.limits));
    assert_eq!((state.active, state.queue.len()), (100, 5));
    assert_eq!(state.wake_at(), Some(1_002_000));
    assert!(!state.pump(1_001_999, owner.0.limits));
    assert!(state.pump(1_002_000, owner.0.limits));
    assert_eq!((state.active, state.queue.len()), (101, 4));
}

#[tokio::test(start_paused = true)]
async fn grant_that_fills_the_counter_arms_the_next_rate_check() {
    let owner = Owner::new(
        Policy {
            rate: Some(10.into()),
            max_time_ms: Some(200.into()),
            ..timed(3)
        },
        Limits::default(),
    )
    .unwrap();
    let queue = owner.handle();
    let held = queue.ask().await.unwrap();
    let mut first = Box::pin(queue.ask());
    assert!(poll_once(first.as_mut()).await.is_pending());
    tokio::time::advance(Duration::from_millis(25)).await;
    drop(held);
    tokio::time::advance(Duration::from_millis(115)).await;
    let mut second = Box::pin(queue.ask());
    let mut third = Box::pin(queue.ask());
    assert!(poll_once(second.as_mut()).await.is_pending());
    assert!(poll_once(third.as_mut()).await.is_pending());
    tokio::time::advance(Duration::from_millis(61)).await;
    assert!(matches!(first.await, Err(Error::Timeout)));
    drop(second.await.unwrap());
    tokio::time::advance(Duration::from_millis(99)).await;
    assert!(poll_once(third.as_mut()).await.is_pending());
    tokio::time::advance(Duration::from_millis(1)).await;
    assert!(matches!(
        poll_once(third.as_mut()).await,
        std::task::Poll::Ready(Ok(_))
    ));
    owner.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn overdue_rate_check_observes_the_counter_before_release() {
    use std::task::Poll;

    for ready in [false, true] {
        for (interval, release, grant) in [(100, 232, true), (100, 327, false), (250, 232, false)] {
            for poll_timer in [false, true] {
                let owner = Owner::new(
                    Policy {
                        rate: Some((1000u64 / interval).into()),
                        max_time_ms: Some(200.into()),
                        ..timed(3)
                    },
                    Limits::default(),
                )
                .unwrap();
                let queue = owner.handle();
                let held = queue.ask().await.unwrap();
                if ready {
                    tokio::time::advance(Duration::from_millis(interval + 40)).await;
                }
                let mut first = Box::pin(queue.ask());
                let mut second = Box::pin(queue.ask());
                let mut third = Box::pin(queue.ask());
                assert!(poll_once(first.as_mut()).await.is_pending());
                tokio::time::advance(Duration::from_millis(25)).await;
                drop(held);
                tokio::time::advance(Duration::from_millis(100)).await;
                assert!(poll_once(second.as_mut()).await.is_pending());
                tokio::time::advance(Duration::from_millis(35)).await;
                assert!(poll_once(third.as_mut()).await.is_pending());
                tokio::time::advance(Duration::from_millis(41)).await;
                assert!(matches!(first.await, Err(Error::Timeout)));
                // With cold credit the second grant can be delayed to 250.
                let mut now = if ready { 201 } else { 201.max(interval) };
                tokio::time::advance(Duration::from_millis(now - 201)).await;
                let Poll::Ready(Ok(next)) = poll_once(second.as_mut()).await else {
                    panic!("expected a second grant");
                };
                assert!(poll_once(third.as_mut()).await.is_pending());
                if poll_timer && release > 301 {
                    tokio::time::advance(Duration::from_millis(301 - now)).await;
                    now = 301;
                    assert!(poll_once(third.as_mut()).await.is_pending());
                }
                let release = if now == 250 { 281 } else { release };
                tokio::time::advance(Duration::from_millis(release - now)).await;
                drop(next);
                assert_eq!(queue.status().active, 0);
                let end = if grant { 301 } else { 361 };
                tokio::time::advance(Duration::from_millis(end - release - 1)).await;
                assert!(poll_once(third.as_mut()).await.is_pending());
                tokio::time::advance(Duration::from_millis(1)).await;
                match poll_once(third.as_mut()).await {
                    Poll::Ready(Ok(_)) => assert!(grant),
                    Poll::Ready(Err(Error::Timeout)) => assert!(!grant),
                    _ => panic!("unexpected third reply"),
                }
                assert_eq!((queue.status().waiting, queue.status().active), (0, 0));
                owner.shutdown().await;
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn due_grant_frees_a_waiting_slot_before_a_later_arrival() {
    use std::task::Poll;
    for finite in [false, true] {
        for native_size in [false, true] {
            let owner = Owner::new(
                Policy {
                    counter: None,
                    rate: Some(10.into()),
                    max_time_ms: finite.then(|| 200.into()),
                    max_size: native_size.then(|| 1.into()),
                },
                Limits {
                    waiting: 1,
                    active: 2,
                },
            )
            .unwrap();
            let queue = owner.handle();
            let held = queue.ask().await.unwrap();
            let mut first = Box::pin(queue.ask());
            assert!(poll_once(first.as_mut()).await.is_pending());
            tokio::time::advance(Duration::from_millis(25)).await;
            drop(held);
            // The first job was eligible at 100 ms. Its future has not run.
            tokio::time::advance(Duration::from_millis(115)).await;
            let mut second = Box::pin(queue.ask());
            assert!(poll_once(second.as_mut()).await.is_pending());
            assert_eq!((queue.status().waiting, queue.status().active), (1, 1));
            tokio::time::advance(Duration::from_millis(61)).await;
            let Poll::Ready(Ok(lease)) = poll_once(second.as_mut()).await else {
                panic!("expected the second grant at 200 ms");
            };
            assert_eq!(queue.status().active, 2);
            // The first grant survived its queue deadline. Cancellation
            // returns only that grant, even though it was never observed.
            drop(first);
            assert_eq!(queue.status().active, 1);
            drop(lease);
            owner.shutdown().await;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn late_release_respects_capacity_at_the_rate_check() {
    use std::task::Poll;
    for finite in [false, true] {
        for active in [1, 2] {
            let owner = Owner::new(
                Policy {
                    counter: Some(2.into()),
                    rate: Some(10.into()),
                    max_time_ms: finite.then(|| 200.into()),
                    max_size: Some(1.into()),
                },
                Limits { waiting: 1, active },
            )
            .unwrap();
            let queue = owner.handle();
            let held = queue.ask().await.unwrap();
            let mut first = Box::pin(queue.ask());
            assert!(poll_once(first.as_mut()).await.is_pending());
            tokio::time::advance(Duration::from_millis(230)).await;
            drop(held);
            // The local cap of one prevented a grant at 100 ms. With two
            // slots the earlier grant survives the later expiry check.
            let timeout = finite && active == 1;
            assert_eq!(queue.status().active, usize::from(!timeout));
            match poll_once(first.as_mut()).await {
                Poll::Ready(Err(Error::Timeout)) => assert!(timeout),
                Poll::Ready(Ok(_)) => assert!(!timeout),
                _ => panic!("unexpected wait after release"),
            }
            assert_eq!((queue.status().waiting, queue.status().active), (0, 0));
            owner.shutdown().await;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn cancelling_a_late_grant_returns_capacity_but_keeps_the_rate_charge() {
    for (cancel, next) in [(60, 100), (140, 200)] {
        let owner = Owner::new(
            Policy {
                counter: None,
                rate: Some(10.into()),
                max_time_ms: None,
                max_size: Some(2.into()),
            },
            Limits::default(),
        )
        .unwrap();
        let queue = owner.handle();
        drop(queue.ask().await.unwrap());
        let mut first = Box::pin(queue.ask());
        let mut second = Box::pin(queue.ask());
        assert!(poll_once(first.as_mut()).await.is_pending());
        assert!(poll_once(second.as_mut()).await.is_pending());
        tokio::time::advance(Duration::from_millis(cancel)).await;
        drop(first);
        assert_eq!((queue.status().waiting, queue.status().active), (1, 0));
        tokio::time::advance(Duration::from_millis(next - cancel - 1)).await;
        assert!(poll_once(second.as_mut()).await.is_pending());
        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(matches!(
            poll_once(second.as_mut()).await,
            std::task::Poll::Ready(Ok(_))
        ));
        owner.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn late_poll_preserves_the_first_grant_and_skips_idle_intervals() {
    use std::task::Poll;
    for finite in [false, true] {
        let owner = Owner::new(
            Policy {
                rate: Some(10.into()),
                max_time_ms: finite.then(|| 200.into()),
                ..timed(2)
            },
            Limits::default(),
        )
        .unwrap();
        let queue = owner.handle();
        drop(queue.ask().await.unwrap());
        let mut first = Box::pin(queue.ask());
        let mut second = Box::pin(queue.ask());
        assert!(poll_once(first.as_mut()).await.is_pending());
        assert!(poll_once(second.as_mut()).await.is_pending());
        tokio::time::advance(Duration::from_secs(86_400)).await;
        let Poll::Ready(Ok(grant)) = poll_once(first.as_mut()).await else {
            panic!("the grant at 100 ms must survive a late poll");
        };
        assert_eq!(
            (queue.status().active, queue.status().waiting),
            (1, usize::from(!finite))
        );
        drop(grant);
        match poll_once(second.as_mut()).await {
            Poll::Ready(Err(Error::Timeout)) => assert!(finite),
            Poll::Ready(Ok(_)) => assert!(!finite),
            _ => panic!("unexpected wait after a full interval"),
        }
        owner.shutdown().await;
    }
}
