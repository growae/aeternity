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
