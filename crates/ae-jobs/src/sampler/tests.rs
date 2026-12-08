use super::*;
use crate::{Limits, Policy};
use std::{collections::VecDeque, future::Future, pin::Pin, task::Poll};

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap()
}
fn gate() -> feedback::Owner {
    feedback::Owner::new(
        Policy {
            counter: Some(5.into()),
            rate: None,
            max_size: Some(16.into()),
            max_time_ms: None,
        },
        Limits {
            active: 16,
            waiting: 16,
        },
        feedback::Settings {
            counter_modifiers: vec![(KEY.to_vec(), 15.into())],
            ..Default::default()
        },
    )
    .unwrap()
}
fn settings(capacity: usize) -> Settings {
    Settings::native_fallback(Bounds::default(), capacity).unwrap()
}
fn size(n: usize) -> Result<Size, SampleError> {
    Ok(Size {
        not_visited: Some(n),
        visited: None,
    })
}
fn source(values: Vec<Result<Size, SampleError>>) -> (impl Source, Arc<Mutex<usize>>) {
    let mut values = VecDeque::from(values);
    let calls = Arc::new(Mutex::new(0usize));
    let seen = calls.clone();
    (
        move || {
            *seen.lock().unwrap() += 1;
            values.pop_front().expect("bounded source script")
        },
        calls,
    )
}
async fn until(handle: &Handle, ready: impl Fn(&Status) -> bool) {
    for _ in 0..128 {
        if ready(&handle.status()) {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("sampler barrier: {:?}", handle.status());
}
async fn once<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
    let mut future = future;
    std::future::poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx))).await
}
async fn trigger_report(handle: &Handle) {
    let before = handle.status().reports;
    handle.trigger().unwrap();
    until(handle, |s| s.reports == before + 1).await;
}

#[test]
fn first_periodic_sample_is_delayed_and_reports_to_the_owned_feedback_gate() {
    runtime().block_on(async {
        let gate = gate();
        let (pool, calls) = source(vec![Ok(Size {
            not_visited: Some(500),
            visited: Some(500),
        })]);
        let owner = Owner::new(pool, gate.handle(), settings(8)).unwrap();
        let handle = owner.handle();
        tokio::time::advance(Duration::from_millis(9_999)).await;
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        assert_eq!(handle.status().samples, 0);
        assert_eq!(*calls.lock().unwrap(), 0);
        tokio::time::advance(Duration::from_millis(3)).await;
        until(&handle, |s| s.reports == 1).await;
        let status = handle.status();
        assert_eq!(
            (status.samples, status.successful, status.history_len),
            (1, 1, 1)
        );
        assert_eq!(status.latest, Some(1_000.into()));
        assert_eq!(status.level, 1.into());
        assert!(!status.modified);
        // Native preset5 minus separately rounded15% is4. This exercises the
        // actual feedback handle, not a fake sink that only records a level.
        let gate_handle = gate.handle();
        let mut leases = Vec::new();
        for _ in 0..4 {
            let mut ask = Box::pin(gate_handle.ask());
            let Poll::Ready(Ok(lease)) = once(ask.as_mut()).await else {
                panic!("four grants");
            };
            leases.push(lease);
        }
        let mut fifth = Box::pin(gate_handle.ask());
        assert!(once(fifth.as_mut()).await.is_pending());
        assert_eq!(
            (gate_handle.status().active, gate_handle.status().waiting),
            (4, 1)
        );
        drop(fifth);
        drop(leases);
        owner.finish().await.unwrap();
        assert!(handle.status().joined);
        assert!(!gate_handle.status().closed);
        gate.finish().await.unwrap();
    });
}

#[test]
fn failed_samples_preserve_history_but_missing_tables_record_zero() {
    runtime().block_on(async {
        let gate = gate();
        let mut values = vec![size(2_500), Err(SampleError::Read), Ok(Size::default())];
        values.extend((1..=10).map(|n| size(n * 1000)));
        values.push(size(500));
        let (pool, calls) = source(values);
        let owner = Owner::new(pool, gate.handle(), settings(8)).unwrap();
        let handle = owner.handle();
        trigger_report(&handle).await;
        assert_eq!(handle.status().latest, Some(2_500.into()));
        assert_eq!(handle.status().level, 2.into());
        trigger_report(&handle).await;
        let failed = handle.status();
        assert_eq!(
            (
                failed.samples,
                failed.successful,
                failed.sample_errors,
                failed.reports
            ),
            (2, 1, 1, 2)
        );
        assert_eq!(failed.history_len, 1);
        assert_eq!(failed.latest, Some(2_500.into()));
        assert_eq!(failed.level, 2.into());
        assert_eq!(failed.last_sample_error, Some(SampleError::Read));
        trigger_report(&handle).await;
        let missing = handle.status();
        assert_eq!(missing.latest, Some(0.into()));
        assert_eq!(missing.level, 0.into());
        assert_eq!(missing.history_len, 2);
        assert_eq!(missing.last_sample_error, None);
        for _ in 0..11 {
            trigger_report(&handle).await;
        }
        let last = handle.status();
        assert_eq!(
            (
                last.samples,
                last.successful,
                last.reports,
                last.history_len
            ),
            (14, 13, 14, 10)
        );
        assert_eq!(last.latest, Some(500.into()));
        assert_eq!(last.level, 0.into());
        assert_eq!(*calls.lock().unwrap(), 14);
        owner.finish().await.unwrap();
        gate.finish().await.unwrap();
    });
}

#[test]
fn admitted_samples_and_later_reports_keep_native_modified_flag_separate() {
    runtime().block_on(async {
        let gate = gate();
        let (pool, calls) = source(vec![size(1_000), size(2_000)]);
        let owner = Owner::new(pool, gate.handle(), settings(4)).unwrap();
        let handle = owner.handle();
        // On this current-thread runtime neither task has run yet. Both Sample
        // messages precede the Report messages they will enqueue.
        handle.trigger().unwrap();
        handle.trigger().unwrap();
        assert_eq!(handle.status().samples, 0);
        until(&handle, |s| s.redundant_reports == 1).await;
        let status = handle.status();
        assert_eq!(
            (
                status.samples,
                status.successful,
                status.reports,
                status.redundant_reports
            ),
            (2, 2, 1, 1)
        );
        assert_eq!(status.history_len, 2);
        assert_eq!(status.latest, Some(2_000.into()));
        assert_eq!(status.level, 2.into());
        assert!(!status.modified);
        assert_eq!(*calls.lock().unwrap(), 2);
        owner.finish().await.unwrap();
        gate.finish().await.unwrap();
    });
}

#[test]
fn fixed_deadlines_retain_due_samples_without_completion_relative_drift() {
    runtime().block_on(async {
        let gate = gate();
        let (pool, calls) = source(vec![size(1), size(2), size(3), size(4)]);
        let owner = Owner::new(pool, gate.handle(), settings(16)).unwrap();
        let handle = owner.handle();
        tokio::time::advance(Duration::from_millis(35_002)).await;
        until(&handle, |s| s.samples == 3 && !s.modified).await;
        assert_eq!(*calls.lock().unwrap(), 3);
        assert_eq!(handle.status().latest, Some(3.into()));
        tokio::time::advance(Duration::from_secs(4)).await;
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        assert_eq!(handle.status().samples, 3);
        tokio::time::advance(Duration::from_secs(1)).await;
        until(&handle, |s| s.samples == 4 && !s.modified).await;
        assert_eq!(*calls.lock().unwrap(), 4);
        assert_eq!(handle.status().history_len, 4);
        owner.finish().await.unwrap();
        gate.finish().await.unwrap();
    });
}

#[test]
fn bounded_self_report_refusal_closes_and_joins_without_waiting_for_mailbox_space() {
    runtime().block_on(async {
        let gate = gate();
        let holder: Arc<Mutex<Option<Handle>>> = Arc::new(Mutex::new(None));
        let inside = holder.clone();
        let pool = move || {
            let handle = inside.lock().unwrap().as_ref().unwrap().clone();
            // One ordinary trigger fills the slot vacated by the current Sample.
            // The worker must refuse its Report without awaiting its own queue.
            handle.trigger().unwrap();
            size(1_000)
        };
        let owner = Owner::new(pool, gate.handle(), settings(1)).unwrap();
        let handle = owner.handle();
        *holder.lock().unwrap() = Some(handle.clone());
        handle.trigger().unwrap();
        assert_eq!(handle.trigger(), Err(Error::Capacity));
        until(&handle, |s| s.closed).await;
        assert_eq!(owner.finish().await, Err(Error::Capacity));
        let status = handle.status();
        assert_eq!(
            (status.samples, status.successful, status.reports),
            (1, 1, 0)
        );
        assert_eq!(status.failure, Some(Error::Capacity));
        assert!(status.joined);
        assert_eq!(handle.trigger(), Err(Error::Closed));
        assert!(!gate.handle().status().closed);
        gate.finish().await.unwrap();
    });
}

#[test]
fn report_failure_is_distinct_from_sample_failure_and_both_tasks_are_joined() {
    runtime().block_on(async {
        let gate = gate();
        gate.finish().await.unwrap();
        let (pool, calls) = source(vec![size(1_000)]);
        let owner = Owner::new(pool, gate.handle(), settings(4)).unwrap();
        let handle = owner.handle();
        handle.trigger().unwrap();
        until(&handle, |s| s.closed).await;
        let expected = Error::Feedback(feedback::Error::Queue(crate::Error::Closed));
        assert_eq!(owner.finish().await, Err(expected));
        assert_eq!(owner.finish().await, Err(expected));
        let status = handle.status();
        assert_eq!(
            (
                status.samples,
                status.successful,
                status.sample_errors,
                status.reports
            ),
            (1, 1, 0, 0)
        );
        assert_eq!(status.latest, Some(1_000.into()));
        assert_eq!(status.failure, Some(expected));
        assert!(status.joined);
        assert_eq!(*calls.lock().unwrap(), 1);
    });
}

#[test]
fn cancelled_finish_retains_join_handles_and_does_not_close_caller_gate() {
    runtime().block_on(async {
        let gate = gate();
        let gate_handle = gate.handle();
        let lease = gate_handle.ask().await.unwrap();
        let (pool, calls) = source(vec![]);
        let owner = Owner::new(pool, gate_handle.clone(), settings(4)).unwrap();
        let handle = owner.handle();
        let mut finish = Box::pin(owner.finish());
        assert!(once(finish.as_mut()).await.is_pending());
        drop(finish);
        owner.finish().await.unwrap();
        owner.finish().await.unwrap();
        assert!(handle.status().closed && handle.status().joined);
        assert_eq!(handle.trigger(), Err(Error::Closed));
        assert_eq!(*calls.lock().unwrap(), 0);
        assert!(!gate_handle.status().closed);
        assert_eq!(gate_handle.status().active, 1);
        tokio::time::advance(Duration::from_secs(20)).await;
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        assert_eq!(*calls.lock().unwrap(), 0);
        drop(lease);
        gate.finish().await.unwrap();
    });
}
