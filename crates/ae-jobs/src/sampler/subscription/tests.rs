use super::*;
use crate::{
    Limits, Policy, feedback,
    sampler::{self, Timing, cpu, group},
    scalar::{Bounds, Indicator, Thresholds},
};
use num_bigint::BigInt;
use std::{future::Future, pin::Pin, task::Poll, time::Duration};

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap()
}
fn gate() -> feedback::Owner {
    feedback::Owner::with_indicators(
        Policy {
            counter: Some(5.into()),
            rate: None,
            max_size: Some(8.into()),
            max_time_ms: None,
        },
        Limits {
            active: 8,
            waiting: 8,
        },
        feedback::IndicatorSettings {
            counter_modifiers: vec![
                (Indicator::Cpu, 20.into()),
                (Indicator::Binary(sampler::KEY.to_vec()), 20.into()),
            ],
            ..Default::default()
        },
    )
    .unwrap()
}
fn settings(capacity: usize) -> sampler::Settings {
    sampler::Settings::native_fallback(Bounds::default(), capacity).unwrap()
}
fn pool() -> Result<sampler::Size, sampler::SampleError> {
    Ok(sampler::Size {
        not_visited: Some(1000),
        visited: None,
    })
}
async fn until(mut ready: impl FnMut() -> bool) {
    // Only used with paused, current-thread runtimes and finite ready work.
    for _ in 0..128 {
        if ready() {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("finite subscription barrier");
}
async fn once<F: Future>(mut future: Pin<&mut F>) -> Poll<F::Output> {
    std::future::poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx))).await
}
async fn report(handle: &sampler::Handle) {
    let n = handle.status().reports;
    handle.trigger().unwrap();
    until(|| handle.status().reports == n + 1).await;
}

#[test]
fn grouped_notifications_follow_committed_feedback_and_skip_redundant_updates() {
    runtime().block_on(async {
        let gate = gate();
        let gh = gate.handle();
        let bounds = Bounds::default();
        let owner = group::Owner::with_timing(
            pool,
            gh.clone(),
            group::Settings {
                mempool_thresholds: Thresholds::new(vec![(1.into(), 1.into())], bounds).unwrap(),
                cpu_levels: Some(
                    cpu::Levels::new(vec![(cpu::Number::Integer(80.into()), 1.into())], bounds)
                        .unwrap(),
                ),
                bounds,
                pending_events: 8,
            },
            Some(Box::new(|| {
                Ok(Box::new(|| {
                    Ok(cpu::Reading::PerCpu(vec![cpu::Number::Integer(90.into())]))
                }))
            })),
            Timing::new(10_000, 40).unwrap(),
        )
        .unwrap();
        let h = owner.handle();
        let mut subscription = h.subscribe().unwrap();
        assert_eq!(subscription.try_recv().unwrap(), None);
        h.trigger().unwrap();
        h.trigger().unwrap();
        until(|| h.status().samples == 2).await;
        assert_eq!(h.status().reports, 0);
        assert_eq!(subscription.try_recv().unwrap(), None);
        tokio::time::advance(Duration::from_millis(41)).await;
        until(|| h.status().redundant_reports == 1).await;
        let received = subscription.try_recv().unwrap().unwrap();
        assert_eq!(
            *received,
            vec![
                (Indicator::Cpu, 1.into()),
                (Indicator::Binary(sampler::KEY.to_vec()), 1.into())
            ]
        );
        assert_eq!(*received, h.status().report);
        assert_eq!(h.status().reports, 1);
        assert_eq!(subscription.try_recv().unwrap(), None);
        // Native two independently rounded20% terms reduce preset5 to3.
        // This checks the real gate after receiving the publication.
        let mut leases = Vec::new();
        for _ in 0..3 {
            let mut ask = Box::pin(gh.ask());
            let Poll::Ready(Ok(lease)) = once(ask.as_mut()).await else {
                panic!("three committed grants")
            };
            leases.push(lease);
        }
        let mut fourth = Box::pin(gh.ask());
        assert!(once(fourth.as_mut()).await.is_pending());
        drop(fourth);
        drop(leases);
        owner.finish().await.unwrap();
        assert_eq!(subscription.recv().await, Err(Error::Closed));
        assert!(h.status().joined);
        assert!(!gh.status().closed);
        gate.finish().await.unwrap();
    });
}

#[test]
fn scalar_subscriptions_have_no_replay_and_retain_repeated_committed_levels() {
    let fixture: serde_json::Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_sampler_timing.json"
    ))
    .unwrap();
    let native = fixture
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["id"] == "default_start")
        .unwrap();
    let expected: BigInt =
        native["semantic"]["observed"]["reports"][0]["list"][0]["tuple"][1]["integer"]
            .as_str()
            .unwrap()
            .parse()
            .unwrap();
    runtime().block_on(async {
        let gate = gate();
        let owner = sampler::Owner::new(pool, gate.handle(), settings(8)).unwrap();
        let h = owner.handle();
        report(&h).await;
        let mut sub = h.subscribe().unwrap();
        assert_eq!(sub.try_recv().unwrap(), None); // no replay of report1
        report(&h).await;
        report(&h).await;
        assert_eq!(*sub.try_recv().unwrap().unwrap(), expected);
        assert_eq!(*sub.try_recv().unwrap().unwrap(), expected);
        assert_eq!(sub.try_recv().unwrap(), None);
        report(&h).await;
        owner.finish().await.unwrap();
        // Closing retains a report already committed to this receiver.
        assert_eq!(*sub.recv().await.unwrap(), expected);
        assert_eq!(sub.recv().await, Err(Error::Closed));

        let cpu_owner = cpu::Owner::new(
            || Ok(cpu::Reading::PerCpu(vec![cpu::Number::Integer(90.into())])),
            gate.handle(),
            cpu::Settings::native_fallback(Bounds::default(), 8).unwrap(),
        )
        .unwrap();
        let ch = cpu_owner.handle();
        let mut cpu_sub = ch.subscribe().unwrap();
        assert_eq!(cpu_sub.try_recv().unwrap(), None);
        ch.trigger().unwrap();
        until(|| ch.status().reports == 1).await;
        assert_eq!(*cpu_sub.try_recv().unwrap().unwrap(), ch.status().level);
        cpu_owner.finish().await.unwrap();
        assert_eq!(cpu_sub.recv().await, Err(Error::Closed));
        gate.finish().await.unwrap();
    });
}

#[test]
fn shared_delivery_capacity_preserves_prefix_and_does_not_close_feedback() {
    runtime().block_on(async {
        let gate = gate();
        let owner = sampler::Owner::new(pool, gate.handle(), settings(2)).unwrap();
        let h = owner.handle();
        let mut a = h.subscribe().unwrap();
        let mut b = h.subscribe().unwrap();
        assert!(matches!(h.subscribe(), Err(Error::Capacity)));
        report(&h).await;
        report(&h).await; // delivery allowance full, both consumers terminate
        assert_eq!(h.status().reports, 2);
        assert!(!h.status().closed);
        assert!(matches!(h.subscribe(), Err(Error::Capacity))); // retained prefix owns slots
        assert_eq!(*a.try_recv().unwrap().unwrap(), BigInt::from(1));
        assert_eq!(*b.try_recv().unwrap().unwrap(), BigInt::from(1));
        assert_eq!(a.try_recv(), Err(Error::Capacity));
        assert_eq!(b.try_recv(), Err(Error::Capacity));
        let mut next = h.subscribe().unwrap();
        report(&h).await;
        assert_eq!(*next.try_recv().unwrap().unwrap(), BigInt::from(1));
        assert!(!gate.handle().status().closed);
        owner.finish().await.unwrap();
        assert_eq!(next.recv().await, Err(Error::Closed));
        gate.finish().await.unwrap();
    });
}

#[test]
fn unsubscribe_drop_and_cancelled_receive_keep_exact_delivery_custody() {
    runtime().block_on(async {
        let gate = gate();
        let owner = sampler::Owner::new(pool, gate.handle(), settings(2)).unwrap();
        let h = owner.handle();
        let mut old = h.subscribe().unwrap();
        let mut receive = Box::pin(old.recv());
        assert!(once(receive.as_mut()).await.is_pending());
        drop(receive);
        report(&h).await;
        old.end_subscription();
        old.end_subscription();
        let mut current = h.subscribe().unwrap();
        assert_eq!(current.try_recv().unwrap(), None);
        report(&h).await;
        assert_eq!(*old.try_recv().unwrap().unwrap(), BigInt::from(1));
        assert_eq!(old.try_recv(), Err(Error::Closed));
        // A stale consumer's repeated end cannot remove the replacement.
        old.end_subscription();
        assert_eq!(*current.try_recv().unwrap().unwrap(), BigInt::from(1));
        let discarded = h.subscribe().unwrap();
        report(&h).await;
        drop(discarded); // releases its unread record and registration
        let mut replacement = h.subscribe().unwrap();
        assert_eq!(replacement.try_recv().unwrap(), None);
        assert_eq!(*current.try_recv().unwrap().unwrap(), BigInt::from(1));
        report(&h).await;
        assert_eq!(*replacement.try_recv().unwrap().unwrap(), BigInt::from(1));
        assert_eq!(*current.try_recv().unwrap().unwrap(), BigInt::from(1));
        owner.finish().await.unwrap();
        assert_eq!(current.recv().await, Err(Error::Closed));
        assert_eq!(replacement.recv().await, Err(Error::Closed));
        gate.finish().await.unwrap();
    });
}

#[test]
fn failed_feedback_update_never_produces_a_subscription_notification() {
    runtime().block_on(async {
        let gate = gate();
        let owner = sampler::Owner::new(pool, gate.handle(), settings(2)).unwrap();
        let h = owner.handle();
        let mut sub = h.subscribe().unwrap();
        gate.close();
        h.trigger().unwrap();
        until(|| h.status().closed).await;
        assert_eq!(h.status().samples, 1);
        assert_eq!(h.status().reports, 0);
        assert_eq!(sub.recv().await, Err(Error::Closed));
        let expected = Error::Feedback(feedback::Error::Queue(crate::Error::Closed));
        assert_eq!(h.status().failure, Some(expected));
        assert_eq!(owner.finish().await, Err(expected));
        assert!(h.status().joined);
        gate.finish().await.unwrap();
    });
}

#[test]
fn closure_wakes_subscribers_while_cancelled_finish_retains_held_callback_join() {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_time()
        .build()
        .unwrap()
        .block_on(async {
            let gate = gate();
            let gh = gate.handle();
            let lease = gh.ask().await.unwrap();
            let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
            let mut entered = Some(entered_tx);
            let (release_tx, release_rx) = std::sync::mpsc::sync_channel(1);
            let owner = sampler::Owner::with_timing(
                move || {
                    entered.take().expect("one callback").send(()).unwrap();
                    release_rx.recv_timeout(Duration::from_secs(5)).unwrap();
                    pool()
                },
                gh.clone(),
                settings(2),
                Timing::new(60_000, 0).unwrap(),
            )
            .unwrap();
            let h = owner.handle();
            let mut sub = h.subscribe().unwrap();
            h.trigger().unwrap();
            tokio::time::timeout(Duration::from_secs(5), entered_rx)
                .await
                .unwrap()
                .unwrap();
            let mut finish = Box::pin(owner.finish());
            assert!(once(finish.as_mut()).await.is_pending());
            drop(finish);
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(5), sub.recv())
                    .await
                    .unwrap(),
                Err(Error::Closed)
            );
            assert!(matches!(h.subscribe(), Err(Error::Closed)));
            assert!(h.status().closed);
            assert!(!h.status().joined);
            release_tx.send(()).unwrap();
            tokio::time::timeout(Duration::from_secs(5), owner.finish())
                .await
                .unwrap()
                .unwrap();
            assert!(h.status().joined);
            assert_eq!(h.status().reports, 0);
            assert_eq!(gh.status().active, 1);
            assert!(!gh.status().closed);
            drop(lease);
            gate.finish().await.unwrap();
        });
}
