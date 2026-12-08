use super::*;
use crate::sampler::engine::Status;
use std::{
    future::Future,
    sync::{Mutex, atomic::AtomicBool},
    task::Poll,
};
use tokio::sync::watch;

#[test]
fn earlier_report_precedes_later_tick_after_control_and_timer_both_become_ready() {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap()
        .block_on(async {
            let (stop, _) = watch::channel(false);
            let shared = Arc::new(Shared {
                closed: AtomicBool::new(false),
                stop,
                status: Mutex::new(Status::<u64, (), u64>::default()),
                subscriptions: Arc::new(crate::sampler::subscription::Registry::new(2)),
            });
            let (events, mut receiver) = mpsc::channel(2);
            let (reports, requests) = mpsc::channel(2);
            let start = Instant::now();
            let mut ticker = Box::pin(tick(
                shared.clone(),
                events.clone(),
                start + Duration::from_millis(20),
                Duration::from_millis(20),
                requests,
            ));
            // Let the ticker first wait with an empty control channel. The new
            // earlier deadline and old periodic timer will both be ready at
            // its next poll; ready control must force deadline recomputation.
            let first = std::future::poll_fn(|cx| Poll::Ready(ticker.as_mut().poll(cx))).await;
            assert!(first.is_pending());
            schedule(&events, &reports, Duration::from_millis(10)).unwrap();
            assert_eq!(events.capacity(), 1);
            tokio::time::advance(Duration::from_millis(25)).await;
            let task = tokio::spawn(ticker);
            for _ in 0..16 {
                if receiver.len() == 2 {
                    break;
                }
                tokio::task::yield_now().await;
            }
            assert_eq!(receiver.len(), 2);
            assert!(matches!(receiver.try_recv(), Ok(Event::Report)));
            assert!(matches!(receiver.try_recv(), Ok(Event::Sample)));
            assert_eq!(events.capacity(), 2);
            shared.close();
            task.await.unwrap().unwrap();
            assert!(receiver.try_recv().is_err());
        });
}

#[test]
fn disappearing_report_owner_closes_admission_and_drops_delayed_permits() {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap()
        .block_on(async {
            let (stop, _) = watch::channel(false);
            let shared = Arc::new(Shared {
                closed: AtomicBool::new(false),
                stop,
                status: Mutex::new(Status::<u64, (), u64>::default()),
                subscriptions: Arc::new(crate::sampler::subscription::Registry::new(2)),
            });
            let (events, _receiver) = mpsc::channel(2);
            let (reports, requests) = mpsc::channel(2);
            schedule(&events, &reports, Duration::from_secs(1)).unwrap();
            schedule(&events, &reports, Duration::from_secs(2)).unwrap();
            assert_eq!(events.capacity(), 0);
            assert_eq!(
                schedule(&events, &reports, Duration::from_secs(3)),
                Err(Error::Capacity)
            );
            drop(reports);
            let result = tick(
                shared.clone(),
                events.clone(),
                Instant::now() + Duration::from_secs(30),
                Duration::from_secs(30),
                requests,
            )
            .await;
            assert_eq!(result, Err(Error::Driver));
            assert!(shared.closed.load(Ordering::Acquire));
            assert_eq!(shared.status.lock().unwrap().failure, Some(Error::Driver));
            assert_eq!(events.capacity(), 2);
        });
}
