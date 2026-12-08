use super::*;
use crate::tx_pool_push::{Owner, Regulator};
use std::time::Duration;
async fn within<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(10), future)
        .await
        .expect("bounded vote callback receipt")
}
fn queue() -> jobs::Owner {
    jobs::Owner::new(
        jobs::Policy {
            counter: Some(1.into()),
            rate: None,
            max_size: Some(1.into()),
            max_time_ms: None,
        },
        Default::default(),
    )
    .unwrap()
}
// Controlled completion futures verify lease/credit/timer ownership. They do
// not claim a native timer execution or durable vote storage (the Hub is volatile).
#[tokio::test]
async fn vote_deadline_excludes_preflight_and_retains_exact_receipt_credits() {
    for drop_observer in [false, true] {
        let jobs = blocking::Pool::new(1, 1, 128).unwrap();
        let queue = queue();
        let handle = queue.handle();
        let owner = Owner::new(Regulator::new(handle.clone()));
        let lease = handle.ask().await.unwrap();
        let (deliver, task_ready) = oneshot::channel();
        let pending = jobs
            .reserve(128)
            .unwrap()
            .deferred(move |task| {
                let _ = deliver.send(task);
            })
            .unwrap();
        let task = within(task_ready).await.unwrap();
        // Real bounded blocking work is ready before pausing Tokio's clock.
        tokio::time::pause();
        let (timed_out, timeout) = oneshot::channel();
        let (cancelled, _) = watch::channel(false);
        let mut observer = Some(Ticket {
            pending,
            timeout: Some(timeout),
            cancel: cancelled,
        });
        // A controlled caller-side preparation lasts six seconds. No accepted
        // mailbox call exists yet, so no five-second callback timer is running.
        tokio::time::advance(Duration::from_secs(6)).await;
        assert!(
            std::future::poll_fn(|cx| Poll::Ready(Pin::new(observer.as_mut().unwrap()).poll(cx)))
                .await
                .is_pending()
        );
        assert_eq!(handle.status().active, 1);
        let (reply, receipt) = oneshot::channel();
        let (entered, started) = oneshot::channel();
        let submitted = Instant::now();
        let completion = tokio::spawn(drain(
            task,
            async move {
                let _ = entered.send(());
                receipt.await.unwrap();
                Err(votes::Fault::Stopped.into())
            },
            lease,
            submitted,
            timed_out,
            None,
        ));
        within(started).await.unwrap();
        tokio::time::advance(Duration::from_millis(4999)).await;
        assert!(
            std::future::poll_fn(|cx| Poll::Ready(Pin::new(observer.as_mut().unwrap()).poll(cx)))
                .await
                .is_pending()
        );
        assert_eq!(handle.status().active, 1);
        if drop_observer {
            drop(observer.take());
        }
        // One millisecond timer-wheel rounding allowance, no earlier release.
        tokio::time::advance(Duration::from_millis(2)).await;
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while handle.status().active != 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "callback timeout owner did not run"
            );
            tokio::task::yield_now().await;
        }
        assert!(Instant::now().duration_since(submitted) <= Duration::from_millis(5001));
        if let Some(observer) = observer.take() {
            assert!(matches!(within(observer).await, Err(Error::TimedOut)));
        }
        assert!(matches!(jobs.reserve(1), Err(blocking::Error::Busy)));
        let mut drain = std::pin::pin!(jobs.drain());
        assert!(
            std::future::poll_fn(|cx| Poll::Ready(drain.as_mut().poll(cx)))
                .await
                .is_pending()
        );
        let mut finish = std::pin::pin!(owner.finish(&jobs));
        assert!(
            std::future::poll_fn(|cx| Poll::Ready(finish.as_mut().poll(cx)))
                .await
                .is_pending()
        );
        assert!(!handle.status().closed);
        reply.send(()).unwrap();
        within(drain).await;
        within(finish).await;
        completion.await.unwrap();
        tokio::time::resume();
        drop(jobs.reserve(128).unwrap());
        jobs.stop();
        jobs.join().await;
        queue.finish().await;
    }
}

#[tokio::test]
async fn vote_final_nonwaiting_receipt_recheck_wins_expiry_without_losing_credits() {
    for pending_once in [false, true] {
        let jobs = blocking::Pool::new(1, 1, 128).unwrap();
        let queue = queue();
        let handle = queue.handle();
        let owner = Owner::new(Regulator::new(handle.clone()));
        let lease = handle.ask().await.unwrap();
        let (deliver, ready) = oneshot::channel();
        let pending = jobs
            .reserve(128)
            .unwrap()
            .deferred(move |task| {
                let _ = deliver.send(task);
            })
            .unwrap();
        let task = within(ready).await.unwrap();
        tokio::time::pause();
        let (timed_out, timeout) = oneshot::channel();
        let (cancelled, _) = watch::channel(false);
        let observer = Ticket {
            pending,
            timeout: Some(timeout),
            cancel: cancelled,
        };
        let submitted = Instant::now();
        tokio::time::advance(CALLBACK_TIMEOUT + Duration::from_millis(1)).await;
        let polls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let observed = polls.clone();
        let completion = tokio::spawn(drain(
            task,
            std::future::poll_fn(move |_| {
                let prior = observed.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if pending_once && prior == 0 {
                    // Timer is already expired. Readiness arrives between its
                    // first receipt poll and the mandatory final ready recheck.
                    Poll::Pending
                } else {
                    Poll::Ready(Err(votes::Fault::Stopped.into()))
                }
            }),
            lease,
            submitted,
            timed_out,
            None,
        ));
        within(jobs.drain()).await;
        assert_eq!(
            polls.load(std::sync::atomic::Ordering::SeqCst),
            if pending_once { 2 } else { 1 }
        );
        assert_eq!(handle.status().active, 0);
        assert!(matches!(jobs.reserve(1), Err(blocking::Error::Busy)));
        assert!(matches!(
            within(observer).await,
            Err(Error::Vote(votes::Error::Worker(votes::Fault::Stopped)))
        ));
        drop(jobs.reserve(128).unwrap());
        within(owner.finish(&jobs)).await;
        completion.await.unwrap();
        tokio::time::resume();
        jobs.stop();
        jobs.join().await;
        queue.finish().await;
    }
}
