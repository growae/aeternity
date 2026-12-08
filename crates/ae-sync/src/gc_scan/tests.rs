use super::*;
use crate::{blocking, test_support::within};

#[tokio::test]
async fn raw_gc_scan_admission_cancellation_refusal_and_lease_custody() {
    assert_eq!(Config::default().policy.counter, Some(1.into()));
    assert_eq!(Config::default().policy.rate, Some(50.into()));
    assert_eq!(Config::default().policy.max_size, None);
    assert_eq!(Config::default().policy.max_time_ms, None);
    let owner = jobs::Owner::new(
        jobs::Policy {
            counter: Some(1.into()),
            rate: None,
            max_size: Some(1.into()),
            max_time_ms: None,
        },
        Default::default(),
    )
    .unwrap();
    let queue = owner.handle();
    let held = queue.ask().await.unwrap();
    let pool = blocking::Pool::named("ae-gc-admission-test", 2, 4, 1024).unwrap();
    let first = admission(queue.clone());
    let a = first.clone();
    let waiting = pool.submit(128, move |_| a.acquire()).unwrap();
    within(async {
        while queue.status().waiting != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    let second = admission(queue.clone());
    let b = second.clone();
    let refused = pool.submit(128, move |_| b.acquire()).unwrap();
    let error = within(refused).await.unwrap();
    assert!(
        matches!(error,Err(ae_chain::repository::Error::Backend(ref message)) if message=="gc_scan admission: Rejected")
    );
    first.cancel();
    assert!(within(waiting).await.unwrap().unwrap().is_none());
    assert_eq!(
        queue.status(),
        jobs::Status {
            active: 1,
            waiting: 0,
            closed: false
        }
    );
    drop(held);
    let b = second.clone();
    let accepted = pool.submit(128, move |_| b.acquire()).unwrap();
    let permit = within(accepted).await.unwrap().unwrap().unwrap();
    assert_eq!(queue.status().active, 1);
    second.cancel();
    assert_eq!(
        queue.status().active,
        1,
        "wait cancellation cannot release accepted work"
    );
    owner.close();
    assert_eq!(queue.status().active, 1);
    drop(permit);
    owner.finish().await;
    assert_eq!(
        queue.status(),
        jobs::Status {
            active: 0,
            waiting: 0,
            closed: true
        }
    );
    pool.stop();
    pool.join().await;
}
