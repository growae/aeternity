use super::*;
use std::{
    future::{Future, poll_fn},
    task::Poll,
};

async fn once<T>(future: std::pin::Pin<&mut impl Future<Output = T>>) -> Poll<T> {
    let mut future = future;
    poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx))).await
}

#[tokio::test(start_paused = true)]
async fn queued_ping_deadline_begins_at_grant_and_ready_completion_wins() {
    let (grant, started) = oneshot::channel();
    let (send, reply) = oneshot::channel();
    let mut pending = Box::pin(wait(started, reply));
    assert!(once(pending.as_mut()).await.is_pending());
    tokio::time::advance(Duration::from_secs(61)).await;
    assert!(once(pending.as_mut()).await.is_pending());
    let deadline = Instant::now() + Duration::from_secs(60);
    grant.send(deadline).unwrap();
    assert!(once(pending.as_mut()).await.is_pending());
    tokio::time::advance(Duration::from_secs(59)).await;
    assert!(once(pending.as_mut()).await.is_pending());
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(
        send.send(PingResult {
            success: Some(true),
            processed: None
        })
        .is_ok()
    );
    assert_eq!(pending.await.unwrap().success, Some(true));

    let (grant, started) = oneshot::channel();
    let (_send, reply) = oneshot::channel();
    let deadline = Instant::now() + Duration::from_secs(60);
    grant.send(deadline).unwrap();
    let mut pending = Box::pin(wait(started, reply));
    assert!(once(pending.as_mut()).await.is_pending());
    tokio::time::advance(Duration::from_secs(60)).await;
    assert!(pending.await.is_none());
}

#[tokio::test(start_paused = true)]
async fn queued_ping_refusal_suppression_and_abandonment_are_distinct() {
    for success in [None, Some(true)] {
        let (grant, started) = oneshot::channel();
        let (send, reply) = oneshot::channel();
        let (processed, acknowledged) = oneshot::channel();
        assert!(
            send.send(PingResult {
                success,
                processed: Some(processed)
            })
            .is_ok()
        );
        drop(grant);
        let result = wait(started, reply).await.unwrap();
        assert_eq!(result.success, success);
        result.processed.unwrap().send(()).unwrap();
        assert_eq!(acknowledged.await, Ok(()));
    }
    let (grant, started) = oneshot::channel();
    let (send, reply) = oneshot::channel();
    drop(grant);
    drop(send);
    assert!(wait(started, reply).await.is_none());
}
