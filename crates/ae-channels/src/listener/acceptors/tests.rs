use super::*;
use std::{io::ErrorKind, sync::atomic::AtomicUsize};

async fn ready(slot: &mut Slot, listener: &Arc<TcpListener>) -> Result<Accepted, Failure> {
    poll_fn(|cx| slot.poll(listener, cx)).await
}
async fn pending(slot: &mut Slot, listener: &Arc<TcpListener>) {
    poll_fn(|cx| {
        assert!(slot.poll(listener, cx).is_pending());
        Poll::Ready(())
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn repeated_accept_errors_back_off_without_polling_early_and_success_resets_delay() {
    let listener = Arc::new(TcpListener::bind("127.0.0.1:0").await.unwrap());
    let mut slot = Slot::new(listener.clone());
    let calls = Arc::new(AtomicUsize::new(0));
    for (index, millis) in [10, 20, 40, 80, 160, 320, 640, 1000, 1000]
        .into_iter()
        .enumerate()
    {
        let invoked = calls.clone();
        slot.future = Box::pin(async move {
            invoked.fetch_add(1, Ordering::SeqCst);
            Err(std::io::Error::from(ErrorKind::OutOfMemory))
        });
        assert!(matches!(
            ready(&mut slot, &listener).await,
            Err(Failure::Io(ErrorKind::OutOfMemory))
        ));
        assert_eq!(
            slot.waiting.as_ref().unwrap().deadline() - Instant::now(),
            Duration::from_millis(millis)
        );
        let count = calls_count(&calls);
        assert_eq!(count, index + 1);
        // A ready replacement cannot run during the retry delay, even if the
        // same owner is repeatedly woken for unrelated pending connections.
        let next_calls = calls.clone();
        slot.future = Box::pin(async move {
            next_calls.fetch_add(1000, Ordering::SeqCst);
            Err(std::io::Error::from(ErrorKind::Interrupted))
        });
        for _ in 0..4 {
            pending(&mut slot, &listener).await;
        }
        tokio::time::advance(Duration::from_millis(millis - 1)).await;
        pending(&mut slot, &listener).await;
        assert_eq!(calls_count(&calls), count);
        tokio::time::advance(Duration::from_millis(1)).await;
    }
    let peer = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let accepted = listener.accept().await.unwrap();
    slot.future = Box::pin(async move { Ok(accepted) });
    let accepted = ready(&mut slot, &listener)
        .await
        .unwrap_or_else(|_| panic!("real accepted socket"));
    assert_eq!(slot.delay, FIRST_RETRY);
    assert!(slot.waiting.is_none());
    slot.future = Box::pin(async { Err(std::io::Error::from(ErrorKind::ConnectionAborted)) });
    assert!(matches!(
        ready(&mut slot, &listener).await,
        Err(Failure::Io(ErrorKind::ConnectionAborted))
    ));
    assert_eq!(
        slot.waiting.as_ref().unwrap().deadline() - Instant::now(),
        FIRST_RETRY
    );
    drop((accepted, peer));
}
fn calls_count(calls: &AtomicUsize) -> usize {
    calls.load(Ordering::SeqCst)
}

#[tokio::test(start_paused = true)]
async fn accept_panics_retire_only_their_slot_and_round_robin_keeps_other_slots_live() {
    let listener = Arc::new(TcpListener::bind("127.0.0.1:0").await.unwrap());
    let mut acceptors = Acceptors::new(3, &listener);
    acceptors.inject(0, async { panic!("isolated accept panic") });
    acceptors.inject(1, async {
        Err(std::io::Error::from(ErrorKind::Interrupted))
    });
    acceptors.inject(2, async {
        Err(std::io::Error::from(ErrorKind::ConnectionAborted))
    });
    assert!(matches!(
        poll_fn(|cx| acceptors.poll(&listener, cx)).await,
        Err(Failure::Panic)
    ));
    assert_eq!(acceptors.next, 1);
    assert!(matches!(
        poll_fn(|cx| acceptors.poll(&listener, cx)).await,
        Err(Failure::Io(ErrorKind::Interrupted))
    ));
    assert_eq!(acceptors.next, 2);
    assert!(matches!(
        poll_fn(|cx| acceptors.poll(&listener, cx)).await,
        Err(Failure::Io(ErrorKind::ConnectionAborted))
    ));
    assert_eq!(acceptors.next, 0);
    assert_eq!(acceptors.slots.len(), 3);
    for slot in &mut acceptors.slots {
        pending(slot, &listener).await;
    }
    tokio::time::advance(FIRST_RETRY).await;
    let peer = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let accepted = poll_fn(|cx| acceptors.poll(&listener, cx))
        .await
        .unwrap_or_else(|_| panic!("listener survived"));
    assert_eq!(acceptors.next, 1);
    drop((peer, accepted));
}
