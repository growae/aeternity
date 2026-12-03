use super::*;
use std::io::ErrorKind;

#[tokio::test]
async fn accept_failure_keeps_binding_live_and_serves_real_noise_connections() {
    for count in [1, 2, 3] {
        for kind in [
            ErrorKind::ConnectionAborted,
            ErrorKind::Interrupted,
            ErrorKind::Other,
            ErrorKind::OutOfMemory,
        ] {
            let (router, budget, intake) = resources(2);
            let mut prepared = Listener::prepare(
                address(),
                router.clone(),
                budget.clone(),
                intake.clone(),
                Config {
                    acceptors: count,
                    ..Default::default()
                },
            )
            .unwrap();
            let addr = prepared.local_addr();
            prepared
                .worker
                .accepting
                .inject(0, async move { Err(std::io::Error::from(kind)) });
            let listener = prepared.start();
            until(|| listener.stats().accept_errors == 1).await;
            assert!(listener.is_running());
            assert_eq!(listener.status(), None);
            assert_eq!(listener.stats().accepted, 0);
            assert_eq!(listener.stats().last_accept_error, Some(kind));
            for _ in 0..2 {
                let mut reg = register(&router, addr.port());
                let mut peer = client(addr).await;
                peer.send(&open(), deadline()).await.unwrap();
                let mut attached = attach(&mut reg).await;
                exchange(&mut peer, &mut attached).await;
                drop((peer, attached, reg));
            }
            until(|| listener.stats().handed_off == 2).await;
            assert_eq!(listener.stats().accept_errors, 1);
            assert_eq!(intake.available(), 2);
            assert_eq!(listener.shutdown().await, Error::Requested);
            until(|| budget.available() == (MEMORY, MEMORY)).await;
            drop(TcpListener::bind(addr).await.unwrap());
        }
    }
}

#[tokio::test]
async fn accept_panic_and_retry_shutdown_release_sockets_without_detached_work() {
    for stop_during_retry in [false, true] {
        let (router, budget, intake) = resources(1);
        let mut prepared = Listener::prepare(
            address(),
            router.clone(),
            budget.clone(),
            intake.clone(),
            Config::default(),
        )
        .unwrap();
        let addr = prepared.local_addr();
        prepared
            .worker
            .accepting
            .inject(0, async { panic!("accept worker failed") });
        let listener = prepared.start();
        until(|| listener.stats().panics == 1).await;
        assert!(listener.is_running());
        if !stop_during_retry {
            let mut reg = register(&router, addr.port());
            let mut peer = client(addr).await;
            peer.send(&open(), deadline()).await.unwrap();
            let mut attached = attach(&mut reg).await;
            exchange(&mut peer, &mut attached).await;
            assert_eq!(listener.shutdown().await, Error::Requested);
            exchange(&mut peer, &mut attached).await;
            drop((peer, attached, reg));
        } else {
            let completion = listener.completion();
            drop(listener);
            assert_eq!(completion.wait().await, Error::Aborted);
        }
        assert_eq!(intake.available(), 1);
        until(|| budget.available() == (MEMORY, MEMORY)).await;
        drop(TcpListener::bind(addr).await.unwrap());
    }
}

#[tokio::test]
async fn pending_route_panic_retires_its_session_and_preserves_other_handshakes_and_intake() {
    let (router, budget, intake) = resources(3);
    let mut prepared = Listener::prepare(
        address(),
        router.clone(),
        budget.clone(),
        intake.clone(),
        Config::default(),
    )
    .unwrap();
    let addr = prepared.local_addr();
    let mut stalled = TcpStream::connect(addr).await.unwrap();
    let shared = prepared.shared.clone();
    {
        let mut run = Box::pin(prepared.worker.run_inner());
        timeout(
            Duration::from_secs(5),
            poll_fn(|cx| {
                assert!(run.as_mut().poll(cx).is_pending());
                if shared.lifecycle.lock().unwrap().stats.pending == 1 {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            }),
        )
        .await
        .unwrap();
    }
    let mut reg = register(&router, addr.port());
    let peer_task = tokio::spawn(async move {
        let mut peer = client(addr).await;
        peer.send(&open(), deadline()).await.unwrap();
        peer
    });
    let request = timeout(Duration::from_secs(5), async {
        tokio::select! {
            request=reg.receive()=>request.unwrap(),
            result=prepared.worker.run_inner()=>panic!("listener unexpectedly stopped: {result:?}"),
        }
    })
    .await
    .unwrap();
    let mut peer = peer_task.await.unwrap();
    assert_eq!(prepared.worker.pending.len(), 2);
    assert_eq!(intake.available(), 1);
    assert!(budget.available().0 < MEMORY);
    let routed = prepared.worker.pending.pop().unwrap();
    prepared.worker.pending.push(Box::pin(async move {
        let _owned = routed;
        panic!("routing task failed with a retained driver")
    }));
    let listener = prepared.start();
    until(|| listener.stats().panics == 1 && listener.stats().pending == 1).await;
    assert!(listener.is_running());
    assert_eq!(listener.stats().rejected, 1);
    assert_eq!(intake.available(), 2);
    assert!(matches!(
        reg.accept(request),
        Err(crate::routing::Error::Closed)
    ));
    assert!(peer.receive(deadline()).await.is_err());
    // The other TCP handshake and its slot survived the failed routing future.
    assert!(
        timeout(Duration::from_millis(20), stalled.read(&mut [0; 1]))
            .await
            .is_err()
    );
    let mut healthy = client(addr).await;
    healthy.send(&open(), deadline()).await.unwrap();
    let mut attached = attach(&mut reg).await;
    exchange(&mut healthy, &mut attached).await;
    assert_eq!(listener.shutdown().await, Error::Requested);
    exchange(&mut healthy, &mut attached).await;
    assert_eq!(intake.available(), 3);
    drop((stalled, peer, healthy, attached, reg));
    until(|| budget.available() == (MEMORY, MEMORY)).await;
    drop(TcpListener::bind(addr).await.unwrap());
}
