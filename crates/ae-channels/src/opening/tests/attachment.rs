use super::*;

fn incoming(
    address: SocketAddr,
    admission: admission::Admission,
    budget: Budget,
) -> tokio::task::JoinHandle<Result<Accepted, Error>> {
    tokio::spawn(async move {
        connect(
            address,
            key(9),
            setup(),
            &admission,
            budget,
            Config::default(),
            deadline(),
        )
        .await
    })
}

#[tokio::test]
async fn cancelled_idle_attachment_receive_preserves_registration_and_owner() {
    let (a, r, m, b) = resources();
    let mut responder = listen(&a, &r, &m, setup(), routing::Initiator::Exact(key(1)));
    let address = responder.local_addr();
    assert!(
        timeout(Duration::from_millis(10), responder.receive_attachment())
            .await
            .is_err()
    );
    assert_eq!(a.admitted().unwrap(), 1);
    assert_eq!(m.snapshot().unwrap().owned_leases, 1);
    let (initiator, responder) = tokio::join!(
        connect(
            address,
            key(9),
            setup(),
            &a,
            b.clone(),
            Config::default(),
            deadline()
        ),
        responder.wait(no_lookup, deadline())
    );
    tokio::join!(initiator.unwrap().shutdown(), responder.unwrap().shutdown());
    m.shutdown().await;
    eventually(|| a.admitted().unwrap() == 0 && b.available() == (MEMORY, MEMORY)).await;
}

#[tokio::test]
async fn rejected_attachment_returns_the_same_live_listener_owner() {
    let (a, r, m, b) = resources();
    let mut responder = listen(&a, &r, &m, setup(), routing::Initiator::Any);
    let address = responder.local_addr();
    let peer = incoming(address, a.clone(), b.clone());
    let request = responder.receive_attachment().await.unwrap();
    let outcome = responder
        .attach_request(request, |_| async { Ok(false) })
        .await
        .unwrap();
    let AttachmentOutcome::Rejected(responder) = outcome else {
        panic!("missing account must reject")
    };
    assert_eq!(responder.local_addr(), address);
    assert_eq!(a.admitted().unwrap(), 2);
    assert_eq!(m.snapshot().unwrap().owned_leases, 1);
    drop(responder);
    assert!(matches!(peer.await.unwrap(), Err(Error::Closed)));
    m.shutdown().await;
    eventually(|| a.admitted().unwrap() == 0 && b.available() == (MEMORY, MEMORY)).await;
}

#[tokio::test]
async fn cancelling_an_entered_attachment_callback_retires_requests_and_guards() {
    let (a, r, m, b) = resources();
    let mut responder = listen(&a, &r, &m, setup(), routing::Initiator::Any);
    let peer = incoming(responder.local_addr(), a.clone(), b.clone());
    let request = responder.receive_attachment().await.unwrap();
    let entered = Arc::new(Notify::new());
    let signal = entered.clone();
    let task = tokio::spawn(async move {
        responder
            .attach_request(request, move |_| {
                signal.notify_one();
                std::future::pending::<Result<bool, Error>>()
            })
            .await
    });
    timeout(Duration::from_secs(2), entered.notified())
        .await
        .unwrap();
    assert_eq!(a.admitted().unwrap(), 2);
    task.abort();
    assert!(task.await.err().unwrap().is_cancelled());
    assert!(matches!(peer.await.unwrap(), Err(Error::Closed)));
    m.shutdown().await;
    eventually(|| a.admitted().unwrap() == 0 && b.available() == (MEMORY, MEMORY)).await;
}

#[tokio::test]
async fn dropping_an_accepted_attachment_retires_its_unvalidated_first_frame() {
    let (a, r, m, b) = resources();
    let mut responder = listen(&a, &r, &m, setup(), routing::Initiator::Exact(key(1)));
    let peer = incoming(responder.local_addr(), a.clone(), b.clone());
    let request = responder.receive_attachment().await.unwrap();
    let AttachmentOutcome::Accepted(attachment) =
        responder.attach_request(request, no_lookup).await.unwrap()
    else {
        panic!("exact account must attach")
    };
    let pending = attachment.receive().await.unwrap();
    assert!(pending.temporary_id().is_none());
    drop(pending);
    assert!(matches!(peer.await.unwrap(), Err(Error::Closed)));
    m.shutdown().await;
    eventually(|| a.admitted().unwrap() == 0 && b.available() == (MEMORY, MEMORY)).await;
}

#[tokio::test]
async fn dropping_a_replied_attachment_before_handoff_poll_retires_all_guards() {
    let (a, r, m, b) = resources();
    let mut responder = listen(&a, &r, &m, setup(), routing::Initiator::Exact(key(1)));
    let peer = incoming(responder.local_addr(), a.clone(), b.clone());
    let request = responder.receive_attachment().await.unwrap();
    let AttachmentOutcome::Accepted(attachment) =
        responder.attach_request(request, no_lookup).await.unwrap()
    else {
        panic!("exact account must attach")
    };
    drop(attachment);
    assert!(matches!(peer.await.unwrap(), Err(Error::Closed)));
    m.shutdown().await;
    eventually(|| a.admitted().unwrap() == 0 && b.available() == (MEMORY, MEMORY)).await;
}
