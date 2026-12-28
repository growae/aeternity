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

#[test]
fn attachment_rejection_reasons_match_native_callback_names() {
    assert_eq!(
        AttachmentError::InitiatorKeyMismatch.reason(),
        "initiator_key_mismatch"
    );
    assert_eq!(
        AttachmentError::ResponderKeyMismatch.reason(),
        "responder_key_mismatch"
    );
    assert_eq!(
        AttachmentError::Unrecognized.reason(),
        "unrecognized_attach_info"
    );
}

#[tokio::test]
async fn wildcard_attachment_records_only_the_local_reason_and_reuses_the_live_lease() {
    use crate::diagnostics::{
        Direction, Output,
        recording::{Capture, Event, Limits, Stop},
    };

    // The node's root output becomes active only after a component is bound.
    #[derive(Debug)]
    struct Root(Arc<dyn Output>);
    impl Output for Root {
        fn for_component(&self, component: &'static str) -> Option<Arc<dyn Output>> {
            assert_eq!(component, "opening");
            Some(self.0.clone())
        }
        fn enabled(&self) -> bool {
            false
        }
        fn record(&self, _: Direction, _: &Message<'_>) {
            panic!("an opening rejection is a local observation")
        }
    }

    for bind in [false, true] {
        let (a, r, m, b) = resources();
        let capture = Capture::new(Limits {
            records: 1,
            ..Default::default()
        })
        .unwrap();
        let output: Arc<dyn Output> = if bind {
            Arc::new(Root(capture.output(9)))
        } else {
            capture.output(9)
        };
        let mut responder = Responder::listen(
            address(),
            routing::Initiator::Any,
            setup(),
            &a,
            &m.handle(),
            &r,
            Config {
                diagnostics: Some(output),
                ..Default::default()
            },
        )
        .unwrap();
        let addr = responder.local_addr();
        let peer = incoming(addr, a.clone(), b.clone());
        // The router retries the same first frame. A full recording must not
        // change the outcome of a second refusal or a later accepted retry.
        for _ in 0..2 {
            let request = timeout(Duration::from_secs(5), responder.receive_attachment())
                .await
                .unwrap()
                .unwrap();
            let AttachmentOutcome::Rejected(kept) = responder
                .attach_request(request, |_| async { Ok(false) })
                .await
                .unwrap()
            else {
                panic!("missing initiator must be refused")
            };
            responder = *kept;
            assert_eq!(capture.status().stop, Some(Stop::RecordLimit));
            assert_eq!(responder.local_addr(), addr);
            assert_eq!(m.snapshot().unwrap().owned_leases, 1);
            assert_eq!(a.admitted().unwrap(), 2);
        }
        let (client, server) =
            tokio::join!(peer, responder.wait(|_| async { Ok(true) }, deadline()));
        let client = client.unwrap().unwrap();
        let server = server.unwrap();
        let recording = capture.finish();
        assert_eq!(recording.records.len(), 1);
        let record = &recording.records[0];
        assert_eq!(record.source, 9);
        assert!(matches!(&record.event, Event::Observation {
            component: "opening", event: "attachment_rejected", fields
        } if **fields == json!({"reason":"initiator_not_found"})));
        tokio::join!(client.shutdown(), server.shutdown());
        m.shutdown().await;
        eventually(|| a.admitted().unwrap() == 0 && b.available() == (MEMORY, MEMORY)).await;
    }
}

#[tokio::test]
async fn retired_opening_request_skips_lookup_and_retries_the_same_peer() {
    for initiator in [routing::Initiator::Exact(key(1)), routing::Initiator::Any] {
        let (a, r, m, b) = resources();
        let mut old = listen(&a, &r, &m, setup(), initiator);
        let addr = old.local_addr();
        let peer = incoming(addr, a.clone(), b.clone());
        let stale = timeout_at(deadline(), old.receive_attachment())
            .await
            .unwrap()
            .unwrap();
        let current = Responder::listen(
            addr,
            initiator,
            setup(),
            &a,
            &m.handle(),
            &r,
            Config::default(),
        )
        .unwrap();
        drop(old);
        let AttachmentOutcome::Rejected(current) =
            current.attach_request(stale, no_lookup).await.unwrap()
        else {
            panic!("a retired registration must not attach")
        };
        assert_eq!(m.snapshot().unwrap().owned_leases, 1);
        assert_eq!(a.admitted().unwrap(), 2);
        let mut lookups = Vec::new();
        let (peer, server) = tokio::join!(
            peer,
            current.wait(
                |key| {
                    lookups.push(key);
                    async { Ok(true) }
                },
                deadline()
            )
        );
        let (peer, server) = (peer.unwrap().unwrap(), server.unwrap());
        assert_eq!(
            lookups,
            if initiator == routing::Initiator::Any {
                vec![key(1)]
            } else {
                vec![]
            }
        );
        assert_eq!(server.negotiation().parameters().initiator, key(1));
        tokio::join!(peer.shutdown(), server.shutdown());
        m.shutdown().await;
        eventually(|| a.admitted().unwrap() == 0 && b.available() == (MEMORY, MEMORY)).await;
    }
}

#[tokio::test]
async fn expired_wildcard_lookup_leaves_no_account_or_ledger_for_the_next_open() {
    let (a, r, m, b) = super::reconnect::short_route_resources();
    let mut original = setup();
    original.terms.initiator = key(4);
    let mut responder = listen(&a, &r, &m, original, routing::Initiator::Any);
    let addr = responder.local_addr();
    let late = incoming(addr, a.clone(), b.clone());
    let request = timeout_at(deadline(), responder.receive_attachment())
        .await
        .unwrap()
        .unwrap();
    let mut late = Some(late);
    let AttachmentOutcome::Rejected(responder) = responder
        .attach_request(request, |account| {
            assert_eq!(account, key(1));
            let peer = late.take().unwrap();
            async move {
                // Wait for the router to expire this actual request during lookup.
                assert!(matches!(peer.await.unwrap(), Err(Error::Closed)));
                Ok(true)
            }
        })
        .await
        .unwrap()
    else {
        panic!("expired route must not be accepted")
    };
    assert!(late.is_none());
    assert_eq!(responder.local_addr(), addr);
    assert_eq!(responder.setup.terms.initiator, key(4));
    assert!(responder.data.is_none());
    assert_eq!(m.snapshot().unwrap().owned_leases, 1);
    assert_eq!(a.admitted().unwrap(), 1);
    let mut replacement = setup();
    replacement.terms.initiator = key(3);
    let expected = Negotiation::new(replacement.clone(), noise::Role::Responder)
        .unwrap()
        .ledger()
        .hash();
    let (peer, server) = tokio::join!(
        connect(
            addr,
            key(8),
            replacement,
            &a,
            b.clone(),
            Config::default(),
            deadline()
        ),
        responder.wait(
            |account| async move {
                assert_eq!(account, key(3));
                Ok(true)
            },
            deadline()
        )
    );
    let (peer, server) = (peer.unwrap(), server.unwrap());
    assert_eq!(server.negotiation().parameters().initiator, key(3));
    assert_eq!(server.negotiation().ledger().hash(), expected);
    tokio::join!(peer.shutdown(), server.shutdown());
    m.shutdown().await;
    eventually(|| a.admitted().unwrap() == 0 && b.available() == (MEMORY, MEMORY)).await;
}

#[tokio::test]
async fn expired_opening_request_keeps_live_registration_but_shutdown_is_terminal() {
    for shutdown in [false, true] {
        let (a, r, m, b) = super::reconnect::short_route_resources();
        let mut responder = listen(&a, &r, &m, setup(), routing::Initiator::Exact(key(1)));
        let addr = responder.local_addr();
        let late = incoming(addr, a.clone(), b.clone());
        let request = timeout_at(deadline(), responder.receive_attachment())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(late.await.unwrap(), Err(Error::Closed)));
        if shutdown {
            r.close();
        }
        let result = responder.attach_request(request, no_lookup).await;
        if shutdown {
            assert!(matches!(
                result,
                Err(Error::Routing(routing::Error::Closed))
            ));
        } else {
            let AttachmentOutcome::Rejected(responder) = result.unwrap() else {
                panic!("expired route attached")
            };
            let (peer, server) = tokio::join!(
                incoming(addr, a.clone(), b.clone()),
                responder.wait(no_lookup, deadline())
            );
            tokio::join!(
                peer.unwrap().unwrap().shutdown(),
                server.unwrap().shutdown()
            );
        }
        m.shutdown().await;
        eventually(|| a.admitted().unwrap() == 0 && b.available() == (MEMORY, MEMORY)).await;
    }
}
