use super::*;
use ae_node::channels::{funding::Event, update_session::Error as RoundError};
fn event() -> Event {
    Event::OwnLocked {
        channel: [9; 32],
        transaction: ae_types::Hash256([21; 32]),
    }
}
fn check_event(event: &Event) {
    assert!(
        matches!(event,Event::OwnLocked{channel,transaction} if *channel==[9;32] && *transaction==ae_types::Hash256([21;32]))
    )
}
fn check_reason(reason: &service::Reason, operational: bool) {
    match reason {
        service::Reason::Event(event) => {
            assert!(!operational);
            check_event(event)
        }
        service::Reason::Operational {
            error: RoundError::Timeout,
            event: Some(event),
        } => {
            assert!(operational);
            check_event(event)
        }
        _ => panic!("resume changed the handoff cause"),
    }
}
pub(super) fn invalid(
    node: &ae_node::runtime::Handle,
    mut handoff: service::Handoff,
) -> service::Handoff {
    let state = handoff.session.state();
    let pending = handoff.session.pending_inputs();
    for operational in [false, true] {
        handoff.reason = if operational {
            service::Reason::Operational {
                error: RoundError::Timeout,
                event: Some(event()),
            }
        } else {
            service::Reason::Event(event())
        };
        let mut owner = Some(handoff);
        let config = service::Config {
            operation_timeout: Duration::ZERO,
            ..Default::default()
        };
        assert!(matches!(
            node.resume_channel_updates_retained(&mut owner, config.clone()),
            Err(service::Error::Configuration)
        ));
        handoff = owner.take().expect("rejected retry retained its owner");
        assert_eq!(handoff.session.pending_inputs(), pending);
        assert!(Arc::ptr_eq(&state, &handoff.session.state()));
        check_reason(&handoff.reason, operational);
        let failure = match node.resume_channel_updates(handoff, config) {
            Err(failure) => failure,
            Ok(_) => panic!("invalid resume accepted"),
        };
        assert!(matches!(failure.error, service::Error::Configuration));
        handoff = failure.handoff;
        assert_eq!(handoff.session.pending_inputs(), pending);
        assert!(Arc::ptr_eq(&state, &handoff.session.state()));
        check_reason(&handoff.reason, operational);
    }
    // The event above is an injected admission-failure probe, not a real chain
    // notification. Restore the original management reason before proceeding.
    handoff.reason = service::Reason::Requested;
    handoff
}
pub(super) async fn capacity(
    node: &ae_node::runtime::Handle,
    network: &ae_protocol::NetworkProfile,
    (mut a, b, mut ac, mut bc): (service::Running, service::Running, Receiver, Receiver),
) {
    let original = a.handle.clone();
    original
        .update(
            update_service::transfer(),
            Block::Hash(ae_types::Hash256::ZERO),
            deadline(),
        )
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let request = signing(&mut ac, Tag::Update).await;
    let mut receipts = Vec::new();
    for code in 100..132 {
        let mut ticket = original
            .reject_signature(Tag::Create, code, deadline())
            .unwrap();
        assert!(matches!(
            ticket.wait(Instant::now() + Duration::from_millis(2)).await,
            Err(service::CommandError::Timeout)
        ));
        receipts.push(ticket);
    }
    original
        .handoff(deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let mut handoff = a.finish(deadline()).await.unwrap().into_handoff().unwrap();
    assert_eq!(handoff.session.pending_inputs(), 32);
    let state = handoff.session.state();
    handoff.reason = service::Reason::Event(event());
    let mut owner = Some(handoff);
    assert!(
        matches!(node.resume_channel_updates_retained(&mut owner,Default::default()),Err(service::Error::Round(error))if matches!(*error,RoundError::Capacity))
    );
    let mut handoff = owner.take().unwrap();
    assert_eq!(handoff.session.pending_inputs(), 32);
    assert!(Arc::ptr_eq(&state, &handoff.session.state()));
    check_reason(&handoff.reason, false);
    handoff.reason = service::Reason::Requested;
    let a = node
        .resume_channel_updates(handoff, Default::default())
        .unwrap();
    transfer(network, &original, &b.handle, &mut ac, &mut bc, request).await;
    for mut ticket in receipts {
        assert!(matches!(
            ticket.wait(deadline()).await,
            Ok(service::Reply::Done)
        ))
    }
    let log = dropped(&original).await;
    assert_eq!(log.entries().len(), 32);
    for (logged, code) in log.entries().iter().zip((100..132).rev()) {
        assert_eq!(
            logged.entry.value.as_ref(),
            &ae_node::channels::client::HistoryValue::SignatureError {
                tag: Tag::Create,
                code,
            }
        );
    }
    assert_eq!(original.status(), a.handle.status());
    update_service::finish(a, b, 2).await;
}
