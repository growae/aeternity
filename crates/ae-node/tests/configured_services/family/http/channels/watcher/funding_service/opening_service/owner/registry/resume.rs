use super::*;
#[derive(Clone, Copy)]
pub enum Case {
    Open,
    Busy,
    Drop,
    Shutdown,
}
#[tokio::test]
async fn resident_retries_resume_and_keeps_lookup_handles_receipts_and_client_reattachment() {
    super::run(super::Case::Resume(Case::Open)).await
}
#[tokio::test]
async fn resident_resumes_pending_signing_without_reissuing_or_losing_the_request() {
    super::run(super::Case::Resume(Case::Busy)).await
}
#[tokio::test]
async fn accepted_resumption_remains_runtime_owned_after_all_resident_handles_drop() {
    super::run(super::Case::Resume(Case::Drop)).await
}
#[tokio::test]
async fn shutdown_joins_resumption_accepted_before_the_supervisor_is_scheduled() {
    super::run(super::Case::Resume(Case::Shutdown)).await
}
async fn active(resident: &mut Resident) {
    loop {
        match resident.status() {
            Status::Running => return,
            Status::Handoff => (),
            other => panic!("unexpected resident status: {other:?}"),
        }
        resident.changed(deadline()).await.unwrap();
    }
}
pub(super) async fn established(
    case: Case,
    node: &ae_node::runtime::Handle,
    network: &ae_protocol::NetworkProfile,
    (mut ar, br): (Resident, &mut Resident),
    (ac, bc): (&mut Receiver, &mut Receiver),
    token: &ae_channels::cache::Token,
    channel: [u8; 32],
) -> bool {
    let handle = ar.handle().clone();
    let original = handle.updates().unwrap();
    let b = br.handle().updates().unwrap();
    let request = if matches!(case, Case::Busy) {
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
        Some(signing(ac, Tag::Update).await)
    } else {
        None
    };
    original
        .handoff(deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    status(&mut ar, true).await;
    let found = node
        .channel_by_role(channel, Role::Initiator)
        .unwrap()
        .unwrap();
    let mut queued = found
        .commands
        .query(ae_channels::query::Request::Round, 1 << 20, deadline())
        .unwrap();
    assert!(matches!(
        queued.wait(Instant::now() + Duration::from_millis(5)).await,
        Err(updates::CommandError::Timeout)
    ));
    assert!(matches!(
        ar.resume(
            node,
            updates::Config {
                operation_timeout: Duration::ZERO,
                ..Default::default()
            }
        ),
        Err(updates::Error::Configuration)
    ));
    assert!(matches!(ar.status(), Status::Handoff));
    assert_eq!(handle.phase(), service::Phase::Handoff);
    ar.resume(node, Default::default()).unwrap();
    assert!(ar.take_handoff().is_none());
    assert!(matches!(
        ar.resume(node, Default::default()),
        Err(updates::Error::Completed)
    ));
    // No await above: Ready is still in the supervisor's shared ownership slot.
    if matches!(case, Case::Shutdown) {
        node.request_shutdown();
        assert!(matches!(
            ar.resume(node, Default::default()),
            Err(updates::Error::Stopped)
        ));
        assert!(matches!(
            node.channel_by_role(channel, Role::Initiator),
            Err(Error::Closed)
        ));
        status(&mut ar, false).await;
        status(br, false).await;
        assert_eq!(handle.phase(), service::Phase::Finished);
        // The accepted worker may answer before it observes node shutdown.
        match queued.wait(deadline()).await {
            Ok(updates::Reply::Query(ae_channels::query::Reply::Round(round))) => {
                assert_eq!(round, 1u64.into());
            }
            Err(updates::CommandError::Closed) => (),
            other => panic!("unexpected shutdown query receipt: {other:?}"),
        }
        return true;
    }
    if matches!(case, Case::Drop) {
        drop(ar);
        handle.stop();
        // An accepted query may finish before the supervisor processes stop.
        // Either terminal receipt is valid; observation timeout is not.
        match queued.wait(deadline()).await {
            Ok(updates::Reply::Query(ae_channels::query::Reply::Round(round))) => {
                assert_eq!(round, 1u64.into());
            }
            Err(updates::CommandError::Closed) => (),
            other => panic!("unexpected stopped query receipt: {other:?}"),
        }
        tokio::time::timeout_at(deadline(), async {
            while handle.phase() != service::Phase::Finished {
                tokio::task::yield_now().await
            }
        })
        .await
        .unwrap();
        return false;
    }
    active(&mut ar).await;
    assert_eq!(handle.phase(), service::Phase::Updates);
    assert_eq!(original.status(), handle.updates().unwrap().status());
    assert!(
        matches!(queued.wait(deadline()).await.unwrap(),updates::Reply::Query(ae_channels::query::Reply::Round(round)) if round==1u64.into())
    );
    assert_eq!(found.id, ar.id());
    for alias in [[9; 32], channel] {
        assert_eq!(
            node.channel_by_role(alias, Role::Initiator)
                .unwrap()
                .unwrap()
                .id,
            found.id
        );
        assert_eq!(
            node.channel_by_account(alias, payer().public_key().0)
                .unwrap()
                .unwrap()
                .id,
            found.id
        );
    }
    // The same resident and original service handle survive a second cycle.
    original
        .handoff(deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    status(&mut ar, true).await;
    ar.resume(node, Default::default()).unwrap();
    active(&mut ar).await;
    let request = match request {
        Some(request) => request,
        None => {
            reattach::replace(reattach::Case::Flow, &found.commands, ac, token).await;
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
            signing(ac, Tag::Update).await
        }
    };
    original
        .submit_signature(Tag::Update, sign(&request, network, false), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let request = signing(bc, Tag::UpdateAck).await;
    b.submit_signature(Tag::UpdateAck, sign(&request, network, true), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    update_service::update(ac, 2).await;
    update_service::update(bc, 2).await;
    update_service::open(&original, 2).await;
    update_service::open(&b, 2).await;
    assert_eq!(original.status(), handle.updates().unwrap().status());
    handle.stop();
    status(&mut ar, false).await;
    assert!(ar.take_handoff().is_none());
    assert_eq!(handle.phase(), service::Phase::Finished);
    false
}
