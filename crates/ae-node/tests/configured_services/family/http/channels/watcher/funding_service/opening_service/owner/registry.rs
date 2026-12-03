use super::*;
use ae_channels::noise::Role;
use ae_node::channels::registry::{Error, Resident, Status};
#[path = "registry/resume.rs"]
mod resume;
#[path = "registry/startup.rs"]
mod startup;
#[derive(Clone, Copy)]
pub enum Case {
    Startup,
    Opening,
    RetainClosed,
    Lookup,
    Claim,
    ParkedStop,
    Shutdown,
    Resume(resume::Case),
}
#[tokio::test]
async fn runtime_startup_selects_live_actors_then_authenticates_cached_restoration() {
    run(Case::Startup).await;
}
async fn run(case: Case) {
    super::super::super::run(super::super::super::Case::Opening(
        super::Case::Registry(case).into(),
    ))
    .await;
}
#[tokio::test]
async fn runtime_retains_opening_after_client_handle_drop_and_joins_explicit_stop() {
    run(Case::Opening).await;
}
#[tokio::test]
async fn rejected_runtime_retention_preserves_the_callers_live_service_owner() {
    run(Case::RetainClosed).await;
}
#[tokio::test]
async fn registered_aliases_reconnect_a_live_channel_after_resident_handle_drop() {
    run(Case::Lookup).await;
}
#[tokio::test]
async fn runtime_parks_live_handoff_until_explicit_claim_and_preserves_queued_commands() {
    run(Case::Claim).await;
}
#[tokio::test]
async fn stopping_a_parked_runtime_channel_retires_cache_transport_and_both_aliases() {
    run(Case::ParkedStop).await;
}
#[tokio::test]
async fn node_shutdown_fences_registry_and_joins_retained_channel_services() {
    run(Case::Shutdown).await;
}
async fn status(resident: &mut Resident, parked: bool) {
    loop {
        match resident.status() {
            Status::Handoff if parked => return,
            Status::Failed(_) | Status::Stopped(_) if !parked => return,
            _ => (),
        }
        resident.changed(deadline()).await.unwrap();
    }
}
pub(super) async fn opening(
    case: Case,
    node: &ae_node::runtime::Handle,
    b: service::Running,
    client: &mut Receiver,
) {
    assert!(
        node.channel_by_role([9; 32], Role::Responder)
            .unwrap()
            .is_none()
    );
    let handle = b.handle.clone();
    let mut owner = Some(b);
    if matches!(case, Case::RetainClosed) {
        node.request_shutdown();
        assert!(matches!(
            node.retain_channel_service(&mut owner),
            Err(Error::Closed)
        ));
        assert!(owner.is_some());
        let _ = owner.as_mut().unwrap().finish(deadline()).await;
        assert_eq!(handle.phase(), service::Phase::Finished);
        return;
    }
    let resident = node.retain_channel_service(&mut owner).unwrap();
    assert!(owner.is_none());
    let mut observed = resident.clone();
    drop(resident);
    assert!(matches!(
        observed
            .changed(Instant::now() + Duration::from_millis(5))
            .await,
        Err(service::Error::Timeout)
    ));
    handle.stop();
    status(&mut observed, false).await;
    died(client).await;
    assert_eq!(handle.phase(), service::Phase::Finished);
}
pub(super) fn unfunded(node: &ae_node::runtime::Handle, request: &ae_channels::signing::Request) {
    let channel = ae_state::channels::channel_id(
        payer().public_key(),
        ae_state::channels::Nonce::Number(request.signed().transaction().leaf().nonce()),
        responder().public_key(),
    )
    .0;
    for role in [Role::Initiator, Role::Responder] {
        assert!(node.channel_by_role(channel, role).unwrap().is_none());
    }
}
pub(super) fn initial(node: &ae_node::runtime::Handle, a: &service::Handle, b: &service::Handle) {
    for (role, account, id) in [
        (Role::Initiator, payer().public_key().0, a.id()),
        (Role::Responder, responder().public_key().0, b.id()),
    ] {
        let found = node.channel_by_role([9; 32], role).unwrap().unwrap();
        assert_eq!(found.id, id);
        assert_eq!(found.account, account);
        assert_eq!(
            node.channel_by_account([9; 32], account)
                .unwrap()
                .unwrap()
                .id,
            id
        );
    }
}
pub(super) async fn established(
    case: Case,
    node: &ae_node::runtime::Handle,
    network: &ae_protocol::NetworkProfile,
    owners: (service::Running, service::Running),
    clients: (&mut Receiver, &mut Receiver),
    token: &ae_channels::cache::Token,
    channel: [u8; 32],
) {
    let (a, b) = owners;
    let (ac, bc) = clients;
    initial(node, &a.handle, &b.handle);
    for (role, account, id) in [
        (Role::Initiator, payer().public_key().0, a.handle.id()),
        (Role::Responder, responder().public_key().0, b.handle.id()),
    ] {
        let found = node.channel_by_role(channel, role).unwrap().unwrap();
        assert_eq!(found.id, id);
        assert_eq!(found.account, account);
        assert_eq!(
            node.channel_by_account(channel, account)
                .unwrap()
                .unwrap()
                .id,
            id
        );
    }
    if matches!(case, Case::Startup) {
        startup::established(node, (a, b), (ac, bc), token, channel).await;
        return;
    }
    let ah = a.handle.updates().unwrap();
    let bh = b.handle.updates().unwrap();
    let stop_a = a.handle.clone();
    let mut owner = Some(a);
    let mut ar = node.retain_channel_service(&mut owner).unwrap();
    assert!(owner.is_none());
    let mut owner = Some(b);
    let mut br = node.retain_channel_service(&mut owner).unwrap();
    assert!(owner.is_none());
    if let Case::Resume(which) = case {
        if resume::established(
            which,
            node,
            network,
            (ar, &mut br),
            (ac, bc),
            token,
            channel,
        )
        .await
        {
            return;
        }
    } else if matches!(case, Case::Shutdown) {
        ah.handoff(deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        status(&mut ar, true).await;
        node.request_shutdown();
        assert!(matches!(
            node.channel_by_role(channel, Role::Initiator),
            Err(Error::Closed)
        ));
        status(&mut ar, false).await;
        status(&mut br, false).await;
        return;
    } else if matches!(case, Case::Claim | Case::ParkedStop) {
        ah.handoff(deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        status(&mut ar, true).await;
        let found = node
            .channel_by_role(channel, Role::Initiator)
            .unwrap()
            .unwrap();
        let mut ticket = found
            .commands
            .query(ae_channels::query::Request::Round, 1 << 20, deadline())
            .unwrap();
        assert!(matches!(
            ticket.wait(Instant::now() + Duration::from_millis(5)).await,
            Err(updates::CommandError::Timeout)
        ));
        if matches!(case, Case::Claim) {
            let handoff = ar.take_handoff().unwrap();
            assert!(ar.take_handoff().is_none());
            let mut resumed = node
                .resume_channel_updates(handoff, Default::default())
                .unwrap();
            assert!(
                matches!(ticket.wait(deadline()).await.unwrap(),updates::Reply::Query(ae_channels::query::Reply::Round(n))if n==1u64.into())
            );
            resumed
                .handle
                .handoff(deadline())
                .unwrap()
                .wait(deadline())
                .await
                .unwrap();
            resumed
                .finish(deadline())
                .await
                .ok()
                .unwrap()
                .into_handoff()
                .unwrap()
                .session
                .shutdown()
                .await;
        } else {
            stop_a.stop();
            status(&mut ar, false).await;
            assert!(ar.take_handoff().is_none());
        }
    } else {
        // No Resident survives for Alice: the runtime alone retains her owner.
        drop(ar);
        let found = node
            .channel_by_role(channel, Role::Initiator)
            .unwrap()
            .unwrap();
        reattach::replace(reattach::Case::Flow, &found.commands, ac, token).await;
        found
            .commands
            .update(
                update_service::transfer(),
                Block::Hash(ae_types::Hash256::ZERO),
                deadline(),
            )
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        let request = signing(ac, Tag::Update).await;
        found
            .commands
            .submit_signature(Tag::Update, sign(&request, network, false), deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        let request = signing(bc, Tag::UpdateAck).await;
        bh.submit_signature(Tag::UpdateAck, sign(&request, network, true), deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        update_service::update(ac, 2).await;
        update_service::update(bc, 2).await;
        update_service::open(&ah, 2).await;
        update_service::open(&bh, 2).await;
        stop_a.stop();
    }
    br.stop();
    status(&mut br, false).await;
    tokio::time::timeout_at(deadline(), async {
        while node
            .channel_by_role(channel, Role::Initiator)
            .unwrap()
            .is_some()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    for channel in [channel, [9; 32]] {
        for role in [Role::Initiator, Role::Responder] {
            assert!(node.channel_by_role(channel, role).unwrap().is_none());
        }
        for account in [payer().public_key().0, responder().public_key().0] {
            assert!(node.channel_by_account(channel, account).unwrap().is_none());
        }
    }
    tokio::time::timeout_at(deadline(), async {
        loop {
            let cached = node
                .channel_cache_status(channel, deadline())
                .await
                .unwrap();
            if cached.state.in_ram.is_empty() {
                assert_eq!(cached.state.on_disk.len(), 2);
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}
