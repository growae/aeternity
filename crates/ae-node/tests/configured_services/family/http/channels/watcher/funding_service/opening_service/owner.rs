use super::*;
#[path = "owner/early.rs"]
mod early;
#[path = "owner/queries.rs"]
mod queries;
#[path = "owner/reattach.rs"]
mod reattach;
#[path = "owner/registry.rs"]
mod registry;
use ae_node::channels::{service, update_service as updates, updates::Block};
#[derive(Clone, Copy)]
pub enum Case {
    Registry(registry::Case),
    Early(early::Case),
    Queries,
    Reattach(reattach::Case),
    QueryConnecting,
    Pair,
    StopOpening,
    StopFunding,
    DropUpdates,
}
#[tokio::test]
async fn service_owns_opening_funding_updates_and_live_handoff() {
    super::super::run(super::super::Case::Opening(Case::Pair.into())).await;
}
#[tokio::test]
async fn service_stop_joins_opening_after_abandoned_finish_wait() {
    super::super::run(super::super::Case::Opening(Case::StopOpening.into())).await;
}
#[tokio::test]
async fn service_stop_retires_funding_while_signature_is_pending() {
    super::super::run(super::super::Case::Opening(Case::StopFunding.into())).await;
}
#[tokio::test]
async fn service_drop_retires_update_owner_and_notifies_existing_handles() {
    super::super::run(super::super::Case::Opening(Case::DropUpdates.into())).await;
}
impl From<Case> for super::Case {
    fn from(case: Case) -> Self {
        Self::Owner(case)
    }
}
async fn ready(handle: &mut service::Handle) -> updates::Handle {
    tokio::time::timeout_at(deadline(), async {
        loop {
            if let Some(updates) = handle.updates() {
                return updates;
            }
            assert_eq!(handle.phase(), service::Phase::Funding);
            handle.changed().await.unwrap();
        }
    })
    .await
    .unwrap()
}
async fn died(receiver: &mut Receiver) {
    loop {
        if let Payload::Died(reason) = &receiver.recv(deadline()).await.unwrap().message.info {
            assert_eq!(
                reason,
                &ae_node::channels::client::ExitReason::Local("stopped".into())
            );
            return;
        }
    }
}
pub(super) async fn run(
    case: Case,
    node: &ae_node::runtime::Handle,
    network: &ae_protocol::NetworkProfile,
    input: Input,
) {
    let Input {
        listener,
        setup,
        admission,
        budget,
    } = input;
    let address = listener.local_addr();
    let query_terms = setup.terms.clone();
    let mut config = service::Config::default();
    config.funding.create.fee = Some(100_000_000_000_000u64.into());
    config.funding.reports.log_keep = 64;
    if matches!(case, Case::Early(_)) {
        config.funding.reports.flags.set("debug", true).unwrap();
    }
    let (mut b, mut bc) = node
        .start_channel_service(Request::Accept(Box::new(listener)), config.clone())
        .unwrap();
    let b_token = up(&mut bc).await;
    if let Case::Registry(which @ (registry::Case::Opening | registry::Case::RetainClosed)) = case {
        registry::opening(which, node, b, &mut bc).await;
        return;
    }
    assert_eq!(b.handle.phase(), service::Phase::Funding);
    assert!(b.handle.updates().is_none());
    if let Case::Early(which) = case
        && early::before_connect(which, &mut b, &mut bc).await
    {
        return;
    }
    if let Case::Reattach(_) = case {
        reattach::before_open(b.handle.commands(), b_token.clone()).await;
    }
    if matches!(case, Case::Queries | Case::QueryConnecting) {
        queries::not_ready(b.handle.commands()).await;
    }
    if matches!(case, Case::QueryConnecting) {
        queries::connecting(node, setup, admission, budget, config).await;
        b.stop();
        let _ = b.finish(deadline()).await;
        return;
    }
    if matches!(case, Case::StopOpening) {
        assert!(matches!(
            b.finish(Instant::now() + Duration::from_millis(10)).await,
            Err(service::Error::Timeout)
        ));
        b.stop();
        assert!(matches!(
            b.finish(deadline()).await,
            Err(service::Error::Stopped)
        ));
        died(&mut bc).await;
        assert_eq!(b.handle.phase(), service::Phase::Finished);
        assert!(matches!(
            b.finish(deadline()).await,
            Err(service::Error::Completed)
        ));
        return;
    }
    let (mut a, mut ac) = node
        .start_channel_service(
            Request::Connect(Box::new(Connect {
                address,
                temporary: [9; 32],
                setup,
                admission,
                budget,
                transport: Default::default(),
            })),
            config,
        )
        .unwrap();
    let a_token = up(&mut ac).await;
    let request = signing(&mut ac, Tag::Create).await;
    if matches!(case, Case::Registry(_)) {
        registry::initial(node, &a.handle, &b.handle);
        registry::unfunded(node, &request);
    }
    if matches!(case, Case::StopFunding) {
        a.stop();
        assert!(matches!(
            a.finish(deadline()).await,
            Err(service::Error::Stopped)
        ));
        died(&mut ac).await;
        b.stop();
        let _ = b.finish(deadline()).await;
        return;
    }
    if matches!(case, Case::Early(early::Case::RejectInitiator)) {
        early::reject(&mut a, &mut ac, Tag::Create).await;
        b.stop();
        let _ = b.finish(deadline()).await;
        return;
    }
    let mut queued = if let Case::Early(which) = case {
        early::pending(which, a.handle.commands()).await
    } else {
        vec![]
    };
    if matches!(case, Case::Queries) {
        queries::initial(a.handle.commands(), &query_terms).await;
    }
    if let Case::Reattach(_) = case {
        reattach::existing(a.handle.commands(), ac.id(), &a_token).await;
    }
    let signed = sign(&request, network, false);
    a.handle
        .commands()
        .submit_signature(Tag::Create, signed, deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    if matches!(case, Case::Early(early::Case::Calls)) {
        for ticket in &mut queued {
            assert!(matches!(
                ticket.wait(deadline()).await,
                Err(updates::CommandError::UnknownRequest)
            ));
        }
    }
    if matches!(case, Case::Queries) {
        queries::initial(a.handle.commands(), &query_terms).await;
    }
    if let Case::Reattach(which) = case {
        reattach::replace(which, a.handle.commands(), &mut ac, &a_token).await;
    }
    let request = signing(&mut bc, Tag::FundingCreated).await;
    if matches!(case, Case::Registry(_)) {
        registry::unfunded(node, &request);
    }
    if matches!(case, Case::Early(early::Case::RejectResponder)) {
        early::reject(&mut b, &mut bc, Tag::FundingCreated).await;
        a.stop();
        let _ = a.finish(deadline()).await;
        return;
    }
    let signed = sign(&request, network, true);
    b.handle
        .commands()
        .submit_signature(Tag::FundingCreated, signed.clone(), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    if matches!(case, Case::Early(early::Case::WrongTag)) {
        assert!(matches!(
            queued[0].wait(deadline()).await,
            Ok(updates::Reply::Done)
        ));
        early::protocol(&mut a, &mut ac).await;
        b.stop();
        let _ = b.finish(deadline()).await;
        return;
    }
    assert_eq!(
        transaction_report(&mut ac, "funding_signed").await,
        signed.encode()
    );
    assert_eq!(
        transaction_report(&mut bc, "funding_created").await,
        signed.encode()
    );
    mine(node, Kind::Micro).await;
    mine(node, Kind::Key).await;
    let ah = ready(&mut a.handle).await;
    let bh = ready(&mut b.handle).await;
    let mut registered_channel = None;
    for receiver in [&mut ac, &mut bc] {
        loop {
            let report = receiver.recv(deadline()).await.unwrap();
            if matches!(report.message.info, Payload::Signed(_)) {
                registered_channel = report.message.channel;
                break;
            }
        }
    }
    if let Case::Registry(which) = case {
        registry::established(
            which,
            node,
            network,
            (a, b),
            (&mut ac, &mut bc),
            &a_token,
            registered_channel.unwrap(),
        )
        .await;
        return;
    }

    if let Case::Reattach(which) = case {
        reattach::cross_role(b.handle.commands(), &a_token).await;
        reattach::existing(b.handle.commands(), bc.id(), &b_token).await;
        reattach::replace(which, b.handle.commands(), &mut bc, &b_token).await;
    }
    if matches!(case, Case::DropUpdates) {
        let mut observed = a.handle.clone();
        drop(a);
        tokio::time::timeout_at(deadline(), async {
            while observed.phase() != service::Phase::Finished {
                observed.changed().await.unwrap();
            }
        })
        .await
        .unwrap();
        died(&mut ac).await;
        assert!(matches!(
            ah.handoff(deadline()),
            Err(updates::CommandError::Closed)
        ));
        b.stop();
        let _ = b.finish(deadline()).await;
        return;
    }
    if matches!(case, Case::Queries) {
        queries::round(a.handle.commands(), 1).await;
    }
    // The original funding handle still targets this same actor inbox.
    a.handle
        .funding()
        .unwrap()
        .submit_signature(SignTag::Create, signed, deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    a.handle
        .commands()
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
    if let Case::Reattach(which) = case {
        reattach::existing(a.handle.commands(), ac.id(), &a_token).await;
        reattach::replace(which, a.handle.commands(), &mut ac, &a_token).await;
    }

    a.handle
        .commands()
        .submit_signature(Tag::Update, sign(&request, network, false), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let mut pending_query = if matches!(case, Case::Queries) {
        Some(queries::half(a.handle.commands()).await)
    } else {
        None
    };
    let request = signing(&mut bc, Tag::UpdateAck).await;
    b.handle
        .commands()
        .submit_signature(Tag::UpdateAck, sign(&request, network, true), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    update_service::update(&mut ac, 2).await;
    update_service::update(&mut bc, 2).await;
    update_service::open(&ah, 2).await;
    update_service::open(&bh, 2).await;
    if let Some(ticket) = &mut pending_query {
        assert!(matches!(
            ticket.wait(deadline()).await,
            Err(updates::CommandError::Query(
                ae_channels::query::Error::CallNotFound
            ))
        ));
    }
    let final_round = if matches!(case, Case::Queries) {
        queries::contract_and_prune(
            network,
            a.handle.commands(),
            b.handle.commands(),
            &ah,
            &bh,
            &mut ac,
            &mut bc,
        )
        .await;
        4
    } else {
        2
    };
    for handle in [&ah, &bh] {
        handle
            .handoff(deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
    }
    let (ao, bo) = tokio::join!(a.finish(deadline()), b.finish(deadline()));
    let ao = ao.ok().unwrap().into_handoff().unwrap();
    let bo = bo.ok().unwrap().into_handoff().unwrap();
    assert_eq!(a.handle.phase(), service::Phase::Handoff);
    assert_eq!(b.handle.phase(), service::Phase::Handoff);
    for handle in [&mut a.handle, &mut b.handle] {
        tokio::time::timeout_at(deadline(), async {
            loop {
                match handle.changed().await {
                    Ok(()) => (),
                    Err(service::Error::Completed) => break,
                    Err(error) => panic!("unexpected completed service subscription: {error:?}"),
                }
            }
        })
        .await
        .unwrap();
    }
    assert_eq!(ao.session.state().hash(), bo.session.state().hash());
    assert_eq!(
        ao.session.state().latest_signed().unwrap().0,
        final_round.into()
    );
    assert!(matches!(ao.reason, updates::Reason::Requested));
    if matches!(case, Case::Reattach(reattach::Case::Handoff)) {
        reattach::resume(node, ao, a.handle.commands(), &mut ac, &a_token).await;
        bo.session.shutdown().await;
    } else {
        tokio::join!(ao.session.shutdown(), bo.session.shutdown());
    }
}
