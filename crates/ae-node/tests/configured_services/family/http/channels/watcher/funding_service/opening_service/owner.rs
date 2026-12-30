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
    Admitted,
    CreateFailure(early::CreateFailure, bool, bool),
    StopOpening,
    StopFunding,
    DropUpdates,
}
#[tokio::test]
async fn service_transfers_admitted_opening_through_funding_and_updates_once() {
    super::super::run(super::super::Case::Opening(Case::Admitted.into())).await;
}
#[tokio::test]
async fn service_keeps_negative_nominal_deposit_until_funding_serialization() {
    create_failure(early::CreateFailure::NegativeDeposit).await;
}
#[tokio::test]
async fn service_reports_zero_fee_before_signing_with_prior_opening_history() {
    create_failure(early::CreateFailure::ZeroFee).await;
}
#[tokio::test]
async fn service_reports_negative_fee_before_signing_with_prior_opening_history() {
    create_failure(early::CreateFailure::NegativeFee).await;
}
#[tokio::test]
async fn service_reports_wide_negative_nonce_and_checks_fee_before_nonce() {
    create_failure(early::CreateFailure::WideNonce).await;
    create_failure(early::CreateFailure::NegativeFeeAndNonce).await;
}
async fn create_failure(kind: early::CreateFailure) {
    for info in [true, false] {
        for debug in [true, false] {
            super::super::run(super::super::Case::Opening(
                Case::CreateFailure(kind, info, debug).into(),
            ))
            .await;
        }
    }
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
    if matches!(case, Case::Admitted) {
        config.funding.create.gas_price = Some((-1).into());
    }
    config.funding.reports.log_keep = 64;
    let mut info = true;
    if let Case::CreateFailure(kind, report_info, debug) = case {
        info = report_info;
        match kind {
            early::CreateFailure::ZeroFee => config.funding.create.fee = Some(0.into()),
            early::CreateFailure::NegativeFee => config.funding.create.fee = Some((-1).into()),
            early::CreateFailure::WideNonce | early::CreateFailure::NegativeFeeAndNonce => {
                config.funding.create.nonce =
                    Some(-((num_bigint::BigInt::from(1u8) << 130usize) + 17u8));
                if matches!(kind, early::CreateFailure::NegativeFeeAndNonce) {
                    config.funding.create.fee = Some((-1).into());
                }
            }
            early::CreateFailure::NegativeDeposit => (),
        }
        config.funding.reports.flags.set("info", info).unwrap();
        config.funding.reports.flags.set("debug", debug).unwrap();
    }
    if let Case::Early(which) = case {
        let mut debug = true;
        if let early::Case::RejectInitiator(r) | early::Case::RejectResponder(r) = which {
            info = r.info;
            debug = r.debug;
        }
        config.funding.reports.flags.set("info", info).unwrap();
        config.funding.reports.flags.set("debug", debug).unwrap();
    }
    let (mut b, mut bc) = node
        .start_channel_service(Request::Accept(Box::new(listener)), config.clone())
        .unwrap();
    let b_token = if info { Some(up(&mut bc).await) } else { None };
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
        reattach::before_open(b.handle.commands(), b_token.clone().unwrap()).await;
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
    let duplicate = if let Case::Registry(registry::Case::Duplicate(role)) = case {
        Some((role, setup.clone()))
    } else {
        None
    };
    let counted = admission.clone();
    let request = if matches!(case, Case::Admitted | Case::CreateFailure(..)) {
        admission
            .set_new_channel_limit(admission.admitted().unwrap() + 1)
            .unwrap();
        let owner = admission.admit_new().unwrap();
        assert_eq!(admission.admitted().unwrap(), 2);
        let mut setup = setup;
        if matches!(
            case,
            Case::CreateFailure(early::CreateFailure::NegativeDeposit, ..)
        ) {
            setup.terms.initiator_amount = 20.into();
            setup.terms.responder_amount = (-5).into();
            setup.terms.push_amount = 10.into();
            setup.terms.channel_reserve = 0.into();
        }
        Request::AdmittedConnect(Box::new(
            ae_node::channels::funding_service::opening::AdmittedConnect {
                address,
                temporary: [9; 32],
                connecting: opening::Connecting::from_admitted(setup, owner, Default::default())
                    .unwrap(),
                budget,
            },
        ))
    } else {
        Request::Connect(Box::new(Connect {
            address,
            temporary: [9; 32],
            setup,
            admission,
            budget,
            transport: Default::default(),
        }))
    };
    let (mut a, mut ac) = node.start_channel_service(request, config).unwrap();
    let a_token = if info { Some(up(&mut ac).await) } else { None };
    if let Case::CreateFailure(kind, info, debug) = case {
        early::create_failure(kind, info, debug, &mut a, &mut ac).await;
        b.stop();
        let _ = b.finish(deadline()).await;
        assert_eq!(counted.admitted().unwrap(), 0);
        return;
    }
    let request = signing(&mut ac, Tag::Create).await;
    if matches!(case, Case::Registry(_)) {
        registry::initial(node, &a.handle, &b.handle);
        registry::unfunded(node, &request);
    }
    if let Some((role, setup)) = duplicate {
        boxed_case(|| registry::duplicate(node, role, setup)).await;
        registry::initial(node, &a.handle, &b.handle);
        a.stop();
        b.stop();
        let _ = tokio::join!(a.finish(deadline()), b.finish(deadline()));
        return;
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
    if let Case::Early(early::Case::RejectInitiator(rejection)) = case {
        early::reject(&mut a, &mut ac, Tag::Create, rejection).await;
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
        reattach::existing(a.handle.commands(), ac.id(), a_token.as_ref().unwrap()).await;
    }
    let signed = sign(&request, network, false);
    if let Case::Reattach(reattach::Case::Signing(count)) = case {
        boxed_case(|| {
            reattach::sign_then_detach(
                a.handle.commands(),
                &mut ac,
                signed,
                a_token.as_ref().unwrap(),
                count,
            )
        })
        .await;
    } else if matches!(case, Case::Reattach(reattach::Case::LostSigner)) {
        drop(ac);
        let mut late = a
            .handle
            .commands()
            .submit_signature(Tag::Create, signed, deadline())
            .unwrap();
        assert!(matches!(
            a.finish(deadline()).await,
            Err(service::Error::Funding(
                ae_node::channels::funding_service::Error::ClientDisconnected
            ))
        ));
        assert!(matches!(
            late.wait(deadline()).await,
            Err(updates::CommandError::Closed)
        ));
        b.stop();
        let _ = b.finish(deadline()).await;
        return;
    } else {
        a.handle
            .commands()
            .submit_signature(Tag::Create, signed, deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
    }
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
        reattach::replace(
            which,
            a.handle.commands(),
            &mut ac,
            a_token.as_ref().unwrap(),
        )
        .await;
    }
    let request = signing(&mut bc, Tag::FundingCreated).await;
    if matches!(case, Case::Registry(_)) {
        registry::unfunded(node, &request);
    }
    if let Case::Early(early::Case::RejectResponder(rejection)) = case {
        early::reject(&mut b, &mut bc, Tag::FundingCreated, rejection).await;
        a.stop();
        let _ = a.finish(deadline()).await;
        return;
    }
    let a_token = a_token.unwrap();
    let b_token = b_token.unwrap();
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
        boxed_case(|| {
            registry::established(
                which,
                node,
                network,
                (a, b),
                (&mut ac, &mut bc),
                &a_token,
                registered_channel.unwrap(),
            )
        })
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
    let (ao, bo) =
        boxed_case(|| async { tokio::join!(a.finish(deadline()), b.finish(deadline())) }).await;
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
    if let Case::Reattach(reattach::Case::Ordered(count)) = case {
        boxed_case(|| reattach::ordered(node, ao, a.handle.commands(), ac, &a_token, count)).await;
        bo.session.shutdown().await;
    } else if matches!(case, Case::Reattach(reattach::Case::Handoff)) {
        reattach::resume(node, ao, a.handle.commands(), &mut ac, &a_token).await;
        bo.session.shutdown().await;
    } else {
        tokio::join!(ao.session.shutdown(), bo.session.shutdown());
    }
    if matches!(case, Case::Admitted) {
        assert_eq!(counted.admitted().unwrap(), 0);
    }
}
