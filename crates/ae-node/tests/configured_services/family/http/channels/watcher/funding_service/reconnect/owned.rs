use super::*;
#[path = "owned/peer_cast.rs"]
mod peer_cast;
#[path = "owned/prepeer.rs"]
mod prepeer;
#[path = "owned/timers.rs"]
mod timers;
use ae_node::channels::{
    registry::{Resident, Status},
    service, update_service as updates,
};
#[derive(Clone, Copy)]
pub enum Case {
    Prepeer(bool),
    PeerCast(peer_cast::Case),
    Timer(timers::Case),
    Pair,
    Admission,
    StopWaiting,
    Shutdown,
    ClientLoss,
    ClientLossOpen,
    PeerLossOpen,
    ClientLossParked,
    StopRecovery,
    Duplicate,
}
async fn test(case: Case) {
    super::super::run(super::super::Case::Reconnect(super::Case::Owned(case))).await;
}
#[tokio::test]
async fn restored_service_carries_commands_recovery_registry_and_signed_updates() {
    test(Case::Pair).await
}
#[tokio::test]
async fn rejected_restored_admission_keeps_cache_state_listener_token_and_receipts() {
    test(Case::Admission).await
}
#[tokio::test]
async fn runtime_owns_waiting_restored_listener_after_all_resident_handles_drop() {
    test(Case::StopWaiting).await
}
#[tokio::test]
async fn node_shutdown_joins_restored_recovery_and_pending_listener_owners() {
    test(Case::Shutdown).await
}
#[tokio::test]
async fn restarted_waiting_responder_preserves_native_fatal_client_loss() {
    test(Case::ClientLoss).await
}
#[tokio::test]
async fn restarted_open_channel_preserves_native_fatal_client_loss() {
    test(Case::ClientLossOpen).await
}
#[tokio::test]
async fn restarted_open_responder_honors_peer_loss_even_when_keep_running() {
    test(Case::PeerLossOpen).await
}
#[tokio::test]
async fn restarted_open_channel_detects_client_loss_while_parked_on_resume() {
    test(Case::ClientLossParked).await
}
#[tokio::test]
async fn stopped_restored_replay_retires_under_client_report_backpressure() {
    test(Case::StopRecovery).await
}
#[tokio::test]
async fn restored_duplicate_registration_keeps_the_original_owner_and_native_badarg() {
    test(Case::Duplicate).await
}
async fn park(updates: &updates::Handle, resident: &mut Resident) {
    updates
        .handoff(deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let until = deadline();
    while matches!(resident.status(), Status::Running) {
        resident.changed(until).await.unwrap();
    }
    assert!(matches!(resident.status(), Status::Handoff));
}
async fn terminal(resident: &mut Resident) {
    loop {
        match resident.status() {
            Status::Failed(_) | Status::Stopped(_) => return,
            _ => (),
        };
        resident.changed(deadline()).await.unwrap();
    }
}
async fn active(handle: &mut service::Handle) -> updates::Handle {
    tokio::time::timeout_at(deadline(), async {
        loop {
            if let Some(updates) = handle.updates() {
                return updates;
            }
            assert!(!matches!(
                handle.phase(),
                service::Phase::Finished | service::Phase::Handoff
            ));
            handle.changed().await.unwrap();
        }
    })
    .await
    .unwrap()
}
async fn cache_retired(handle: &node::Handle, channel: [u8; 32]) {
    tokio::time::timeout_at(deadline(), async {
        loop {
            let status = handle
                .channel_cache_status(channel, deadline())
                .await
                .unwrap();
            if status.state.in_ram.is_empty() {
                assert_eq!(status.state.on_disk.len(), 2);
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}
async fn transfer(
    network: &ae_protocol::NetworkProfile,
    a: &updates::Handle,
    b: &updates::Handle,
    ac: &mut Receiver,
    bc: &mut Receiver,
) {
    a.update(
        update_service::transfer(),
        ae_node::channels::updates::Block::Hash(ae_types::Hash256::ZERO),
        deadline(),
    )
    .unwrap()
    .wait(deadline())
    .await
    .unwrap();
    let request = signing(ac, Tag::Update).await;
    a.submit_signature(Tag::Update, sign(&request, network, false), deadline())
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
    update_service::open(a, 2).await;
    update_service::open(b, 2).await;
}
async fn admission_retry(
    handle: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    (a, b, mut ac, mut bc): (
        ae_node::channels::restore::Restored,
        ae_node::channels::restore::Restored,
        Receiver,
        Receiver,
    ),
    (peer, listener): (Peer, Listener),
    (at, bt): (Token, Token),
    (commands, bcommands): (&updates::Commands, &updates::Commands),
    mut query: updates::Ticket,
) {
    let state = a.state.clone();
    let id = a.id();
    let mut request = Some(service::restored::Request {
        restored: a,
        peer,
        token: at.clone(),
    });
    let mut config = service::restored::Config::default();
    config.updates.operation_timeout = Duration::ZERO;
    assert!(matches!(
        handle.start_restored_channel_service(&mut request, config),
        Err(service::Error::Configuration)
    ));
    let mut config = service::restored::Config::default();
    config.recovery.maximum_pages = 0;
    assert!(
        matches!(handle.start_restored_channel_service(&mut request,config),Err(service::Error::Recovery(error))if matches!(*error,replay::Error::Configuration))
    );
    let service::restored::Request {
        restored: a,
        peer,
        token,
    } = request.take().unwrap();
    assert!(token.matches(&at));
    assert_eq!(a.id(), id);
    assert!(Arc::ptr_eq(&state, &a.state));
    assert_eq!(a.pending_inputs(), 1);
    let mut ar = handle
        .start_channel_recovery(a, Default::default(), deadline())
        .unwrap();
    let mut br = handle
        .start_channel_recovery(b, Default::default(), deadline())
        .unwrap();
    let replay::Outcome::Recovered(a) = ar.finish(deadline()).await.unwrap() else {
        panic!("Alice recovery")
    };
    let replay::Outcome::Recovered(b) = br.finish(deadline()).await.unwrap() else {
        panic!("Bob recovery")
    };
    assert!(matches!(
        query.wait(Instant::now() + Duration::from_millis(5)).await,
        Err(updates::CommandError::Timeout)
    ));
    let address = listener.local_addr();
    let state = b.restored.state.clone();
    let id = b.restored.id();
    let mut request = Some(owner::Start {
        recovered: b,
        peer: Peer::Accept(listener),
        token: bt.clone(),
    });
    assert!(matches!(
        handle.start_channel_reconnect_retained(
            &mut request,
            owner::Config {
                maximum_postponed: 0,
                ..Default::default()
            },
            deadline()
        ),
        Err(owner::Error::Configuration)
    ));
    let owner::Start {
        recovered: b,
        peer: accept,
        token,
    } = request.take().unwrap();
    assert!(Arc::ptr_eq(&state, &b.restored.state));
    assert_eq!(b.restored.id(), id);
    assert!(token.matches(&bt));
    let failure = match handle.start_channel_reconnect(
        b,
        accept,
        token,
        Default::default(),
        Instant::now(),
    ) {
        Err(failure) => failure,
        Ok(_) => panic!("expired reconnect accepted"),
    };
    assert!(matches!(failure.error, owner::Error::Timeout));
    let owner::Start {
        recovered: b,
        peer: accept,
        token,
    } = failure.start;
    assert!(Arc::ptr_eq(&state, &b.restored.state));
    assert_eq!(b.restored.id(), id);
    assert!(token.matches(&bt));
    assert!(matches!(&accept,Peer::Accept(listener)if listener.local_addr()==address));
    let mut br = handle
        .start_channel_reconnect(b, accept, token, Default::default(), deadline())
        .unwrap();
    up(&mut bc, &bt).await;
    assert!(
        matches!(bcommands.query(ae_channels::query::Request::Round,1<<20,deadline()).unwrap().wait(deadline()).await.unwrap(),updates::Reply::Query(ae_channels::query::Reply::Round(round))if round==1u64.into())
    );
    let mut ar = handle
        .start_channel_reconnect(a, peer, at.clone(), Default::default(), deadline())
        .unwrap();
    up(&mut ac, &at).await;
    let a = connected(&mut ar).await;
    let b = connected(&mut br).await;
    let a = handle
        .resume_channel_updates(
            updates::Handoff {
                session: *a,
                reason: updates::Reason::Requested,
            },
            Default::default(),
        )
        .unwrap();
    let b = handle
        .resume_channel_updates(
            updates::Handoff {
                session: *b,
                reason: updates::Reason::Requested,
            },
            Default::default(),
        )
        .unwrap();
    assert!(
        matches!(query.wait(deadline()).await.unwrap(),updates::Reply::Query(ae_channels::query::Reply::Round(round))if round==1u64.into())
    );
    transfer(network, &a.handle, &b.handle, &mut ac, &mut bc).await;
    assert!(
        matches!(commands.query(ae_channels::query::Request::Round,1<<20,deadline()).unwrap().wait(deadline()).await.unwrap(),updates::Reply::Query(ae_channels::query::Reply::Round(round))if round==2u64.into())
    );
    update_service::finish(a, b, 2).await;
}
fn start(
    handle: &node::Handle,
    request: service::restored::Request,
) -> (service::Handle, Resident) {
    let mut request = Some(request);
    let running = handle
        .start_restored_channel_service(&mut request, Default::default())
        .unwrap();
    assert!(request.is_none());
    let service = running.handle.clone();
    assert!(service.funding().is_none());
    let mut running = Some(running);
    let resident = handle.retain_channel_service(&mut running).unwrap();
    assert!(running.is_none());
    (service, resident)
}
pub(super) async fn run(
    case: Case,
    handle: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    binding: Binding,
    ids: [ae_node::channels::cache::Id; 2],
    old: Token,
    blocker: Option<(
        ae_node::channels::client::Session,
        ae_node::channels::registry::Id,
    )>,
) {
    let (mut a, mut ac) = handle
        .restore_channel_session(ids[0], old.clone(), deadline())
        .await
        .unwrap();
    let (b, mut bc) = handle
        .restore_channel_session(ids[1], old.clone(), deadline())
        .await
        .unwrap();
    if matches!(case, Case::PeerLossOpen) {
        assert_eq!(b.reports.policy().keep_running, Some(true));
    }
    if let Case::Prepeer(connected) = case {
        prepeer::run(connected, handle, binding, (a, b, ac, bc)).await;
        return;
    }
    if let Case::PeerCast(case) = case {
        peer_cast::run(case, handle, network, binding, (a, b, ac, bc)).await;
        return;
    }
    if let Case::Timer(case) = case {
        timers::run(case, handle, network, binding, (a, b, ac, bc)).await;
        return;
    }
    let commands = a.commands(1 << 20);
    let bcommands = b.commands(1 << 20);
    let mut query = commands
        .query(ae_channels::query::Request::Round, 1 << 20, deadline())
        .unwrap();
    let state = a.state.clone();
    if matches!(case, Case::Admission) {
        let mut owner = Some(a);
        assert!(matches!(
            handle.start_channel_recovery_retained(
                &mut owner,
                replay::Config {
                    maximum_entries: 0,
                    ..Default::default()
                },
                deadline()
            ),
            Err(replay::Error::Configuration)
        ));
        a = owner.take().unwrap();
        assert!(Arc::ptr_eq(&state, &a.state));
        assert_eq!(a.pending_inputs(), 1);
        let failure = match handle.start_channel_recovery(a, Default::default(), Instant::now()) {
            Err(failure) => failure,
            Ok(_) => panic!("expired recovery accepted"),
        };
        assert!(matches!(failure.error, replay::Error::Timeout));
        a = failure.restored;
        assert!(Arc::ptr_eq(&state, &a.state));
        assert_eq!(a.pending_inputs(), 1);
    }
    let admission = Admission::new(8, 8);
    let router = Router::new(Default::default()).unwrap();
    let budget = Budget::new(8 << 20, 8 << 20).unwrap();
    let manager = Manager::new(
        router.clone(),
        budget.clone(),
        Intake::new(8).unwrap(),
        Default::default(),
        Default::default(),
    )
    .unwrap();
    let listener = Listener::listen(
        "127.0.0.1:0".parse().unwrap(),
        binding,
        &admission,
        &manager.handle(),
        &router,
    )
    .unwrap();
    let address = listener.local_addr();
    let peer = Peer::Connect {
        address,
        admission: admission.clone(),
        budget: budget.clone(),
        config: Default::default(),
    };
    let at = Token::from_bytes([32; 32]);
    let bt = Token::from_bytes([33; 32]);
    if matches!(case, Case::Admission) {
        admission_retry(
            handle,
            network,
            (a, b, ac, bc),
            (peer, listener),
            (at, bt),
            (&commands, &bcommands),
            query,
        )
        .await;
        manager.shutdown().await;
        cache_retired(handle, binding.channel).await;
        return;
    }
    if matches!(case, Case::StopRecovery) {
        let tx = chain_events::onchain(
            network,
            2,
            Operation::Deposit {
                channel: binding.channel,
                from: payer().public_key(),
                amount: 1.into(),
                state_hash: [2; 32],
                round: 2.into(),
            },
            true,
        );
        mine(handle, Kind::Key).await;
        admit(handle, tx).await;
        mine(handle, Kind::Micro).await;
        for _ in 0..32 {
            a.reports
                .report("info", Payload::Info("hold".into()), None, deadline())
                .await
                .unwrap();
        }
        let mut request = Some(service::restored::Request {
            restored: a,
            peer,
            token: at,
        });
        let mut config = service::restored::Config::default();
        config.updates.operation_timeout = Duration::from_millis(100);
        let running = handle
            .start_restored_channel_service(&mut request, config)
            .unwrap();
        let observed = running.handle.clone();
        let mut running = Some(running);
        let mut resident = handle.retain_channel_service(&mut running).unwrap();
        assert!(matches!(
            resident
                .changed(Instant::now() + Duration::from_millis(20))
                .await,
            Err(service::Error::Timeout)
        ));
        assert_eq!(observed.phase(), service::Phase::Recovery);
        observed.stop();
        terminal(&mut resident).await;
        assert_eq!(observed.phase(), service::Phase::Finished);
        assert!(query.wait(deadline()).await.is_err());
        drop((b, listener));
        manager.shutdown().await;
        cache_retired(handle, binding.channel).await;
        return;
    }
    let (mut bh, mut br) = start(
        handle,
        service::restored::Request {
            restored: b,
            peer: Peer::Accept(listener),
            token: bt.clone(),
        },
    );
    if matches!(case, Case::Shutdown) {
        drop(a);
        handle.request_shutdown();
        terminal(&mut br).await;
        assert_eq!(bh.phase(), service::Phase::Finished);
        assert!(matches!(
            handle.channel_by_role(binding.channel, ae_channels::noise::Role::Responder),
            Err(ae_node::channels::registry::Error::Closed)
        ));
        manager.shutdown().await;
        return;
    }
    up(&mut bc, &bt).await;
    assert_eq!(bh.phase(), service::Phase::Reconnect);
    if matches!(case, Case::StopWaiting | Case::ClientLoss) {
        drop(a);
        if matches!(case, Case::ClientLoss) {
            drop(bc);
            terminal(&mut br).await;
            let Status::Failed(error) = br.status() else {
                panic!("restarted client loss survived")
            };
            assert!(
                matches!(error.as_ref(),service::Error::Reconnect(error)if matches!(error.as_ref(),owner::Error::ClientDisconnected))
            );
        } else {
            drop(br);
            bh.stop();
            tokio::time::timeout_at(deadline(), async {
                while bh.phase() != service::Phase::Finished {
                    bh.changed().await.unwrap();
                }
            })
            .await
            .unwrap();
        }
        assert_eq!(bh.phase(), service::Phase::Finished);
        assert!(matches!(
            bcommands.query(ae_channels::query::Request::Round, 1 << 20, deadline()),
            Err(updates::CommandError::Closed)
        ));
        manager.shutdown().await;
        cache_retired(handle, binding.channel).await;
        return;
    }
    let mut rejection = bcommands
        .reject_signature(Tag::Create, 42, deadline())
        .unwrap();
    assert!(matches!(
        rejection
            .wait(Instant::now() + Duration::from_millis(5))
            .await,
        Err(updates::CommandError::Timeout)
    ));
    bcommands
        .query(ae_channels::query::Request::Round, 1 << 20, deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    assert!(matches!(
        bcommands
            .update(
                update_service::transfer(),
                ae_node::channels::updates::Block::Hash(ae_types::Hash256::ZERO),
                deadline()
            )
            .unwrap()
            .wait(deadline())
            .await,
        Err(updates::CommandError::UnknownRequest)
    ));
    let (mut ah, mut ar) = start(
        handle,
        service::restored::Request {
            restored: a,
            peer,
            token: at.clone(),
        },
    );
    up(&mut ac, &at).await;
    if matches!(case, Case::Duplicate) {
        terminal(&mut br).await;
        let Status::Failed(error) = br.status() else {
            panic!("duplicate did not fail")
        };
        assert!(
            matches!(error.as_ref(),service::Error::Reconnect(error)if matches!(error.as_ref(),owner::Error::Registry(ae_node::channels::registry::Error::Duplicate)))
        );
        assert_eq!(
            bc.recv(deadline()).await.unwrap().message.info,
            Payload::Info("channel_reestablished".into())
        );
        assert_eq!(
            bc.recv(deadline()).await.unwrap().message.info,
            Payload::Died(ae_node::channels::client::ExitReason::Exception(
                "badarg".into()
            ))
        );
        let (reports, id) = blocker.unwrap();
        assert_eq!(
            handle
                .channel_by_role(binding.channel, ae_channels::noise::Role::Responder)
                .unwrap()
                .unwrap()
                .id,
            id
        );
        drop(reports);
        ah.stop();
        terminal(&mut ar).await;
        manager.shutdown().await;
        cache_retired(handle, binding.channel).await;
        return;
    }
    let au = active(&mut ah).await;
    let bu = active(&mut bh).await;
    assert!(
        matches!(query.wait(deadline()).await.unwrap(),updates::Reply::Query(ae_channels::query::Reply::Round(round))if round==1u64.into())
    );
    rejection.wait(deadline()).await.unwrap();
    assert!(
        handle
            .channel_by_role(binding.channel, ae_channels::noise::Role::Initiator)
            .unwrap()
            .is_none()
    );
    assert!(
        handle
            .channel_by_account(binding.channel, payer().public_key().0)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        handle
            .channel_by_role(binding.channel, ae_channels::noise::Role::Responder)
            .unwrap()
            .unwrap()
            .id,
        bh.id()
    );
    assert_eq!(
        handle
            .channel_by_account(binding.channel, responder().public_key().0)
            .unwrap()
            .unwrap()
            .id,
        bh.id()
    );
    if matches!(case, Case::PeerLossOpen) {
        // A restored open channel has not completed a fresh funding
        // signature. The native client_may_disconnect flag remains false.
        let raw = state.latest_signed().unwrap().1.encode();
        reports(&mut bc, &raw).await;
        ah.stop();
        terminal(&mut ar).await;
        terminal(&mut br).await;
        let Status::Failed(error) = br.status() else {
            panic!("restarted responder survived peer loss")
        };
        assert!(matches!(
            error.as_ref(),
            service::Error::Updates(updates::Error::PeerClosed)
        ));
        assert_eq!(
            bc.recv(deadline()).await.unwrap().message.info,
            Payload::Died(ae_node::channels::client::ExitReason::Atom(
                "disconnect".into()
            ))
        );
    } else if matches!(case, Case::ClientLossOpen | Case::ClientLossParked) {
        let parked = matches!(case, Case::ClientLossParked);
        if parked {
            park(&au, &mut ar).await;
        }
        // A parked dispatcher cannot observe the client monitor until resume.
        drop(ac);
        if parked {
            ar.resume(handle, Default::default()).unwrap();
        }
        terminal(&mut ar).await;
        let Status::Failed(error) = ar.status() else {
            panic!("restarted client loss survived")
        };
        assert!(matches!(
            error.as_ref(),
            service::Error::Updates(updates::Error::ClientDisconnected)
        ));
    } else {
        transfer(network, &au, &bu, &mut ac, &mut bc).await;
        park(&au, &mut ar).await;
        ar.resume(handle, Default::default()).unwrap();
        assert!(
            matches!(commands.query(ae_channels::query::Request::Round,1<<20,deadline()).unwrap().wait(deadline()).await.unwrap(),updates::Reply::Query(ae_channels::query::Reply::Round(round))if round==2u64.into())
        );
        ah.stop();
        terminal(&mut ar).await;
    }
    if !matches!(case, Case::PeerLossOpen) {
        br.stop();
        terminal(&mut br).await;
    }
    assert!(
        handle
            .channel_by_role(binding.channel, ae_channels::noise::Role::Responder)
            .unwrap()
            .is_none()
    );
    manager.shutdown().await;
    cache_retired(handle, binding.channel).await;
}
