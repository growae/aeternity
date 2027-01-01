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
    SharedPressure,
    Admission,
    StopWaiting,
    Shutdown,
    ClientLoss,
    ClientLossOpen,
    PeerLossOpen,
    QueuedExit(Pressure),
    ClientLossParked,
    OrderedLoss(usize),
    StopRecovery,
    Duplicate,
}
#[derive(Clone, Copy, PartialEq)]
pub enum Pressure {
    Slots,
    Died,
    Debug,
    Stop,
    ClientDrop,
    Rejected,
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
async fn restored_service_retries_a_queued_leave_and_reserves_both_exit_reports() {
    test(Case::QueuedExit(Pressure::Slots)).await
}
#[tokio::test]
async fn restored_service_preserves_exit_reports_when_client_holds_mailbox_bytes() {
    for stage in [Pressure::Died, Pressure::Debug] {
        test(Case::QueuedExit(stage)).await;
    }
}
#[tokio::test]
async fn restored_service_cancels_terminal_retries_without_free_mailbox_bytes() {
    for stage in [Pressure::Stop, Pressure::ClientDrop] {
        test(Case::QueuedExit(stage)).await;
    }
}
#[tokio::test]
async fn restored_service_retires_rejected_peer_before_terminal_byte_credits_return() {
    test(Case::QueuedExit(Pressure::Rejected)).await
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
async fn queued_exit(
    pressure: Pressure,
    handle: &node::Handle,
    binding: Binding,
    (mut restored, mut client): (ae_node::channels::restore::Restored, Receiver),
    token: Token,
    listener: Listener,
    (admission, budget): (&Admission, &Budget),
) {
    use ae_node::channels::client::{Error, ExitReason};

    let id = restored.owner.id();
    let (round, signed) = restored.state.latest_signed().unwrap();
    let raw = signed.encode();
    let state_hash = restored.state.hash();
    let hold = Payload::Info("hold".into());
    // The 31 placeholders and fsm_up fill the ordinary mailbox. Keep
    // channel_reestablished pending until the peer has sent leave and exited.
    let reason = "invalid_reestablish";
    let mut placeholders = vec![hold.clone(); 31];
    let keep = restored.reports.policy().log_keep;
    if pressure != Pressure::Slots {
        // Fill the mailbox independently of the history window. Each report
        // costs its tag and payload plus 256 bytes. Leave room up to the
        // chosen terminal stage, including the two copies of the signed state.
        let info = 256 + "info".len();
        let setup = 3 * info + 32 + "channel_reestablished".len() + "open".len();
        let signed = 2 * 256 + "update".len() + "leave".len() + 2 * raw.len();
        let died = if pressure == Pressure::Died {
            0
        } else {
            info + 64 + "normal".len()
        };
        let room = if pressure == Pressure::Rejected {
            // fsm_up, error and died. The debug snapshot must wait.
            info + 32 + 256 + "error".len() + reason.len() + info + 64 + reason.len()
        } else {
            setup + signed + died
        };
        let mut left = (16 << 20) - room - 15 * (info + "hold".len());
        for fill in &mut placeholders[15..] {
            let weight = left.min(1 << 20);
            *fill = Payload::Info("x".repeat(weight - info));
            left -= weight;
        }
        assert_eq!(left, 0);
        restored.reports.change_log_keep(0).unwrap();
    }
    for fill in &placeholders {
        assert!(
            restored
                .reports
                .report("info", fill.clone(), None, deadline())
                .await
                .unwrap()
        );
    }
    restored.reports.change_log_keep(keep).unwrap();
    let address = listener.local_addr();
    let mut request = Some(service::restored::Request {
        restored,
        peer: Peer::Accept(listener),
        token: token.clone(),
    });
    let mut config = service::restored::Config::default();
    let timeout = Duration::from_millis(100);
    config.updates.operation_timeout = timeout;
    let mut running = handle
        .start_restored_channel_service(&mut request, config)
        .unwrap();
    let mut peer = ae_channels::opening::reconnect::connect(
        address,
        binding,
        admission,
        budget.clone(),
        Default::default(),
        deadline(),
    )
    .await
    .unwrap();
    initial_funding::send(
        &peer.sender(),
        &codec::Message::ChannelReestablish(codec::Reestablish {
            chain_hash: &binding.chain,
            channel_id: &binding.channel,
            tx: if pressure == Pressure::Rejected {
                b"malformed"
            } else {
                &raw
            },
        }),
    )
    .await;
    if pressure == Pressure::Rejected {
        let held = client.recv(deadline()).await.unwrap();
        assert_eq!(held.message.info, hold);
        failure::peer_error(&mut peer, binding.channel, reason).await;
        assert!(matches!(
            peer.receive(deadline()).await,
            Err(ae_channels::opening::Error::Closed)
        ));
        peer.shutdown().await;
        assert!(matches!(
            running.finish(Instant::now() + timeout * 3).await,
            Err(service::Error::Timeout)
        ));
        assert!(
            handle
                .channel_by_role(binding.channel, ae_channels::noise::Role::Responder)
                .unwrap()
                .is_none()
        );
        drop(held);
        for fill in &placeholders[1..] {
            assert_eq!(&client.recv(deadline()).await.unwrap().message.info, fill);
        }
        up(&mut client, &token).await;
        failure::reported(&mut client, reason).await;
        assert_eq!(
            client.recv(deadline()).await.unwrap().message.info,
            Payload::Died(ExitReason::Error(reason.into()))
        );
        let Payload::Log(rows) = &client.recv(deadline()).await.unwrap().message.info else {
            panic!("missing rejection history")
        };
        assert_eq!(
            rows.iter()
                .take(3)
                .map(|r| (r.entry.operation.as_str(), r.entry.tag.as_str()))
                .collect::<Vec<_>>(),
            [("rpt", "error"), ("evt", "close"), ("rpt", "info")]
        );
        assert!(matches!(client.recv(deadline()).await, Err(Error::Closed)));
        let Err(service::Error::Reconnect(error)) = running.finish(deadline()).await else {
            panic!("expected rejection")
        };
        assert!(matches!(error.as_ref(), owner::Error::Validation(_)));
        return;
    }
    initial_funding::send(
        &peer.sender(),
        &codec::Message::Leave {
            channel_id: &binding.channel,
        },
    )
    .await;
    peer.shutdown().await;
    assert!(matches!(
        running.finish(Instant::now() + timeout * 2).await,
        Err(service::Error::Timeout)
    ));
    assert_eq!(running.handle.phase(), service::Phase::Reconnect);
    assert!(budget.available().0 < 8 << 20);

    // Release only channel_reestablished, open and update. The leave frame
    // returns its credits before the signed report waits for a client slot.
    let mut held = Vec::new();
    for _ in 0..3 {
        let item = client.recv(deadline()).await.unwrap();
        assert_eq!(item.message.info, hold);
        held.push(item);
    }
    within(async {
        while budget.available().0 != 8 << 20 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(matches!(
        running.finish(Instant::now() + timeout * 3).await,
        Err(service::Error::Timeout)
    ));
    assert_eq!(running.handle.phase(), service::Phase::Reconnect);
    assert!(running.handle.updates().is_none());

    // Free the slot for leave while retaining all byte permits. The reserved
    // exit slots cannot bypass the mailbox byte limit.
    held.push(client.recv(deadline()).await.unwrap());
    assert_eq!(held.last().unwrap().message.info, hold);
    if pressure != Pressure::Slots {
        assert!(
            matches!(
                running.finish(Instant::now() + timeout * 3).await,
                Err(service::Error::Timeout)
            ),
            "terminal delivery ended before any byte credits returned"
        );
        assert!(
            handle
                .channel_by_role(binding.channel, ae_channels::noise::Role::Responder)
                .unwrap()
                .is_none()
        );
        if pressure == Pressure::ClientDrop {
            drop(client);
            assert!(matches!(
                running.finish(deadline()).await,
                Ok(updates::Outcome::Stopped(_))
            ));
            return;
        }
        if pressure == Pressure::Stop {
            running.stop();
            assert!(matches!(
                running.finish(deadline()).await,
                Err(service::Error::Stopped)
            ));
            return;
        }
    }
    drop(held);
    let updates::Outcome::Stopped(stopped) = running.finish(deadline()).await.unwrap() else {
        panic!("queued leave must stop the restored service")
    };
    assert_eq!(
        stopped.reason,
        ae_node::channels::update_session::Stop::Leave
    );
    assert_eq!(stopped.channel, binding.channel);
    assert_eq!(stopped.round, round);
    assert_eq!(stopped.state_hash, state_hash);
    assert_eq!(running.handle.phase(), service::Phase::Finished);
    for fill in &placeholders[4..] {
        assert_eq!(&client.recv(deadline()).await.unwrap().message.info, fill);
    }
    up(&mut client, &token).await;
    reports(&mut client, &raw).await;
    let leave = client.recv(deadline()).await.unwrap().message;
    assert_eq!(leave.tag, "leave");
    assert_eq!(leave.channel, Some(binding.channel));
    assert_eq!(leave.notice, None);
    assert_eq!(leave.info, Payload::Signed(raw.as_slice().into()));
    assert_eq!(
        client.recv(deadline()).await.unwrap().message.info,
        Payload::Died(ExitReason::Atom("normal".into()))
    );
    let Payload::Log(rows) = &client.recv(deadline()).await.unwrap().message.info else {
        panic!("missing terminal debug history")
    };
    assert_eq!(
        rows.len(),
        if pressure == Pressure::Slots { 40 } else { 11 }
    );
    assert_eq!(
        rows.iter()
            .take(4)
            .map(|r| (r.entry.operation.as_str(), r.entry.tag.as_str()))
            .collect::<Vec<_>>(),
        [
            ("evt", "close"),
            ("rpt", "leave"),
            ("rcv", "leave"),
            ("rpt", "update")
        ]
    );
    assert!(matches!(client.recv(deadline()).await, Err(Error::Closed)));
    assert!(
        handle
            .channel_by_role(binding.channel, ae_channels::noise::Role::Responder)
            .unwrap()
            .is_none()
    );
    let (saved, _) = handle
        .restore_channel_session(id, token, deadline())
        .await
        .unwrap();
    assert_eq!(saved.state.hash(), state_hash);
    assert_eq!(saved.state.latest_signed().unwrap().1.encode(), raw);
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
    if matches!(case, Case::SharedPressure) {
        boxed_case(|| shared_pressure::run(handle, network, binding, ids[0], old)).await;
        return;
    }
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
    if let Case::QueuedExit(pressure) = case {
        drop((a, ac, query));
        boxed_case(|| {
            queued_exit(
                pressure,
                handle,
                binding,
                (b, bc),
                bt,
                listener,
                (&admission, &budget),
            )
        })
        .await;
        manager.shutdown().await;
        cache_retired(handle, binding.channel).await;
        assert_eq!(admission.admitted().unwrap(), 0);
        assert_eq!(budget.available(), (8 << 20, 8 << 20));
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
    if let Case::OrderedLoss(count) = case {
        transfer(network, &au, &bu, &mut ac, &mut bc).await;
        boxed_case(|| ordered_loss(count, handle, ar, &au, &commands, ac, at)).await;
        br.stop();
        terminal(&mut br).await;
        manager.shutdown().await;
        cache_retired(handle, binding.channel).await;
        return;
    }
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

// Both owners use the same chain, cache, worker pool and outgoing budget.
// A slow TCP reader on one channel must not reject the other's client cast.
mod shared_pressure {
    use super::*;
    use ae_channels::{
        noise::{Role, connection::Connection},
        opening::reconnect::Connecting,
        options::Value,
    };
    use ae_node::channels::{cache::Id, client::HistoryQuery};
    use tokio::{
        net::TcpSocket,
        time::{sleep, timeout_at},
    };

    #[tokio::test]
    async fn restored_shared_pressure_keeps_two_funded_owners_independent() {
        super::test(Case::SharedPressure).await;
    }

    async fn second_channel(
        handle: &node::Handle,
        network: &ae_protocol::NetworkProfile,
        chain: [u8; 32],
        old: Token,
    ) -> Id {
        let setup = Setup {
            chain_hash: chain,
            minimum_depth: Preference {
                strategy: Some(Strategy::Plain),
                value: Some(1.into()),
            },
            terms: Terms {
                initiator: payer().public_key().0,
                responder: responder().public_key().0,
                initiator_amount: 1_000_000_000_000_000u64.into(),
                responder_amount: 2_000_000_000_000_000u64.into(),
                push_amount: 0.into(),
                channel_reserve: 10.into(),
                lock_period: 2.into(),
            },
        };
        let admission = Admission::new(4, 4);
        let router = Router::new(Default::default()).unwrap();
        let budget = Budget::new(8 << 20, 8 << 20).unwrap();
        let manager = Manager::new(
            router.clone(),
            budget.clone(),
            Intake::new(4).unwrap(),
            Default::default(),
            Default::default(),
        )
        .unwrap();
        let listener = opening::Responder::listen(
            "127.0.0.1:0".parse().unwrap(),
            Initiator::Exact(payer().public_key().0),
            setup.clone(),
            &admission,
            &manager.handle(),
            &router,
            Default::default(),
        )
        .unwrap();
        let (a, b) = tokio::join!(
            opening::connect(
                listener.local_addr(),
                [11; 32],
                setup,
                &admission,
                budget,
                Default::default(),
                deadline()
            ),
            listener.wait(|_| async { panic!("fixed initiator") }, deadline())
        );
        let mut config = Config::default();
        config.create.fee = Some(100_000_000_000_000u64.into());
        let (mut a, mut ac) = handle
            .start_channel_funding(a.unwrap(), config.clone())
            .unwrap();
        let (mut b, mut bc) = handle.start_channel_funding(b.unwrap(), config).unwrap();
        let request = signing(&mut ac, Tag::Create).await;
        a.handle
            .submit_signature(SignTag::Create, sign(&request, network, false), deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        let request = signing(&mut bc, Tag::FundingCreated).await;
        let signed = sign(&request, network, true);
        b.handle
            .submit_signature(SignTag::FundingCreated, signed.clone(), deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        assert_eq!(
            transaction_report(&mut ac, "funding_signed").await,
            signed.encode()
        );
        assert_eq!(
            transaction_report(&mut bc, "funding_created").await,
            signed.encode()
        );
        mine(handle, Kind::Micro).await;
        mine(handle, Kind::Key).await;
        let (a, b) = tokio::join!(a.finish(deadline()), b.finish(deadline()));
        let (a, b) = (a.unwrap(), b.unwrap());
        let id = a.channel.cache().id();
        assert_eq!(
            id.channel,
            ae_execution::channels::channel_key(&signed).unwrap()
        );
        a.channel
            .cache()
            .change_token(old, deadline())
            .await
            .unwrap();
        tokio::join!(a.shutdown(), b.shutdown());
        manager.shutdown().await;
        cache_retired(handle, id.channel).await;
        id
    }

    const OUT: usize = 140_000;
    const IN: usize = 2 << 20;

    struct Waiting {
        service: service::Running,
        receiver: Receiver,
        peer: Connection,
        token: Token,
        state: Vec<u8>,
    }
    async fn restore(
        handle: &node::Handle,
        binding: Binding,
        id: Id,
        old: Token,
        budget: Budget,
        owner_id: u8,
    ) -> Waiting {
        let (restored, mut receiver) = handle
            .restore_channel_session(id, old, deadline())
            .await
            .unwrap();
        let state = restored.state.serialize(Default::default()).unwrap();
        let raw = restored.state.latest_signed().unwrap().1.encode();
        let listener = TcpSocket::new_v4().unwrap();
        listener.set_recv_buffer_size(4096).unwrap();
        listener.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let listener = listener.listen(1).unwrap();
        let mut options = restored.options.connection.clone();
        options.noise = Some(Value::List(vec![Value::Tuple(vec![
            Value::atom("tcp"),
            Value::List(vec![
                Value::Tuple(vec![Value::atom("sndbuf"), Value::integer(4096)]),
                Value::Tuple(vec![Value::atom("nodelay"), Value::atom("true")]),
            ]),
        ])]));
        let peer = Peer::ConnectConfigured(Box::new(owner::Connect {
            transport: Connecting::new(binding, &Admission::new(4, 4), Default::default()).unwrap(),
            host: "127.0.0.1".into(),
            port: listener.local_addr().unwrap().port().into(),
            options,
            budget,
        }));
        let token = Token::from_bytes([owner_id; 32]);
        let mut request = Some(service::restored::Request {
            restored,
            peer,
            token: token.clone(),
        });
        let service = handle
            .start_restored_channel_service(&mut request, Default::default())
            .unwrap();
        up(&mut receiver, &token).await;
        let (socket, _) = timeout_at(deadline(), listener.accept())
            .await
            .unwrap()
            .unwrap();
        let mut peer =
            Connection::handshake(socket, Role::Responder, b"", Default::default(), deadline())
                .await
                .unwrap();
        let first = peer.receive(deadline()).await.unwrap();
        assert!(
            matches!(first.message().unwrap(),codec::Message::ChannelReestablish(m) if m.channel_id==id.channel && m.tx==raw)
        );
        assert_eq!(service.handle.phase(), service::Phase::Reconnect);
        Waiting {
            service,
            receiver,
            peer,
            token,
            state,
        }
    }
    fn post(owner: &Waiting, byte: u8, end: Instant) -> updates::Ticket {
        owner
            .service
            .handle
            .commands()
            .message(
                None,
                Arc::from(responder().public_key().as_ref()),
                vec![byte; 65000].into(),
                end,
            )
            .unwrap()
    }
    async fn read(peer: &mut Connection, id: Id, byte: u8) {
        let frame = peer.receive(deadline()).await.unwrap();
        assert!(
            matches!(frame.message().unwrap(),codec::Message::Inband{channel_id,info,..} if channel_id==id.channel && info.len()==65000 && info.iter().all(|v|*v==byte))
        );
    }
    async fn sent(owner: &Waiting, count: usize) {
        let query = HistoryQuery::new(
            64,
            Some(vec!["snd".into()]),
            Some(vec!["inband_msg".into()]),
        )
        .unwrap();
        let updates::Reply::History(log) = owner
            .service
            .handle
            .commands()
            .history(query, deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap()
        else {
            panic!("history")
        };
        assert_eq!(log.entries().len(), count);
    }
    pub(super) async fn run(
        handle: &node::Handle,
        network: &ae_protocol::NetworkProfile,
        binding: Binding,
        first: Id,
        old: Token,
    ) {
        cache_retired(handle, first.channel).await;
        let second =
            boxed_case(|| second_channel(handle, network, binding.chain, old.clone())).await;
        assert_ne!(first.channel, second.channel);
        let budget = Budget::new(IN, OUT).unwrap();
        let (mut a, mut b) = tokio::join!(
            restore(handle, binding, first, old.clone(), budget.clone(), 61),
            restore(
                handle,
                Binding {
                    channel: second.channel,
                    ..binding
                },
                second,
                old,
                budget.clone(),
                62
            )
        );
        assert_ne!(a.service.handle.id(), b.service.handle.id());
        // Stop reading the first peer until a full frame remains in flight.
        let mut count = 0;
        for byte in 0..8 {
            post(&a, byte, deadline()).wait(deadline()).await.unwrap();
            count += 1;
            sleep(Duration::from_millis(30)).await;
            if budget.available().1 < 65000 {
                break;
            }
        }
        assert!(budget.available().1 < 65000);
        sent(&a, count).await;
        // An expired call on B must not log, send, or end the restored owner.
        let result = post(&b, 81, Instant::now() + Duration::from_millis(70))
            .wait(deadline())
            .await;
        assert!(
            matches!(result, Err(updates::CommandError::Timeout)),
            "pressure must honor the client deadline: {result:?}"
        );
        sent(&b, 0).await;
        let mut pending = post(&b, 82, deadline());
        tokio::select! {
            biased;
            result=pending.wait(deadline())=>panic!("premature second-channel reply: {result:?}"),
            _=async {while budget.available().1!=0{tokio::task::yield_now().await;}}=>(),
        }
        // The original command is already being handled. Client loss arrives
        // behind it and must not cancel its accepted send or affect A.
        drop(b.receiver);
        for byte in 0..count {
            read(&mut a.peer, first, byte as u8).await;
        }
        assert!(matches!(
            pending.wait(deadline()).await.unwrap(),
            updates::Reply::Done
        ));
        read(&mut b.peer, second, 82).await;
        assert!(
            matches!(b.service.finish(deadline()).await,Err(service::Error::Reconnect(error))
            if matches!(*error,owner::Error::ClientDisconnected))
        );
        assert!(b.peer.receive(deadline()).await.is_err());
        cache_retired(handle, second.channel).await;
        assert_eq!(a.service.handle.phase(), service::Phase::Reconnect);
        post(&a, 83, deadline()).wait(deadline()).await.unwrap();
        read(&mut a.peer, first, 83).await;
        sent(&a, count + 1).await;
        a.service.stop();
        assert!(matches!(
            a.service.finish(deadline()).await,
            Err(service::Error::Stopped)
        ));
        assert!(a.peer.receive(deadline()).await.is_err());
        cache_retired(handle, first.channel).await;
        for (id, token, state) in [(first, a.token, a.state), (second, b.token, b.state)] {
            let (restored, _) = handle
                .restore_channel_session(id, token, deadline())
                .await
                .unwrap();
            assert_eq!(restored.state.serialize(Default::default()).unwrap(), state);
        }
        within(async {
            while budget.available() != (IN, OUT) {
                tokio::task::yield_now().await;
            }
        })
        .await;
    }
}

#[tokio::test]
async fn restored_client_order_queued_calls_survive_until_the_monitor_event() {
    test(Case::OrderedLoss(1)).await
}
#[tokio::test]
async fn restored_client_order_full_mailbox_preserves_the_disconnect() {
    test(Case::OrderedLoss(31)).await
}

async fn ordered_loss(
    count: usize,
    handle: &node::Handle,
    mut resident: Resident,
    updates: &updates::Handle,
    commands: &updates::Commands,
    client: Receiver,
    token: Token,
) {
    use ae_channels::query::{Reply, Request};
    use ae_node::channels::client::{Attachment, Error as ClientError};
    use updates::{CommandError, Reply as Answer};
    park(updates, &mut resident).await;
    let original = client.id();
    let (candidate, _reports) = Attachment::new().unwrap();
    let mut competitor = commands
        .reconnect_client(candidate, token, deadline())
        .unwrap();
    let mut early: Vec<_> = (0..count)
        .map(|_| updates.query(Request::Round, 1024, deadline()).unwrap())
        .collect();
    if count == 31 {
        assert!(matches!(
            commands.query(Request::Round, 1024, deadline()),
            Err(CommandError::Capacity)
        ));
    }
    drop(client);
    let mut late = (count < 31).then(|| commands.query(Request::Round, 1024, deadline()).unwrap());
    resident.resume(handle, Default::default()).unwrap();
    let answer = competitor.wait(deadline()).await;
    assert!(
        matches!(&answer,Err(CommandError::Client(error)) if matches!(error.as_ref(),ClientError::ExistingClient(id) if *id==original)),
        "{answer:?}"
    );
    for ticket in &mut early {
        assert!(
            matches!(ticket.wait(deadline()).await.unwrap(), Answer::Query(Reply::Round(round)) if round==2u64.into())
        );
    }
    terminal(&mut resident).await;
    let Status::Failed(error) = resident.status() else {
        panic!("restored owner survived queued monitor loss")
    };
    assert!(matches!(
        error.as_ref(),
        service::Error::Updates(updates::Error::ClientDisconnected)
    ));
    if let Some(ticket) = &mut late {
        assert!(matches!(
            ticket.wait(deadline()).await,
            Err(CommandError::Closed)
        ));
    }
}
