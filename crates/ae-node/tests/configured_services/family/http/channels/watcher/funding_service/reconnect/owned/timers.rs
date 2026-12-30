use super::*;
use ae_channels::{
    noise::Role,
    timers::{Policy, Value},
};
use ae_node::channels::{
    client::{Event, ExitReason, HistoryValue},
    restore::Restored,
};
use std::collections::BTreeMap;

#[derive(Clone, Copy)]
pub enum Case {
    Timeout,
    Keep,
    Infinity,
    Rearm,
    Resume,
    Backpressure,
    QueuedTimeout(usize),
    QueuedDisconnect(usize),
    HistoryPressure,
    Ack,
    AckDisconnect(bool),
    Connect,
    ZeroKeep,
    Invalid(bool),
}
impl Case {
    pub fn configure(self, a: &mut Config, b: &mut Config) {
        for config in [&mut *a, &mut *b] {
            config.reports.flags.set("debug", true).unwrap();
            config.reports.log_keep = 64;
        }
        let state = match self {
            Self::Ack | Self::AckDisconnect(_) | Self::QueuedDisconnect(_) => "reestablish_init",
            Self::Connect => "awaiting_connect",
            _ => "awaiting_reestablish",
        };
        let config = if matches!(
            self,
            Self::Ack | Self::AckDisconnect(_) | Self::QueuedDisconnect(_) | Self::Connect
        ) {
            a
        } else {
            b
        };
        if matches!(self, Self::HistoryPressure) {
            config.reports.log_keep = 512;
        }
        let value = match self {
            Self::Infinity | Self::AckDisconnect(_) | Self::QueuedDisconnect(_) => Value::Infinity,
            Self::ZeroKeep => Value::Milliseconds(0.into()),
            Self::Invalid(false) => Value::Invalid,
            Self::Invalid(true) => Value::Milliseconds((-1).into()),
            Self::Rearm | Self::Resume | Self::HistoryPressure => Value::Milliseconds(1000.into()),
            Self::Keep | Self::Backpressure => Value::Milliseconds(30.into()),
            _ => Value::Milliseconds(100.into()),
        };
        config.timeouts = Policy::normalize(BTreeMap::from([(state.into(), value)])).unwrap();
        if let Self::AckDisconnect(debug) = self {
            config.reports.flags.set("debug", debug).unwrap();
        }
        config.reports.keep_running = Some(matches!(
            self,
            Self::Keep | Self::ZeroKeep | Self::AckDisconnect(_) | Self::QueuedDisconnect(_)
        ));
    }
}
async fn test(case: Case) {
    super::test(super::Case::Timer(case)).await;
}
#[tokio::test]
async fn restored_idle_expiry_preserves_timeout_close_history_and_normal_death() {
    test(Case::Timeout).await;
}
#[tokio::test]
async fn restored_keep_running_rearms_without_losing_its_listener_or_commands() {
    test(Case::Keep).await;
}
#[tokio::test]
async fn restored_infinity_waits_beyond_the_individual_operation_budget() {
    test(Case::Infinity).await;
}
#[tokio::test]
async fn restored_client_call_rearms_the_native_idle_timer() {
    test(Case::Rearm).await;
}
#[tokio::test]
async fn restored_retained_resume_preserves_the_absolute_idle_deadline() {
    test(Case::Resume).await;
}
#[tokio::test]
async fn restored_timeout_report_survives_repeated_operational_backpressure() {
    test(Case::Backpressure).await;
}
#[tokio::test]
async fn restored_exit_queue_preserves_died_and_debug_after_timeout() {
    test(Case::QueuedTimeout(30)).await;
}
#[tokio::test]
async fn restored_exit_queue_preserves_debug_after_timeout_and_died() {
    test(Case::QueuedTimeout(29)).await;
}
#[tokio::test]
async fn restored_exit_queue_preserves_died_and_debug_after_peer_disconnect() {
    test(Case::QueuedDisconnect(31)).await;
}
#[tokio::test]
async fn restored_exit_queue_preserves_debug_after_peer_disconnect_and_died() {
    test(Case::QueuedDisconnect(30)).await;
}

async fn queue_before_reconnect(restored: &mut Restored, count: usize) {
    for n in 0..count {
        assert!(
            restored
                .reports
                .report("info", Payload::Info(n.to_string()), None, deadline())
                .await
                .unwrap()
        );
    }
}
async fn drain_before_reconnect(client: &mut Receiver, count: usize, token: &Token) {
    for n in 0..count {
        assert_eq!(
            client.recv(deadline()).await.unwrap().message.info,
            Payload::Info(n.to_string())
        );
    }
    up(client, token).await;
}
#[tokio::test]
async fn restored_inband_history_pressure_preserves_idle_timeout_and_join() {
    test(Case::HistoryPressure).await;
}
#[tokio::test]
async fn restored_ack_wait_uses_the_reestablish_init_event_timer() {
    test(Case::Ack).await;
}
#[tokio::test]
async fn restored_initiator_peer_disconnect_before_ack_reports_native_close_and_retires() {
    for debug in [true, false] {
        test(Case::AckDisconnect(debug)).await;
    }
}
#[tokio::test]
async fn restored_noise_connect_is_interrupted_by_its_native_accept_timer() {
    test(Case::Connect).await;
}
#[tokio::test]
async fn restored_zero_keep_running_yields_to_joined_service_stop() {
    test(Case::ZeroKeep).await;
}
#[tokio::test]
async fn restored_invalid_and_negative_timers_preserve_initial_report_order() {
    for negative in [false, true] {
        test(Case::Invalid(negative)).await;
    }
}

fn owned(
    handle: &node::Handle,
    restored: Restored,
    peer: Peer,
    token: Token,
) -> (service::Handle, Resident) {
    let mut request = Some(service::restored::Request {
        restored,
        peer,
        token,
    });
    let mut config = service::restored::Config::default();
    config.updates.operation_timeout = Duration::from_millis(100);
    let running = handle
        .start_restored_channel_service(&mut request, config)
        .unwrap();
    let observed = running.handle.clone();
    let mut running = Some(running);
    (
        observed,
        handle.retain_channel_service(&mut running).unwrap(),
    )
}
async fn timeout_reports(client: &mut Receiver, state: &str) {
    assert_eq!(
        client.recv(deadline()).await.unwrap().message.info,
        Payload::Info("timeout".into())
    );
    assert_eq!(
        client.recv(deadline()).await.unwrap().message.info,
        Payload::Died(ExitReason::Atom("normal".into()))
    );
    let log = client.recv(deadline()).await.unwrap().message;
    let Payload::Log(log) = &log.info else {
        panic!("missing terminal history")
    };
    assert_eq!(log.iter().filter(|entry|matches!(entry.entry.value.as_ref(),HistoryValue::Event(Event::CloseTimeout(s))if s==state)).count(),1);
    assert!(matches!(
        client.recv(deadline()).await,
        Err(ae_node::channels::client::Error::Closed)
    ));
}
fn timeout_status(resident: &Resident, state: &str) {
    let Status::Failed(error) = resident.status() else {
        panic!("timeout did not terminate")
    };
    assert!(
        matches!(error.as_ref(),service::Error::Reconnect(error)if matches!(error.as_ref(),owner::Error::EventTimeout(s)if *s==state)),
        "{error:?}"
    );
}
pub(super) async fn run(
    case: Case,
    handle: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    binding: Binding,
    (a, b, mut ac, mut bc): (Restored, Restored, Receiver, Receiver),
) {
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
    let at = Token::from_bytes([42; 32]);
    let bt = Token::from_bytes([43; 32]);
    let peer = Peer::Connect {
        address,
        admission: admission.clone(),
        budget: budget.clone(),
        config: Default::default(),
    };
    if matches!(case, Case::AckDisconnect(_) | Case::QueuedDisconnect(_)) {
        drop(b);
        boxed_case(|| disconnect_before_ack(handle, listener, a, peer, at, &mut ac, case)).await;
        manager.shutdown().await;
        assert_eq!(admission.admitted().unwrap(), 0);
        cache_retired(handle, binding.channel).await;
        return;
    }
    if matches!(case, Case::Ack | Case::Connect) {
        drop(b);
        let stalled = if matches!(case, Case::Connect) {
            Some(tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap())
        } else {
            None
        };
        let peer = if let Some(socket) = &stalled {
            Peer::Connect {
                address: socket.local_addr().unwrap(),
                admission: admission.clone(),
                budget,
                config: Default::default(),
            }
        } else {
            peer
        };
        // Keep the connect I/O budget longer than the native accept timer.
        let mut request = Some(service::restored::Request {
            restored: a,
            peer,
            token: at.clone(),
        });
        let running = handle
            .start_restored_channel_service(&mut request, Default::default())
            .unwrap();
        let mut running = Some(running);
        let mut resident = handle.retain_channel_service(&mut running).unwrap();
        up(&mut ac, &at).await;
        let transport = if matches!(case, Case::Ack) {
            Some(listener.wait(deadline()).await.unwrap().0)
        } else {
            None
        };
        let socket = if let Some(stalled) = &stalled {
            Some(stalled.accept().await.unwrap().0)
        } else {
            None
        };
        terminal(&mut resident).await;
        let state = if matches!(case, Case::Ack) {
            "reestablish_init"
        } else {
            "awaiting_connect"
        };
        timeout_status(&resident, state);
        timeout_reports(&mut ac, state).await;
        drop(socket);
        if let Some(transport) = transport {
            transport.shutdown().await;
        }
        manager.shutdown().await;
        cache_retired(handle, binding.channel).await;
        return;
    }
    if matches!(case, Case::Resume) {
        drop(a);
        let mut recovery = handle
            .start_channel_recovery(b, Default::default(), deadline())
            .unwrap();
        let replay::Outcome::Recovered(b) = recovery.finish(deadline()).await.unwrap() else {
            panic!("recovery")
        };
        let commands = b.restored.commands(1 << 20);
        let id = b.restored.id();
        let mut running = handle
            .start_channel_reconnect(
                b,
                Peer::Accept(listener),
                bt.clone(),
                Default::default(),
                deadline(),
            )
            .unwrap();
        up(&mut bc, &bt).await;
        // FsmUp precedes token rotation and timer application. A completed
        // command establishes that the native waiting callback is active.
        commands
            .query(ae_channels::query::Request::Round, 1 << 20, deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        running.stop();
        let owner::Outcome::Interrupted { session, .. } = running.finish(deadline()).await.unwrap()
        else {
            panic!("stop lost owner")
        };
        let mut session = Some(*session);
        assert!(matches!(
            owner::Session::resume_retained(&mut session, Instant::now()),
            Err(owner::Error::Timeout)
        ));
        assert!(session.is_some());
        let failure = session
            .take()
            .unwrap()
            .resume(Instant::now())
            .err()
            .expect("expired resume");
        assert!(matches!(failure.error, owner::Error::Timeout));
        session = Some(failure.session);
        tokio::time::sleep(Duration::from_millis(1100)).await;
        let mut running = owner::Session::resume_retained(&mut session, deadline()).unwrap();
        assert!(session.is_none());
        assert!(matches!(
            running
                .finish(Instant::now() + Duration::from_millis(400))
                .await
                .unwrap(),
            owner::Outcome::Failed(owner::Error::EventTimeout("awaiting_reestablish"))
        ));
        timeout_reports(&mut bc, "awaiting_reestablish").await;
        assert!(id.is_some());
        assert!(
            commands
                .query(ae_channels::query::Request::Round, 1 << 20, deadline())
                .is_err()
        );
        manager.shutdown().await;
        cache_retired(handle, binding.channel).await;
        return;
    }
    let mut b = b;
    if let Case::QueuedTimeout(held) = case {
        drop(a);
        queue_before_reconnect(&mut b, held).await;
        let (_, mut resident) = owned(handle, b, Peer::Accept(listener), bt.clone());
        // FsmUp and timeout occupy the last ordinary slots. No client
        // reads may be needed to finish the listener and release its lease.
        terminal(&mut resident).await;
        timeout_status(&resident, "awaiting_reestablish");
        manager.shutdown().await;
        assert_eq!(admission.admitted().unwrap(), 0);
        cache_retired(handle, binding.channel).await;
        drain_before_reconnect(&mut bc, held, &bt).await;
        timeout_reports(&mut bc, "awaiting_reestablish").await;
        return;
    }
    if matches!(case, Case::Backpressure) {
        for _ in 0..31 {
            b.reports
                .report("info", Payload::Info("hold".into()), None, deadline())
                .await
                .unwrap();
        }
    }
    let (mut bh, mut br) = owned(handle, b, Peer::Accept(listener), bt.clone());
    if matches!(case, Case::Backpressure) {
        tokio::time::sleep(Duration::from_millis(450)).await;
        assert_eq!(bh.phase(), service::Phase::Reconnect);
        for _ in 0..31 {
            assert_eq!(
                bc.recv(deadline()).await.unwrap().message.info,
                Payload::Info("hold".into())
            );
        }
    }
    if !matches!(case, Case::Invalid(false)) {
        up(&mut bc, &bt).await;
    }
    if matches!(case, Case::HistoryPressure) {
        drop(a);
        boxed_case(|| full_history_timeout(&bh, &mut br, &mut bc)).await;
        manager.shutdown().await;
        assert_eq!(admission.admitted().unwrap(), 0);
        cache_retired(handle, binding.channel).await;
        return;
    }
    if let Case::Invalid(negative) = case {
        drop(a);
        terminal(&mut br).await;
        let Status::Failed(error) = br.status() else {
            panic!("invalid timer survived")
        };
        assert!(
            matches!(error.as_ref(),service::Error::Reconnect(error)if matches!(error.as_ref(),owner::Error::Timer(_)))
        );
        if negative {
            assert_eq!(
                bc.recv(deadline()).await.unwrap().message.info,
                Payload::Died(ExitReason::Exception(
                    "bad_action_from_state_function".into()
                ))
            );
        } else {
            assert!(matches!(
                bc.recv(deadline()).await,
                Err(ae_node::channels::client::Error::Closed)
            ));
        }
        manager.shutdown().await;
        cache_retired(handle, binding.channel).await;
        return;
    }
    if matches!(case, Case::ZeroKeep) {
        drop(a);
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert_eq!(bh.phase(), service::Phase::Reconnect);
        bh.stop();
        terminal(&mut br).await;
        manager.shutdown().await;
        cache_retired(handle, binding.channel).await;
        return;
    }
    if matches!(case, Case::Rearm) {
        tokio::time::sleep(Duration::from_millis(650)).await;
        bh.commands()
            .query(ae_channels::query::Request::Round, 1 << 20, deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(650)).await;
        assert_eq!(bh.phase(), service::Phase::Reconnect);
    }
    if matches!(case, Case::Timeout | Case::Rearm | Case::Backpressure) {
        drop(a);
        terminal(&mut br).await;
        timeout_status(&br, "awaiting_reestablish");
        timeout_reports(&mut bc, "awaiting_reestablish").await;
        manager.shutdown().await;
        cache_retired(handle, binding.channel).await;
        return;
    }
    tokio::time::sleep(Duration::from_millis(350)).await;
    assert_eq!(bh.phase(), service::Phase::Reconnect);
    bh.commands()
        .query(ae_channels::query::Request::Round, 1 << 20, deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    assert!(matches!(
        bc.recv(Instant::now() + Duration::from_millis(20)).await,
        Err(ae_node::channels::client::Error::Timeout)
    ));
    let (mut ah, mut ar) = owned(handle, a, peer, at.clone());
    up(&mut ac, &at).await;
    let au = active(&mut ah).await;
    let bu = active(&mut bh).await;
    transfer(network, &au, &bu, &mut ac, &mut bc).await;
    assert_eq!(
        handle
            .channel_by_role(binding.channel, Role::Responder)
            .unwrap()
            .unwrap()
            .id,
        bh.id()
    );
    ah.stop();
    bh.stop();
    terminal(&mut ar).await;
    terminal(&mut br).await;
    manager.shutdown().await;
    cache_retired(handle, binding.channel).await;
}

async fn disconnect_before_ack(
    handle: &node::Handle,
    listener: Listener,
    mut restored: Restored,
    peer: Peer,
    token: Token,
    client: &mut Receiver,
    case: Case,
) {
    let binding = listener.binding();
    let raw = restored.state.latest_signed().unwrap().1.encode();
    let (held, debug) = match case {
        Case::QueuedDisconnect(count) => (count, true),
        Case::AckDisconnect(debug) => (0, debug),
        _ => unreachable!(),
    };
    let (service, mut resident) = if held != 0 {
        queue_before_reconnect(&mut restored, held).await;
        owned(handle, restored, peer, token.clone())
    } else {
        let pair = super::start(
            handle,
            service::restored::Request {
                restored,
                peer,
                token: token.clone(),
            },
        );
        up(client, &token).await;
        pair
    };
    let (transport, frame) = listener.wait(deadline()).await.unwrap();
    let request = frame.message().unwrap();
    assert!(matches!(&request, codec::Message::ChannelReestablish(body)
        if body.chain_hash == binding.chain && body.channel_id == binding.channel && body.tx == raw));

    // Wait for the owner to finish the write and service a command in
    // reestablish_init before closing the peer. Its event timer is infinite.
    let updates::Reply::History(before) = service
        .commands()
        .history(
            ae_node::channels::client::HistoryQuery::new(64, None, None).unwrap(),
            deadline(),
        )
        .unwrap()
        .wait(deadline())
        .await
        .unwrap()
    else {
        panic!("missing reconnect history");
    };
    let sent = &before.entries()[0].entry;
    assert_eq!(
        (sent.operation.as_str(), sent.tag.as_str()),
        ("snd", "channel_reestablish")
    );
    let HistoryValue::Peer(message) = sent.value.as_ref() else {
        panic!("missing reestablishment request");
    };
    assert_eq!(message.message().unwrap(), request);
    drop(frame);
    transport.shutdown().await;
    terminal(&mut resident).await;
    let Status::Failed(error) = resident.status() else {
        panic!("waiting initiator survived peer disconnect")
    };
    assert!(
        matches!(error.as_ref(), service::Error::Reconnect(e)
        if matches!(e.as_ref(), owner::Error::Opening(ae_channels::opening::Error::Closed))),
        "{error:?}"
    );
    if held != 0 {
        cache_retired(handle, binding.channel).await;
        drain_before_reconnect(client, held, &token).await;
    }
    assert_eq!(
        client.recv(deadline()).await.unwrap().message.info,
        Payload::Died(ExitReason::Atom("disconnect".into()))
    );
    if debug {
        let report = client.recv(deadline()).await.unwrap().message;
        let Payload::Log(log) = &report.info else {
            panic!("missing disconnect history");
        };
        assert_eq!(log.len(), before.entries().len() + 2);
        let close = &log[0].entry;
        let down = &log[1].entry;
        assert_eq!(
            (close.operation.as_str(), close.tag.as_str()),
            ("evt", "close")
        );
        assert_eq!(
            *close.value,
            HistoryValue::Event(Event::CloseAtom("disconnect".into()))
        );
        assert_eq!(
            (down.operation.as_str(), down.tag.as_str()),
            ("rcv", "disconnect")
        );
        assert_eq!(*down.value, HistoryValue::Event(Event::PeerDisconnected));
        assert_eq!(&log[2..], before.entries());
    }
    assert!(matches!(
        client.recv(deadline()).await,
        Err(ae_node::channels::client::Error::Closed)
    ));
}

// A restored responder records outbound messages while waiting for a peer.
// Fit 256 distinct casts and the initial fsm_up report into exactly 16 MiB,
// well below the configured count. Each command rearms the idle timer.
async fn full_history_timeout(
    service: &service::Handle,
    resident: &mut Resident,
    client: &mut Receiver,
) {
    use ae_channels::codec;
    let to: Arc<[u8]> = Arc::from(payer().public_key().as_ref());
    let message = codec::Message::Inband {
        channel_id: &[0; 32],
        from: &[0; 32],
        to: &to,
        info: &[],
    };
    let overhead = codec::OwnedMessage::capture(&message, Default::default(), 1 << 20)
        .unwrap()
        .retained_bytes();
    let up = 256 + "info".len() + 32;
    for id in 0..=u8::MAX {
        let len = (1 << 16) - overhead - if id == 0 { up } else { 0 };
        assert!(len <= codec::MAX_INBAND_MESSAGE);
        service
            .commands()
            .message(None, to.clone(), vec![id; len].into(), deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
    }
    terminal(resident).await;
    timeout_status(resident, "awaiting_reestablish");
    assert_eq!(
        client.recv(deadline()).await.unwrap().message.info,
        Payload::Info("timeout".into())
    );
    assert_eq!(
        client.recv(deadline()).await.unwrap().message.info,
        Payload::Died(ExitReason::Atom("normal".into()))
    );
    let report = client.recv(deadline()).await.unwrap().message;
    let Payload::Log(entries) = &report.info else {
        panic!("missing timeout history")
    };
    // Only fsm_up and the first cast need to be evicted. The snapshot
    // precedes death and contains exactly one timeout report and close.
    assert_eq!(entries.len(), 257);
    assert_eq!(
        entries[0].entry.value.as_report().unwrap().info,
        Payload::Info("timeout".into())
    );
    assert!(
        matches!(entries[1].entry.value.as_ref(), HistoryValue::Event(Event::CloseTimeout(s)) if s == "awaiting_reestablish")
    );
    for (id, entry) in (1..=u8::MAX).rev().zip(&entries[2..]) {
        let HistoryValue::Peer(peer) = entry.entry.value.as_ref() else {
            panic!("expected retained message")
        };
        assert_eq!(entry.entry.operation, "snd");
        assert!(
            matches!(peer.message().unwrap(), codec::Message::Inband { info, .. } if info.first() == Some(&id))
        );
    }
    assert!(matches!(
        client.recv(deadline()).await,
        Err(ae_node::channels::client::Error::Closed)
    ));
}
