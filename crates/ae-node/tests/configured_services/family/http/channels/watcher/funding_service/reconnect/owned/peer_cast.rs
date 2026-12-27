use super::*;
use ae_channels::{
    noise::{Role, connection::Connection, session},
    timers::{Policy, Value},
};
use ae_node::channels::{adjustment, restore::Restored, update_session::Phase, updates::Block};
use std::collections::BTreeMap;

#[derive(Clone, Copy)]
pub enum Operation {
    Update,
    Deposit,
    Withdraw,
    Mutual,
    Leave,
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum ConnectionTiming {
    Pending,
    DuringApproval,
    AfterApproval,
}
#[derive(Clone, Copy)]
pub struct Case {
    initiator: bool,
    timing: ConnectionTiming,
    operation: Operation,
}
impl Case {
    pub fn configure(self, a: &mut Config, b: &mut Config) {
        let config = if self.initiator { a } else { b };
        config.reports.log_keep = 128;
        if self.closes_on_connect() {
            config.reports.flags.set("debug", true).unwrap();
        }
        config.reports.keep_running = Some(false);
        config.timeouts = Policy::normalize(BTreeMap::from([(
            self.state().into(),
            Value::Milliseconds(500.into()),
        )]))
        .unwrap();
    }
    fn closes_on_connect(self) -> bool {
        self.initiator
            && self.timing != ConnectionTiming::Pending
            && matches!(
                self.operation,
                Operation::Deposit | Operation::Withdraw | Operation::Mutual
            )
    }
    fn state(self) -> &'static str {
        match self.operation {
            Operation::Update => "awaiting_update_ack",
            Operation::Deposit => "dep_half_signed",
            Operation::Withdraw => "wdraw_half_signed",
            Operation::Mutual => "mutual_closing",
            Operation::Leave => "awaiting_leave_ack",
        }
    }
    fn phase(self) -> Phase {
        match self.operation {
            Operation::Update => Phase::AwaitingAck,
            Operation::Deposit | Operation::Withdraw => Phase::AdjustmentHalf,
            Operation::Mutual => Phase::MutualClosing,
            Operation::Leave => Phase::AwaitingLeaveAck,
        }
    }
    fn tag(self) -> Tag {
        match self.operation {
            Operation::Update => Tag::Update,
            Operation::Deposit => Tag::Deposit,
            Operation::Withdraw => Tag::Withdraw,
            Operation::Mutual => Tag::Shutdown,
            Operation::Leave => unreachable!(),
        }
    }
    fn message(self) -> &'static str {
        match self.operation {
            Operation::Update => "update",
            Operation::Deposit => "deposit_created",
            Operation::Withdraw => "withdraw_created",
            Operation::Mutual => "shutdown",
            Operation::Leave => "leave",
        }
    }
}
macro_rules! case {
    ($name:ident,$initiator:expr,$operation:ident) => {
        case!($name, $initiator, $operation, AfterApproval);
    };
    ($name:ident,$initiator:expr,$operation:ident,$timing:ident) => {
        #[tokio::test]
        async fn $name() {
            super::test(super::Case::PeerCast(Case {
                initiator: $initiator,
                timing: ConnectionTiming::$timing,
                operation: Operation::$operation,
            }))
            .await;
        }
    };
}
case!(
    prepeer_cast_initiator_update_preserves_half_signature_order_and_timeout,
    true,
    Update
);
case!(
    prepeer_cast_initiator_deposit_times_out_while_connecting,
    true,
    Deposit,
    Pending
);
case!(
    prepeer_cast_initiator_deposit_defers_connection_until_approval,
    true,
    Deposit,
    DuringApproval
);
case!(
    prepeer_cast_initiator_deposit_closes_on_late_connection,
    true,
    Deposit
);
case!(
    prepeer_cast_initiator_withdraw_times_out_while_connecting,
    true,
    Withdraw,
    Pending
);
case!(
    prepeer_cast_initiator_withdraw_defers_connection_until_approval,
    true,
    Withdraw,
    DuringApproval
);
case!(
    prepeer_cast_initiator_withdraw_closes_on_late_connection,
    true,
    Withdraw
);
case!(
    prepeer_cast_initiator_shutdown_times_out_while_connecting,
    true,
    Mutual,
    Pending
);
case!(
    prepeer_cast_initiator_shutdown_defers_connection_until_approval,
    true,
    Mutual,
    DuringApproval
);
case!(
    prepeer_cast_initiator_shutdown_closes_on_late_connection,
    true,
    Mutual
);
case!(
    prepeer_cast_initiator_leave_reaches_its_native_timeout,
    true,
    Leave
);
case!(
    prepeer_cast_responder_update_discards_absent_send_and_reestablishes,
    false,
    Update
);
case!(
    prepeer_cast_responder_deposit_discards_absent_send_and_reestablishes,
    false,
    Deposit
);
case!(
    prepeer_cast_responder_withdraw_discards_absent_send_and_reestablishes,
    false,
    Withdraw
);
case!(
    prepeer_cast_responder_shutdown_discards_absent_send_and_reestablishes,
    false,
    Mutual
);
case!(
    prepeer_cast_responder_leave_reaches_its_native_timeout,
    false,
    Leave
);
async fn state(commands: &updates::Commands) -> BTreeMap<&'static str, String> {
    let updates::Reply::Query(ae_channels::query::Reply::OffchainState(reply)) = commands
        .query(
            ae_channels::query::Request::OffchainState,
            1 << 20,
            deadline(),
        )
        .unwrap()
        .wait(deadline())
        .await
        .unwrap()
    else {
        panic!("query");
    };
    reply
}
async fn phase(updates: &updates::Handle, phase: Phase) {
    tokio::time::timeout_at(deadline(), async {
        while updates.status().phase != phase {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}
pub(super) async fn run(
    case: Case,
    handle: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    binding: Binding,
    (a, b, ac, bc): (Restored, Restored, Receiver, Receiver),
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
    let raw_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let listener = Listener::listen(
        "127.0.0.1:0".parse().unwrap(),
        binding,
        &admission,
        &manager.handle(),
        &router,
    )
    .unwrap();
    let return_address = listener.local_addr();
    let (restored, other, mut client, mut other_client, peer) = if case.initiator {
        drop(listener);
        (
            a,
            b,
            ac,
            bc,
            Peer::Connect {
                address: raw_listener.local_addr().unwrap(),
                admission: admission.clone(),
                budget: budget.clone(),
                config: Default::default(),
            },
        )
    } else {
        (b, a, bc, ac, Peer::Accept(listener))
    };
    let restored_raw = restored.state.latest_signed().unwrap().1.encode();
    let commands = restored.commands(1 << 20);
    let token = Token::from_bytes([71; 32]);
    let (mut service, mut resident) = super::start(
        handle,
        service::restored::Request {
            restored,
            peer,
            token: token.clone(),
        },
    );
    up(&mut client, &token).await;
    let mut socket = if case.initiator {
        Some(
            tokio::time::timeout_at(deadline(), raw_listener.accept())
                .await
                .unwrap()
                .unwrap()
                .0,
        )
    } else {
        None
    };
    commands
        .unilateral(
            ae_channels::unilateral::Kind::CloseSolo,
            Default::default(),
            Block::Hash(ae_types::Hash256::ZERO),
            deadline(),
        )
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    signing(&mut client, Tag::CloseSolo).await;
    let updates = super::active(&mut service).await;
    commands
        .reject_signature(Tag::CloseSolo, 42, deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    update_service::open(&updates, 1).await;
    let before = state(&commands).await;
    let block = Block::Hash(ae_types::Hash256::ZERO);
    let mut ticket = match case.operation {
        Operation::Update => commands
            .update(update_service::transfer(), block, deadline())
            .unwrap(),
        Operation::Deposit | Operation::Withdraw => commands
            .adjustment(
                adjustment::Command {
                    kind: if matches!(case.operation, Operation::Deposit) {
                        adjustment::Kind::Deposit
                    } else {
                        adjustment::Kind::Withdraw
                    },
                    account: None,
                    amount: 1.into(),
                    metadata: Arc::from([]),
                    options: Default::default(),
                    block,
                },
                deadline(),
            )
            .unwrap(),
        Operation::Mutual => commands
            .mutual_close(Default::default(), block, deadline())
            .unwrap(),
        Operation::Leave => commands.leave(deadline()).unwrap(),
    };
    ticket.wait(deadline()).await.unwrap();
    let mut early = None;
    if !matches!(case.operation, Operation::Leave) {
        let request = signing(&mut client, case.tag()).await;
        if case.timing == ConnectionTiming::DuringApproval {
            // The reply to the previous command can only arrive after the
            // connection has completed. Hold approval until then.
            let connection = Connection::handshake(
                socket.take().unwrap(),
                Role::Responder,
                b"",
                Default::default(),
                deadline(),
            )
            .await
            .unwrap();
            let mut peer =
                session::Session::spawn(connection, budget.clone(), Default::default()).unwrap();
            let reply = tokio::time::timeout_at(deadline(), peer.receive())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(reply.message().unwrap().name(), "update_error");
            drop(reply);
            let _ = state(&commands).await;
            assert_eq!(updates.status().phase, Phase::AwaitingSignature);
            early = Some(peer);
        }
        let transaction = request.signed().transaction().clone();
        let mut payload = network.signing_prefix(false);
        payload.extend(transaction.encode());
        let signature = if case.initiator {
            payer().sign(&payload)
        } else {
            responder().sign(&payload)
        };
        commands
            .submit_signature(
                case.tag(),
                SignedTransaction::new(transaction, vec![signature]),
                deadline(),
            )
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
    }
    let (mut peer, history) = if let Some(peer) = early {
        (Some(peer), None)
    } else {
        phase(&updates, case.phase()).await;
        assert!(!updates.status().peer_connected);
        assert_eq!(updates.status().round, 1u64.into());
        if matches!(case.operation, Operation::Update) {
            assert_ne!(
                state(&commands).await,
                before,
                "half signature not visible to the client"
            );
        }
        let updates::Reply::History(history) = commands
            .history(
                ae_node::channels::client::HistoryQuery::new(
                    128,
                    Some(vec!["snd".into()]),
                    Some(vec![case.message().into()]),
                )
                .unwrap(),
                deadline(),
            )
            .unwrap()
            .wait(deadline())
            .await
            .unwrap()
        else {
            panic!("history");
        };
        assert_eq!(
            history.entries().len(),
            1,
            "operation send must be logged exactly once"
        );
        // A pending socket alone cannot trigger the connection-ready cast.
        // Leave the handshake outstanding in the timeout controls.
        let peer = if let Some(socket) =
            socket.take_if(|_| case.timing == ConnectionTiming::AfterApproval)
        {
            let connection =
                Connection::handshake(socket, Role::Responder, b"", Default::default(), deadline())
                    .await
                    .unwrap();
            let mut peer =
                session::Session::spawn(connection, budget.clone(), Default::default()).unwrap();
            for tag in ["update_error", case.message()] {
                let frame = tokio::time::timeout_at(deadline(), peer.receive())
                    .await
                    .unwrap()
                    .unwrap();
                let message = frame.message().unwrap();
                assert_eq!(message.name(), tag);
                if tag == case.message() {
                    let ae_node::channels::client::HistoryValue::Peer(proposal) =
                        history.entries()[0].entry.value.as_ref()
                    else {
                        panic!("missing sent proposal");
                    };
                    assert_eq!(message, proposal.message().unwrap());
                }
            }
            Some(peer)
        } else {
            None
        };
        (peer, Some(history))
    };
    if case.closes_on_connect() {
        use ae_node::channels::client::{Event, ExitReason, HistoryValue};
        let died = client.recv(deadline()).await.unwrap().message;
        assert_eq!(died.channel, Some(binding.channel));
        assert_eq!(
            died.info,
            Payload::Died(ExitReason::Atom("protocol_error".into())),
            "connection completion during {}",
            case.state()
        );
        let report = client.recv(deadline()).await.unwrap().message;
        assert_eq!(report.tag, "debug");
        let Payload::Log(log) = &report.info else {
            panic!("missing terminal history");
        };
        let close = &log[0].entry;
        assert_eq!(
            (close.operation.as_str(), close.tag.as_str()),
            ("evt", "close")
        );
        assert_eq!(
            *close.value,
            HistoryValue::Event(Event::CloseAtom("protocol_error".into()))
        );
        let sent = &log[1].entry;
        assert_eq!(
            (sent.operation.as_str(), sent.tag.as_str()),
            ("snd", case.message())
        );
        if let Some(history) = history {
            assert_eq!(log[1], history.entries()[0]);
        } else {
            assert_eq!(log[2].entry.tag, "signed");
            assert_eq!(log[3].entry.tag, "sign");
        }
        super::terminal(&mut resident).await;
        let Status::Failed(error) = resident.status() else {
            panic!("late connection did not close the owner");
        };
        assert!(
            matches!(
                error.as_ref(),
                service::Error::Updates(updates::Error::ProtocolError)
            ),
            "{error:?}"
        );
        drop(other);
    } else if matches!(case.operation, Operation::Leave) {
        super::terminal(&mut resident).await;
        let Status::Failed(error) = resident.status() else {
            panic!("leave did not time out");
        };
        assert!(
            matches!(error.as_ref(),service::Error::Updates(updates::Error::EventTimeout(name)) if name==case.state()),
            "{error:?}"
        );
        drop(other);
    } else {
        loop {
            let report = client.recv(deadline()).await.unwrap();
            if let Payload::Conflict {
                channel,
                round,
                code: 3,
            } = &report.message.info
            {
                assert_eq!(*channel, binding.channel);
                assert_eq!(round, &1.into());
                break;
            }
        }
        update_service::open(&updates, 1).await;
        assert_eq!(state(&commands).await, before);
        assert!(!updates.status().peer_connected);
        if case.initiator {
            drop(other);
            if let Some(peer) = &mut peer {
                assert!(
                    tokio::time::timeout(Duration::from_millis(30), peer.receive())
                        .await
                        .is_err(),
                    "timeout sent an unexpected frame"
                );
            }
        } else {
            let token = Token::from_bytes([72; 32]);
            let (mut returning, mut returning_resident) = super::start(
                handle,
                service::restored::Request {
                    restored: other,
                    peer: Peer::Connect {
                        address: return_address,
                        admission: admission.clone(),
                        budget: budget.clone(),
                        config: Default::default(),
                    },
                    token: token.clone(),
                },
            );
            up(&mut other_client, &token).await;
            let other_updates = super::active(&mut returning).await;
            update_service::open(&other_updates, 1).await;
            update_service::open(&updates, 1).await;
            // No absent-session send may appear ahead of reestablishment.
            for receiver in [&mut other_client, &mut client] {
                loop {
                    let report = receiver.recv(deadline()).await.unwrap();
                    if let Payload::Signed(raw) = &report.message.info {
                        assert_eq!(raw.as_ref(), restored_raw.as_slice());
                        break;
                    }
                }
            }
            super::transfer(
                network,
                &other_updates,
                &updates,
                &mut other_client,
                &mut client,
            )
            .await;
            if matches!(case.operation, Operation::Update) {
                other_updates
                    .unilateral(
                        ae_channels::unilateral::Kind::CloseSolo,
                        Default::default(),
                        Block::Hash(ae_types::Hash256::ZERO),
                        deadline(),
                    )
                    .unwrap()
                    .wait(deadline())
                    .await
                    .unwrap();
                let request = signing(&mut other_client, Tag::CloseSolo).await;
                other_updates
                    .submit_signature(Tag::CloseSolo, sign(&request, network, false), deadline())
                    .unwrap()
                    .wait(deadline())
                    .await
                    .unwrap();
                mine(handle, Kind::Micro).await;
                phase(&other_updates, Phase::Closing).await;
                service.stop();
                super::terminal(&mut resident).await;
                tokio::time::timeout_at(deadline(), async {
                    while other_updates.status().peer_connected {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .unwrap();
                other_updates
                    .message(
                        None,
                        Arc::from(responder().public_key().as_ref()),
                        Arc::from(b"dead session cast".as_slice()),
                        deadline(),
                    )
                    .unwrap()
                    .wait(deadline())
                    .await
                    .unwrap();
                assert_eq!(other_updates.status().phase, Phase::Closing);
                assert_eq!(other_updates.status().round, 2u64.into());
                let updates::Reply::History(history) = other_updates
                    .history(
                        ae_node::channels::client::HistoryQuery::new(
                            64,
                            Some(vec!["snd".into()]),
                            Some(vec!["inband_msg".into()]),
                        )
                        .unwrap(),
                        deadline(),
                    )
                    .unwrap()
                    .wait(deadline())
                    .await
                    .unwrap()
                else {
                    panic!("history");
                };
                assert_eq!(
                    history.entries().len(),
                    1,
                    "cast to terminated transport not retained in history"
                );
            }
            service.stop();
            returning.stop();
            super::terminal(&mut returning_resident).await;
        }
        service.stop();
        super::terminal(&mut resident).await;
    }
    if let Some(peer) = peer {
        peer.shutdown().await;
    }
    drop(socket);
    manager.shutdown().await;
    super::cache_retired(handle, binding.channel).await;
    assert_eq!(budget.available(), (8 << 20, 8 << 20));
}
