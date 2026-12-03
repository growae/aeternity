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
#[derive(Clone, Copy)]
pub struct Case {
    initiator: bool,
    operation: Operation,
}
impl Case {
    pub fn configure(self, a: &mut Config, b: &mut Config) {
        let config = if self.initiator { a } else { b };
        config.reports.log_keep = 128;
        config.reports.keep_running = Some(false);
        config.timeouts = Policy::normalize(BTreeMap::from([(
            self.state().into(),
            Value::Milliseconds(500.into()),
        )]))
        .unwrap();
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
        #[tokio::test]
        async fn $name() {
            super::test(super::Case::PeerCast(Case {
                initiator: $initiator,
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
    prepeer_cast_initiator_deposit_preserves_send_order_and_timeout,
    true,
    Deposit
);
case!(
    prepeer_cast_initiator_withdraw_preserves_send_order_and_timeout,
    true,
    Withdraw
);
case!(
    prepeer_cast_initiator_shutdown_preserves_send_order_and_timeout,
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
    let socket = if case.initiator {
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
    if !matches!(case.operation, Operation::Leave) {
        let request = signing(&mut client, case.tag()).await;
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
    let mut peer = if let Some(socket) = socket {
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
            assert_eq!(frame.message().unwrap().name(), tag);
        }
        Some(peer)
    } else {
        None
    };
    if matches!(case.operation, Operation::Leave) {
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
            assert!(
                tokio::time::timeout(Duration::from_millis(30), peer.as_mut().unwrap().receive())
                    .await
                    .is_err(),
                "timeout sent an unexpected frame"
            );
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
    manager.shutdown().await;
    super::cache_retired(handle, binding.channel).await;
    assert_eq!(budget.available(), (8 << 20, 8 << 20));
}
