use super::*;
use ae_channels::{
    codec::{self, Message},
    funding::exchange::Failure,
    noise::Role,
};
use ae_execution::channels::state::Signed;
use ae_node::channels::{
    client::{self, Event, ExitReason, HistoryQuery, HistoryValue},
    funding_service::{Established, Running},
    update_service::Reply,
};

const TEMPORARY: [u8; 32] = [9; 32];
const OTHER: [u8; 32] = [10; 32];

#[derive(Clone, Copy)]
pub(super) enum Options {
    Reject(Reject),
    Recovery(Recovery),
    Early(Early, bool),
    Change { after_depth: bool, report: bool },
    Snapshot(Role, Snapshot),
}

#[derive(Clone, Copy)]
pub(super) enum Snapshot {
    Conflict,
    WhileSigned,
    AfterHandoff,
}

#[tokio::test]
async fn funding_snapshot_before_depth_is_a_conflicting_change() {
    super::run(Case::SignedLock(Options::Snapshot(
        Role::Initiator,
        Snapshot::Conflict,
    )))
    .await;
}

#[tokio::test]
async fn funding_snapshot_depth_reports_only_the_local_origin_while_waiting_for_peer() {
    for role in [Role::Initiator, Role::Responder] {
        super::run(Case::SignedLock(Options::Snapshot(
            role,
            Snapshot::WhileSigned,
        )))
        .await;
    }
}

#[tokio::test]
async fn funding_snapshot_depth_follows_the_watcher_into_the_open_channel() {
    for role in [Role::Initiator, Role::Responder] {
        super::run(Case::SignedLock(Options::Snapshot(
            role,
            Snapshot::AfterHandoff,
        )))
        .await;
    }
}

#[tokio::test]
async fn funding_change_before_depth_reports_and_sends_error_once() {
    for report in [true, false] {
        super::run(Case::SignedLock(Options::Change {
            after_depth: false,
            report,
        }))
        .await;
    }
}

#[tokio::test]
async fn funding_change_after_depth_preserves_the_pending_peer_lock() {
    super::run(Case::SignedLock(Options::Change {
        after_depth: true,
        report: true,
    }))
    .await;
}

#[derive(Clone, Copy)]
pub(super) enum Early {
    Unknown,
    Old,
    New,
    WrongState,
    WrongType,
    StaleCreated,
    StaleSigned,
}

#[tokio::test]
async fn funding_rejections_preserve_the_close_atom_notice_and_prior_history() {
    for case in [
        Early::Unknown,
        Early::Old,
        Early::New,
        Early::WrongState,
        Early::WrongType,
        Early::StaleCreated,
        Early::StaleSigned,
    ] {
        for info in [true, false] {
            super::run(Case::SignedLock(Options::Early(case, info))).await;
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct Reject {
    role: Role,
    temporary: bool,
    final_id: bool,
    queued: bool,
}

#[derive(Clone, Copy)]
pub(super) struct Recovery {
    after_depth: bool,
    timeout: bool,
    keep_running: bool,
    info: bool,
    debug: bool,
}

#[tokio::test]
async fn initiator_rejects_mismatched_peer_lock_once() {
    cases(Role::Initiator).await;
}

#[tokio::test]
async fn responder_rejects_mismatched_peer_lock_once() {
    cases(Role::Responder).await;
}

async fn cases(role: Role) {
    for (temporary, final_id) in [(true, false), (false, true), (true, true)] {
        for queued in [false, true] {
            super::run(Case::SignedLock(Options::Reject(Reject {
                role,
                temporary,
                final_id,
                queued,
            })))
            .await;
        }
    }
}

#[tokio::test]
async fn responder_timeout_before_peer_lock_never_recovers_an_unsigned_state() {
    recovery_cases(true).await;
}

#[tokio::test]
async fn responder_peer_loss_before_both_locks_preserves_native_termination_history() {
    recovery_cases(false).await;
}

async fn recovery_cases(timeout: bool) {
    for after_depth in [false, true] {
        for keep_running in [false, true] {
            for info in [true, false] {
                for debug in [true, false] {
                    super::run(Case::SignedLock(Options::Recovery(Recovery {
                        after_depth,
                        timeout,
                        keep_running,
                        info,
                        debug,
                    })))
                    .await;
                }
            }
        }
    }
}

// Keep one real owner and observe its peer directly. This lets the test
// distinguish a generic error followed by EOF from a bare disconnect.
pub(super) async fn run(
    options: Options,
    node: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    initiator: opening::Accepted,
    receiver: opening::Accepted,
    mut config: Config,
) {
    let (role, report, info, debug) = match options {
        Options::Change { report, .. } => (Role::Initiator, report, true, true),
        Options::Snapshot(role, _) => (role, true, true, true),
        Options::Reject(o) => (o.role, !o.queued, !(o.temporary && o.final_id), true),
        Options::Early(case, info) => {
            let role = match case {
                Early::StaleSigned => Role::Initiator,
                Early::Old => {
                    config.pin.not_older_than = 0.into();
                    Role::Responder
                }
                Early::New => {
                    config.pin.not_newer_than = 1.into();
                    Role::Responder
                }
                _ => Role::Responder,
            };
            (role, true, info, true)
        }
        Options::Recovery(o) => {
            config.reports.keep_running = Some(o.keep_running);
            if o.timeout {
                let state = if o.after_depth {
                    "signed"
                } else {
                    "awaiting_locked"
                };
                config.timeouts =
                    ae_channels::timers::Policy::normalize(std::collections::BTreeMap::from([(
                        state.into(),
                        ae_channels::timers::Value::Milliseconds(0.into()),
                    )]))
                    .unwrap();
            }
            (Role::Responder, true, o.info, o.debug)
        }
    };
    let (local, mut peer) = match role {
        Role::Initiator => (initiator, receiver),
        Role::Responder => (receiver, initiator),
    };
    config.reports.log_keep = 64;
    config.reports.flags.set("debug", debug).unwrap();
    config.reports.flags.set("error", report).unwrap();
    config.reports.flags.set("info", info).unwrap();
    let (mut owner, mut client) = node.start_channel_funding(local, config).unwrap();
    let sender = peer.sender();
    let signed = match role {
        Role::Initiator => {
            let request = signing(&mut client, Tag::Create).await;
            let half = sign(&request, network, false);
            let both = sign(&request, network, true);
            owner
                .handle
                .submit_signature(SignTag::Create, half.clone(), deadline())
                .unwrap()
                .wait(deadline())
                .await
                .unwrap();
            let created = within(peer.receive()).await.unwrap();
            let Message::FundingCreated(msg) = created.message().unwrap() else {
                panic!("missing funding_created")
            };
            assert_eq!(msg.channel_id, TEMPORARY);
            assert_eq!(msg.tx, half.encode());
            let stale = matches!(options, Options::Early(Early::StaleSigned, _));
            initial_funding::send(
                &sender,
                &Message::FundingSigned(codec::Signed {
                    channel_id: if stale { &OTHER } else { msg.channel_id },
                    block_hash: msg.block_hash,
                    tx: &both.encode(),
                }),
            )
            .await;
            if stale {
                let channel = ae_execution::channels::channel_key(&both).unwrap();
                Early::StaleSigned
                    .check(info, Some(channel), owner, client)
                    .await;
                assert!(within(peer.receive()).await.is_none());
                peer.shutdown().await;
                assert!(node.channel_by_role(TEMPORARY, role).unwrap().is_none());
                return;
            }
            assert_eq!(
                transaction_report(&mut client, "funding_signed").await,
                both.encode()
            );
            both
        }
        Role::Responder => {
            let request = node
                .prepare_channel_create(
                    &peer,
                    &ae_channels::funding::Options {
                        fee: Some(100_000_000_000_000u64.into()),
                        ..Default::default()
                    },
                    &Default::default(),
                    Default::default(),
                    deadline(),
                )
                .await
                .unwrap();
            let mut tx = request.transaction().transaction().clone();
            let mut id = TEMPORARY;
            let mut block_hash = *request.block_hash();
            if let Options::Early(case, _) = options {
                match case {
                    Early::Unknown => block_hash = [99; 32],
                    Early::Old => block_hash = *peer.negotiation().chain_hash(),
                    Early::New => assert_ne!(block_hash, *peer.negotiation().chain_hash()),
                    Early::StaleCreated => id = OTHER,
                    Early::WrongState | Early::WrongType => tx = case.proposal(tx),
                    Early::StaleSigned => unreachable!(),
                }
            }
            let mut bytes = network.signing_prefix(false);
            bytes.extend(tx.encode());
            let half = SignedTransaction::new(tx, vec![payer().sign(&bytes)]);
            initial_funding::send(
                &sender,
                &Message::FundingCreated(codec::Created {
                    channel_id: &id,
                    block_hash: &block_hash,
                    tx: &half.encode(),
                    updates: vec![],
                }),
            )
            .await;
            if let Options::Early(case, _) = options {
                case.check(info, None, owner, client).await;
                assert!(within(peer.receive()).await.is_none());
                peer.shutdown().await;
                assert!(node.channel_by_role(TEMPORARY, role).unwrap().is_none());
                return;
            }
            let request = signing(&mut client, Tag::FundingCreated).await;
            let both = sign(&request, network, true);
            owner
                .handle
                .submit_signature(SignTag::FundingCreated, both.clone(), deadline())
                .unwrap()
                .wait(deadline())
                .await
                .unwrap();
            let ack = within(peer.receive()).await.unwrap();
            let Message::FundingSigned(msg) = ack.message().unwrap() else {
                panic!("missing funding_signed")
            };
            assert_eq!(msg.channel_id, TEMPORARY);
            assert_eq!(msg.tx, both.encode());
            assert_eq!(
                transaction_report(&mut client, "funding_created").await,
                both.encode()
            );
            both
        }
    };
    let channel = ae_execution::channels::channel_key(&signed).unwrap();
    assert_ne!(channel, OTHER);
    assert_ne!(channel, TEMPORARY);
    let options = match options {
        Options::Reject(options) => options,
        Options::Early(..) => unreachable!(),
        Options::Change { .. } | Options::Snapshot(..) => {
            boxed_case(|| {
                funding_change(
                    node,
                    network,
                    (peer, owner, client),
                    channel,
                    signed,
                    options,
                )
            })
            .await;
            return;
        }
        Options::Recovery(options) => {
            options
                .check(node, peer, owner, client, channel, signed.hash())
                .await;
            return;
        }
    };
    let commands = node
        .channel_by_role(TEMPORARY, role)
        .unwrap()
        .unwrap()
        .commands;
    let bad = Message::FundingLocked {
        temporary_channel_id: if options.temporary {
            &OTHER
        } else {
            &TEMPORARY
        },
        channel_id: if options.final_id { &OTHER } else { &channel },
    };
    if options.queued {
        initial_funding::send(&sender, &bad).await;
        // An ordered marker proves that the peer lock was postponed before
        // the local minimum-depth command. No wall-clock delay is needed.
        let (from, to) = match role {
            Role::Initiator => (responder().public_key(), payer().public_key()),
            Role::Responder => (payer().public_key(), responder().public_key()),
        };
        initial_funding::send(
            &sender,
            &Message::Inband {
                channel_id: &channel,
                from: &from.0,
                to: &to.0,
                info: b"pending",
            },
        )
        .await;
        let marker = client.recv(deadline()).await.unwrap().message;
        assert!(
            matches!(&marker.info, Payload::Message { info, .. } if info.as_ref() == b"pending")
        );
    }
    let Reply::History(before) = commands
        .history(HistoryQuery::new(64, None, None).unwrap(), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap()
    else {
        panic!("missing funding history")
    };
    assert!(matches!(
        commands
            .assume_minimum_depth(signed.hash(), deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap(),
        Reply::Done
    ));
    let own = if info {
        let message = client.recv(deadline()).await.unwrap().message;
        assert_eq!(message.channel, Some(channel));
        assert_eq!(message.info, Payload::Info("own_funding_locked".into()));
        Some(message)
    } else {
        None
    };
    let lock = within(peer.receive()).await.unwrap();
    assert_eq!(
        lock.message().unwrap(),
        Message::FundingLocked {
            temporary_channel_id: &TEMPORARY,
            channel_id: &channel,
        }
    );
    if !options.queued {
        initial_funding::send(&sender, &bad).await;
    }

    // Native check_funding_locked_msg checks the temporary ID first.
    let reason = if options.temporary {
        "temporary_channel_id_mismatch"
    } else {
        "channel_id_mismatch"
    };
    let frame = within(peer.receive()).await.expect("generic peer error");
    let expected = Message::Error(codec::Data {
        channel_id: &channel,
        data: reason.as_bytes(),
    });
    assert_eq!(frame.message().unwrap(), expected);
    assert_eq!(frame.bytes(), expected.encode(Default::default()).unwrap());
    let error = if report {
        let message = client.recv(deadline()).await.unwrap().message;
        assert_eq!(message.channel, Some(channel));
        assert_eq!(message.tag, "error");
        assert_eq!(message.info, Payload::Info(reason.into()));
        Some(message)
    } else {
        None
    };
    if info {
        let died = client.recv(deadline()).await.unwrap().message;
        assert_eq!(died.channel, Some(channel));
        assert_eq!(died.tag, "info");
        assert_eq!(died.info, Payload::Died(ExitReason::Error(reason.into())));
    }
    let debug = client.recv(deadline()).await.unwrap().message;
    assert_eq!(debug.channel, Some(channel));
    assert_eq!(debug.tag, "debug");
    let Payload::Log(entries) = &debug.info else {
        panic!("missing terminal log")
    };
    let mut log = entries.iter();
    if let Some(error) = &error {
        assert_eq!(log.next().unwrap().entry.value.as_report(), Some(error));
    }
    let close = &log.next().unwrap().entry;
    assert_eq!(close.operation, "evt");
    assert_eq!(close.tag, "close");
    assert_eq!(
        close.value.as_ref(),
        &HistoryValue::Event(Event::CloseError(reason.into()))
    );
    let sent = &log.next().unwrap().entry;
    assert_eq!(sent.operation, "snd");
    assert_eq!(sent.tag, "funding_locked");
    assert!(
        matches!(sent.value.as_ref(), HistoryValue::Peer(msg) if msg.message().unwrap() == lock.message().unwrap())
    );
    if let Some(own) = &own {
        assert_eq!(log.next().unwrap().entry.value.as_report(), Some(own));
    }
    // No rcv entry for the rejected frame, no snd/error, no duplicate close.
    assert_eq!(log.as_slice(), before.entries());
    assert!(matches!(
        client.recv(deadline()).await,
        Err(client::Error::Closed)
    ));
    assert!(within(peer.receive()).await.is_none());
    match owner.finish(deadline()).await {
        Err(Error::Exchange(Failure::TemporaryId)) if options.temporary => (),
        Err(Error::Exchange(Failure::ChannelId)) if !options.temporary => (),
        _ => panic!("wrong terminal funding error"),
    }
    peer.shutdown().await;
    for id in [TEMPORARY, channel] {
        assert!(node.channel_by_role(id, role).unwrap().is_none());
    }
}

async fn funding_change(
    node: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    (mut peer, mut owner, mut client): (opening::Accepted, Running, Receiver),
    channel: [u8; 32],
    signed: Signed,
    options: Options,
) {
    let (role, after_depth, report) = match options {
        Options::Change {
            after_depth,
            report,
        } => (Role::Initiator, after_depth, report),
        Options::Snapshot(role, stage) => (role, !matches!(stage, Snapshot::Conflict), true),
        _ => unreachable!(),
    };
    if role == Role::Responder {
        // The directly observed initiator publishes the co-signed create.
        admit(node, Arc::new(signed.clone())).await;
    }
    mine(node, Kind::Micro).await;
    assert_eq!(
        transaction_report(&mut client, "channel_changed").await,
        signed.encode()
    );
    mine(node, Kind::Key).await;
    let lock = Message::FundingLocked {
        temporary_channel_id: &TEMPORARY,
        channel_id: &channel,
    };
    if after_depth {
        mine(node, Kind::Key).await;
        let own = client.recv(deadline()).await.unwrap().message;
        assert_eq!(own.channel, Some(channel));
        assert_eq!(own.info, Payload::Info("own_funding_locked".into()));
        assert_eq!(
            within(peer.receive()).await.unwrap().message().unwrap(),
            lock
        );
    }
    if let Options::Snapshot(_, stage) = options
        && after_depth
    {
        boxed_case(|| {
            snapshots(
                node,
                network,
                (peer, owner, client),
                channel,
                signed,
                role,
                stage,
            )
        })
        .await;
        return;
    }
    let commands = node
        .channel_by_role(TEMPORARY, role)
        .unwrap()
        .unwrap()
        .commands;
    let Reply::History(before) = commands
        .history(HistoryQuery::new(64, None, None).unwrap(), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap()
    else {
        panic!("missing funding history")
    };
    let change = if matches!(options, Options::Snapshot(..)) {
        snapshot(network, channel, Role::Initiator, 2)
    } else {
        chain_events::onchain(
            network,
            2,
            Operation::Deposit {
                channel,
                from: payer().public_key(),
                amount: 1.into(),
                state_hash: [2; 32],
                round: 2.into(),
            },
            true,
        )
    };
    admit(node, change.clone()).await;
    mine(node, Kind::Micro).await;
    if after_depth {
        let changed = client.recv(deadline()).await.unwrap().message;
        assert_eq!(changed.channel, Some(channel));
        assert_eq!(changed.tag, "on_chain_tx");
        assert_eq!(
            changed.info,
            Payload::OnChain {
                transaction: change.encode().into(),
                transaction_type: "channel_deposit_tx".into(),
                info: "channel_changed".into(),
            }
        );
        initial_funding::send(&peer.sender(), &lock).await;
        let established = owner.finish(deadline()).await.unwrap();
        assert_eq!(established.channel.id(), channel);
        let changes = established.reports.history(
            64,
            Some(&["rcv".into()]),
            Some(&["channel_changed".into()]),
        );
        assert_eq!(changes.len(), 2);
        for (row, hash) in changes.iter().zip([change.hash(), signed.hash()]) {
            assert!(
                matches!(row.entry.value.as_ref(), HistoryValue::ChannelChanged {transaction_hash, ..} if *transaction_hash == hash)
            );
        }
        established.shutdown().await;
    } else {
        let reason = "unexpected_tx_on_chain";
        let frame = within(peer.receive()).await.expect("generic peer error");
        assert_eq!(
            frame.message().unwrap(),
            Message::Error(codec::Data {
                channel_id: &channel,
                data: reason.as_bytes(),
            })
        );
        let error = if report {
            let message = client.recv(deadline()).await.unwrap().message;
            assert_eq!(message.channel, Some(channel));
            assert_eq!(message.tag, "error");
            assert_eq!(message.info, Payload::Info(reason.into()));
            Some(message)
        } else {
            None
        };
        let died = client.recv(deadline()).await.unwrap().message;
        assert_eq!(died.channel, Some(channel));
        assert_eq!(died.info, Payload::Died(ExitReason::Error(reason.into())));
        let debug = client.recv(deadline()).await.unwrap().message;
        assert_eq!(debug.channel, Some(channel));
        let Payload::Log(entries) = &debug.info else {
            panic!("missing terminal log")
        };
        let mut log = entries.iter();
        if let Some(error) = &error {
            assert_eq!(log.next().unwrap().entry.value.as_report(), Some(error));
        }
        let close = &log.next().unwrap().entry;
        assert_eq!(
            (close.operation.as_str(), close.tag.as_str()),
            ("evt", "close")
        );
        assert_eq!(
            close.value.as_ref(),
            &HistoryValue::Event(Event::CloseError(reason.into()))
        );
        // The rejected transaction must not appear as an accepted change.
        assert_eq!(log.as_slice(), before.entries());
        assert!(matches!(
            client.recv(deadline()).await,
            Err(client::Error::Closed)
        ));
        assert!(within(peer.receive()).await.is_none());
        assert!(matches!(
            owner.finish(deadline()).await,
            Err(Error::UnexpectedChainChange)
        ));
        for id in [TEMPORARY, channel] {
            assert!(node.channel_by_role(id, role).unwrap().is_none());
        }
    }
    peer.shutdown().await;
}

impl Early {
    fn proposal(self, tx: ae_tx::Transaction) -> ae_tx::Transaction {
        let TransactionLeaf::Channel(create) = tx.leaf() else {
            panic!("create")
        };
        let mut op = create.operation().clone();
        if matches!(self, Self::WrongType) {
            op = Operation::Settle {
                channel: OTHER,
                from: payer().public_key(),
                initiator_amount: 1.into(),
                responder_amount: 1.into(),
            };
        } else {
            let Operation::Create { state_hash, .. } = &mut op else {
                panic!("create")
            };
            state_hash[0] ^= 1;
        }
        let changed = ae_tx::channels::ChannelTransaction::new(
            op,
            create.nonce().clone(),
            create.fee().clone(),
            create.ttl().clone(),
            Default::default(),
        )
        .unwrap();
        ae_tx::Transaction::new(TransactionLeaf::Channel(Box::new(changed)))
    }

    async fn check(
        self,
        info: bool,
        channel: Option<[u8; 32]>,
        mut owner: ae_node::channels::funding_service::Running,
        mut client: Receiver,
    ) {
        use ae_chain::channel::{authentication::Error as Check, pin::Error as Pin};
        use ae_channels::funding::exchange::AsyncError;
        use ae_node::channels::authentication::Error::Verification;
        let (reason, notice) = match self {
            Self::Unknown => ("unknown_block_hash", false),
            Self::Old => ("block_hash_too_old", false),
            Self::New => ("block_hash_too_new", false),
            Self::WrongState => ("bad_state_hash", true),
            Self::WrongType => ("not_create_tx", true),
            Self::StaleCreated | Self::StaleSigned => ("function_clause", false),
        };
        let stale = matches!(self, Self::StaleCreated | Self::StaleSigned);
        let up = if info && channel.is_none() {
            let up = client.recv(deadline()).await.unwrap().message;
            assert!(matches!(&up.info, Payload::FsmUp(_)));
            Some(up)
        } else {
            None
        };
        let report = if info && notice {
            let m = client.recv(deadline()).await.unwrap().message;
            assert_eq!(m.channel, channel);
            assert_eq!(m.tag, "info");
            assert_eq!(m.info, Payload::Info(reason.into()));
            Some(m)
        } else {
            None
        };
        if info {
            let died = client.recv(deadline()).await.unwrap().message;
            assert_eq!(died.channel, channel);
            let exit = if stale {
                ExitReason::Exception(reason.into())
            } else {
                ExitReason::Atom(if notice { "normal" } else { reason }.into())
            };
            assert_eq!(died.info, Payload::Died(exit));
        }
        let debug = client.recv(deadline()).await.unwrap().message;
        assert_eq!(debug.channel, channel);
        let Payload::Log(log) = &debug.info else {
            panic!("missing history")
        };
        let mut rows = log.iter();
        if let Some(report) = &report {
            assert_eq!(rows.next().unwrap().entry.value.as_report(), Some(report));
        }
        if !stale {
            let close = &rows.next().unwrap().entry;
            assert_eq!(
                (close.operation.as_str(), close.tag.as_str()),
                ("evt", "close")
            );
            assert_eq!(
                close.value.as_ref(),
                &HistoryValue::Event(Event::CloseAtom(reason.into()))
            );
        }
        if channel.is_some() {
            let sent = &rows.next().unwrap().entry;
            assert_eq!(
                (sent.operation.as_str(), sent.tag.as_str()),
                ("snd", "funding_created")
            );
        } else {
            if let Some(up) = &up {
                assert_eq!(rows.next().unwrap().entry.value.as_report(), Some(up));
            }
            assert!(rows.next().is_none());
        }
        assert!(matches!(
            client.recv(deadline()).await,
            Err(client::Error::Closed)
        ));
        let Err(Error::Authentication(error)) = owner.finish(deadline()).await else {
            panic!("missing structured peer funding rejection")
        };
        match (self, error.as_ref()) {
            (Self::Unknown, AsyncError::Validation(Verification(Check::Pin(Pin::UnknownHash))))
            | (Self::Old, AsyncError::Validation(Verification(Check::Pin(Pin::TooOld))))
            | (Self::New, AsyncError::Validation(Verification(Check::Pin(Pin::TooNew))))
            | (
                Self::WrongType,
                AsyncError::Validation(Verification(Check::NotCreateTransaction)),
            )
            | (
                Self::WrongState,
                AsyncError::Protocol(Failure::State(
                    ae_execution::channels::state::Error::Rejected("bad_state_hash"),
                )),
            )
            | (
                Self::StaleCreated | Self::StaleSigned,
                AsyncError::Protocol(Failure::TemporaryId),
            ) => (),
            _ => panic!("unexpected peer funding outcome {error:?}"),
        }
    }
}

impl Recovery {
    async fn check(
        self,
        node: &node::Handle,
        mut peer: opening::Accepted,
        mut owner: ae_node::channels::funding_service::Running,
        mut client: Receiver,
        channel: [u8; 32],
        hash: Hash256,
    ) {
        // A zero awaiting_locked timer runs before any external command.
        let snapshot = if self.after_depth || !self.timeout {
            let commands = node
                .channel_by_role(TEMPORARY, Role::Responder)
                .unwrap()
                .unwrap()
                .commands;
            let Reply::History(before) = commands
                .history(HistoryQuery::new(64, None, None).unwrap(), deadline())
                .unwrap()
                .wait(deadline())
                .await
                .unwrap()
            else {
                panic!("missing pre-lock history")
            };
            if self.after_depth {
                assert!(matches!(
                    commands
                        .assume_minimum_depth(hash, deadline())
                        .unwrap()
                        .wait(deadline())
                        .await
                        .unwrap(),
                    Reply::Done
                ));
                if self.info {
                    let own = client.recv(deadline()).await.unwrap().message;
                    assert_eq!(own.channel, Some(channel));
                    assert_eq!(own.info, Payload::Info("own_funding_locked".into()));
                }
                let sent = within(peer.receive()).await.unwrap();
                assert_eq!(
                    sent.message().unwrap(),
                    Message::FundingLocked {
                        temporary_channel_id: &TEMPORARY,
                        channel_id: &channel,
                    }
                );
            }
            Some(before)
        } else {
            None
        };

        if self.timeout {
            // Neither a recoverable update error nor a generic peer error.
            assert!(within(peer.receive()).await.is_none());
        }
        peer.shutdown().await;
        let exception = self.timeout || self.keep_running;
        if self.info {
            if !self.timeout && self.keep_running {
                let notice = client.recv(deadline()).await.unwrap().message;
                assert_eq!(notice.channel, Some(channel));
                assert_eq!(notice.tag, "info");
                assert_eq!(notice.info, Payload::Info("peer_disconnected".into()));
            }
            let reason = if exception {
                ExitReason::Exception("function_clause".into())
            } else {
                ExitReason::Atom("disconnect".into())
            };
            let died = client.recv(deadline()).await.unwrap().message;
            assert_eq!(died.channel, Some(channel));
            assert_eq!(died.tag, "info");
            assert_eq!(died.info, Payload::Died(reason));
        }
        if self.debug {
            let debug = client.recv(deadline()).await.unwrap().message;
            assert_eq!(debug.channel, Some(channel));
            assert_eq!(debug.tag, "debug");
            let Payload::Log(entries) = &debug.info else {
                panic!("missing responder history")
            };
            let mut rows = entries.iter();
            if !exception {
                assert_eq!(
                    rows.next().unwrap().entry.value.as_ref(),
                    &HistoryValue::Event(Event::CloseAtom("disconnect".into()))
                );
                assert_eq!(
                    rows.next().unwrap().entry.value.as_ref(),
                    &HistoryValue::Event(Event::PeerDisconnected)
                );
            }
            if self.after_depth {
                let lock = &rows.next().unwrap().entry;
                assert_eq!(
                    (lock.operation.as_str(), lock.tag.as_str()),
                    ("snd", "funding_locked")
                );
                if self.info {
                    let own = rows.next().unwrap().entry.value.as_report().unwrap();
                    assert_eq!(own.info, Payload::Info("own_funding_locked".into()));
                }
            }
            // OTP calls terminate with the data from before the failed cast.
            // Even an already delivered peer_disconnected notice is absent.
            if let Some(before) = snapshot {
                assert_eq!(rows.as_slice(), before.entries());
            }
            let transaction = rows.next().unwrap().entry.value.as_report().unwrap();
            assert!(
                matches!(&transaction.info, Payload::OnChain { info, .. } if info == "funding_created")
            );
            let sent = &rows.next().unwrap().entry;
            assert_eq!(
                (sent.operation.as_str(), sent.tag.as_str()),
                ("snd", "funding_signed")
            );
        }
        assert!(matches!(
            client.recv(deadline()).await,
            Err(client::Error::Closed)
        ));
        let result = owner.finish(deadline()).await;
        if exception {
            assert!(matches!(
                result,
                Err(Error::NativeException("function_clause"))
            ));
        } else {
            assert!(
                matches!(result, Err(Error::Funding(error)) if matches!(error.as_ref(), ae_node::channels::funding::Error::Closed))
            );
        }
        for id in [TEMPORARY, channel] {
            assert!(node.channel_by_role(id, Role::Responder).unwrap().is_none());
        }
    }
}

fn snapshot(
    network: &ae_protocol::NetworkProfile,
    channel: [u8; 32],
    origin: Role,
    round: u64,
) -> Arc<Signed> {
    let payload = chain_events::onchain(
        network,
        round,
        Operation::Offchain {
            channel,
            updates: None,
            state_hash: vec![round as u8; 32],
        },
        true,
    );
    let (account, nonce) = match origin {
        Role::Initiator => (payer(), 2u64),
        Role::Responder => (responder(), 1u64),
    };
    let snapshot = ChannelTransaction::new(
        Operation::SnapshotSolo {
            channel,
            from: account.public_key(),
            payload: payload.encode(),
        },
        nonce.into(),
        100_000_000_000_000u64.into(),
        0.into(),
        Default::default(),
    )
    .unwrap();
    let tx = Transaction::new(TransactionLeaf::Channel(Box::new(snapshot)));
    let mut bytes = network.signing_prefix(false);
    bytes.extend(tx.encode());
    Arc::new(SignedTransaction::new(tx, vec![account.sign(&bytes)]))
}

async fn lock_after_snapshot(
    peer: &opening::Accepted,
    owner: &mut Running,
    client: &mut Receiver,
    channel: [u8; 32],
    create: &Signed,
    last: Hash256,
) -> Established {
    initial_funding::send(
        &peer.sender(),
        &Message::FundingLocked {
            temporary_channel_id: &TEMPORARY,
            channel_id: &channel,
        },
    )
    .await;
    let established = owner.finish(deadline()).await.unwrap();
    assert_eq!(established.channel.id(), channel);
    for name in ["funding_locked", "open"] {
        assert_eq!(
            client.recv(deadline()).await.unwrap().message.info,
            Payload::Info(name.into())
        );
    }
    assert_eq!(update_service::update(client, 1).await, create.encode());
    let cached = established.channel.cache().fetch(deadline()).await.unwrap();
    assert_eq!(
        cached.options["last_channel_change"],
        [vec![1], last.0.to_vec()].concat()
    );
    established
}

async fn snapshots(
    node: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    (mut peer, mut owner, mut client): (opening::Accepted, Running, Receiver),
    channel: [u8; 32],
    create: Signed,
    role: Role,
    stage: Snapshot,
) {
    let first = snapshot(network, channel, Role::Initiator, 2);
    let second = snapshot(network, channel, Role::Responder, 3);
    let commands = node
        .channel_by_role(channel, role)
        .unwrap()
        .unwrap()
        .commands;
    // The two depth windows overlap. The second snapshot must not conflict
    // with the first, and neither may replace the pending peer lock.
    for (i, tx) in [&first, &second].into_iter().enumerate() {
        if i == 1 {
            mine(node, Kind::Key).await;
        }
        admit(node, tx.clone()).await;
        mine(node, Kind::Micro).await;
        chain_events::report(&mut client, "channel_changed", tx).await;
        // A command completes only after the watcher request is installed.
        let Reply::History(history) = commands
            .history(HistoryQuery::new(64, None, None).unwrap(), deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap()
        else {
            panic!("missing snapshot history")
        };
        assert!(matches!(history.entries()[1].entry.value.as_ref(),
             HistoryValue::ChannelChanged{transaction_hash,..} if *transaction_hash==tx.hash()));
    }
    let updates = if matches!(stage, Snapshot::AfterHandoff) {
        let established = lock_after_snapshot(
            &peer,
            &mut owner,
            &mut client,
            channel,
            &create,
            second.hash(),
        )
        .await;
        let running = node
            .start_channel_updates(established, Default::default())
            .unwrap();
        update_service::open(&running.handle, 1).await;
        Some(running)
    } else {
        None
    };
    let mut last = second.hash();
    for (origin, tx, nonce) in [
        (Role::Initiator, &first, 3u64),
        (Role::Responder, &second, 4u64),
    ] {
        mine(node, Kind::Key).await;
        if role == origin {
            let receipt = client.recv(deadline()).await.unwrap().message;
            assert_eq!(receipt.channel, Some(channel));
            assert_eq!(receipt.tag, "info");
            assert_eq!(receipt.notice, None);
            assert_eq!(
                receipt.info,
                Payload::MinimumDepth {
                    event: "min_depth_achieved".into(),
                    transaction_type: "channel_snapshot_solo_tx".into(),
                    transaction: tx.hash(),
                }
            );
        }
        // A later change on the same watcher orders the negative assertion
        // without sleeps. Extra or misdirected depth reports fail here.
        let deposit = chain_events::onchain(
            network,
            nonce,
            Operation::Deposit {
                channel,
                from: payer().public_key(),
                amount: 1.into(),
                state_hash: [nonce as u8 + 1; 32],
                round: (nonce + 1).into(),
            },
            true,
        );
        admit(node, deposit.clone()).await;
        mine(node, Kind::Micro).await;
        chain_events::report(&mut client, "channel_changed", &deposit).await;
        last = deposit.hash();
    }
    if let Some(updates) = updates {
        chain_events::take(updates).await.session.shutdown().await;
    } else {
        lock_after_snapshot(&peer, &mut owner, &mut client, channel, &create, last)
            .await
            .shutdown()
            .await;
    }
    assert!(within(peer.receive()).await.is_none());
    peer.shutdown().await;
}
