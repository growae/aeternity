use super::super::{initial_funding::send, mutual::outer::proposal};
use super::*;
use ae_channels::{
    codec::{self, Message, Rejected},
    noise::{Role, session::Sender},
};
use ae_node::channels::{
    client::{self, Event, ExitReason, HistoryQuery, HistorySnapshot, HistoryValue},
    update_session::Session,
};

#[tokio::test]
async fn deposit_shutdown_ack_retains_update_conflicts() {
    cases(Change::Deposit).await;
}

#[tokio::test]
async fn withdraw_shutdown_ack_retains_update_conflicts() {
    cases(Change::Withdraw).await;
}

const COMPETITORS: [Follow; 7] = [
    Follow::PeerUpdate,
    Follow::PeerDeposit,
    Follow::PeerWithdraw,
    Follow::LocalTransfer,
    Follow::LocalDeposit,
    Follow::LocalWithdraw,
    Follow::Timeout,
];

#[tokio::test]
async fn rejected_transfer_shutdown_ack_retains_update_conflicts_and_timeout() {
    for action in COMPETITORS {
        super::super::run(Case::AdjustmentFailure(
            Failure::ShutdownAfterTransferRejection(action),
        ))
        .await;
    }
}

async fn cases(kind: Change) {
    for action in COMPETITORS {
        super::super::run(Case::AdjustmentFailure(Failure::ShutdownAck {
            kind,
            action,
        }))
        .await;
    }
}

#[tokio::test]
async fn open_shutdown_ack_timeout_preserves_close_history() {
    super::super::run(Case::AdjustmentFailure(Failure::ShutdownControl {
        closing: false,
    }))
    .await;
}

#[tokio::test]
async fn closing_shutdown_ack_timeout_replays_postponed_input() {
    super::super::run(Case::AdjustmentFailure(Failure::ShutdownControl {
        closing: true,
    }))
    .await;
}

async fn history(owner: &service::Running) -> HistorySnapshot {
    read_history(&owner.handle, HistoryQuery::new(128, None, None).unwrap()).await
}

async fn shutdown(
    network: &ae_protocol::NetworkProfile,
    owner: &service::Running,
    other: &mut Session,
    client: &mut Receiver,
    sender: &Sender,
    channel: &[u8; 32],
    before_activation: Option<&ae_node::runtime::Handle>,
) -> HistorySnapshot {
    // The peer proposes a close using the stable ledger, before any peer lock.
    let close = other
        .prepare_mutual_close(Default::default(), Block::Hash(Hash256::ZERO), deadline())
        .await
        .unwrap();
    let tx = proposal(network, Role::Initiator, &close.request, *channel);
    let message = Message::Shutdown(codec::Signed {
        channel_id: channel,
        block_hash: close.request.block_hash(),
        tx: &tx,
    });
    if let Some(handle) = before_activation {
        send(sender, &message).await;
        // Fence the ignored proposal with an in-band message before mining.
        barrier(sender, client, channel).await;
        assert_eq!(owner.handle.status().phase, Phase::Closing);
        mine(handle, Kind::Key).await;
    }
    send(sender, &message).await;
    let notice = client.recv(deadline()).await.unwrap().message;
    assert_eq!(notice.channel, Some(*channel));
    assert_eq!(notice.info, Payload::Info("shutdown".into()));
    let request = client.recv(deadline()).await.unwrap().message;
    let Payload::Sign(ack) = &request.info else {
        panic!("expected shutdown acknowledgment")
    };
    assert_eq!(ack.tag, Tag::ShutdownAck);
    assert_eq!(ack.signed().encode(), tx);
    phase(&owner.handle, Phase::AwaitingSignature).await;
    let before = history(owner).await;
    let rows = before.entries();
    for (row, expected) in rows
        .iter()
        .zip([("req", "sign"), ("rpt", "info"), ("rcv", "shutdown")])
    {
        assert_eq!(
            (row.entry.operation.as_str(), row.entry.tag.as_str()),
            expected
        );
    }
    assert_eq!(rows[0].entry.value.as_report(), Some(&request));
    assert_eq!(rows[1].entry.value.as_report(), Some(&notice));
    let HistoryValue::Peer(frame) = rows[2].entry.value.as_ref() else {
        panic!("expected peer shutdown")
    };
    assert_eq!(frame.message().unwrap(), message);
    before
}

// The signing callback dispatches these races by tag before reading the body.
fn incoming(channel: &[u8; 32], action: Follow) -> Message<'_> {
    let created = codec::Created {
        channel_id: channel,
        block_hash: &[0; 32],
        tx: &[],
        updates: vec![],
    };
    match action {
        Follow::PeerUpdate => Message::Update(created),
        Follow::PeerDeposit => Message::DepositCreated(created),
        Follow::PeerWithdraw => Message::WithdrawCreated(created),
        _ => unreachable!(),
    }
}

async fn expire_signature() {
    // The history query was serviced in awaiting_signature. Advance only
    // after that event has rearmed the ten-second signing timer.
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(11)).await;
    tokio::time::resume();
}

pub(super) async fn compete(
    owner: &service::Running,
    sender: &Sender,
    channel: &[u8; 32],
    action: Follow,
) {
    match action {
        Follow::PeerUpdate | Follow::PeerDeposit | Follow::PeerWithdraw => {
            send(sender, &incoming(channel, action)).await;
        }
        Follow::Timeout => expire_signature().await,
        _ => {
            let mut ticket = match action {
                Follow::LocalTransfer => owner.handle.update(
                    update_service::transfer(),
                    Block::Hash(Hash256::ZERO),
                    deadline(),
                ),
                Follow::LocalDeposit => owner
                    .handle
                    .adjustment(command(Change::Deposit, None), deadline()),
                Follow::LocalWithdraw => owner
                    .handle
                    .adjustment(command(Change::Withdraw, None), deadline()),
                _ => unreachable!(),
            }
            .unwrap();
            assert!(matches!(
                ticket.wait(deadline()).await.unwrap(),
                service::Reply::Conflict
            ));
        }
    }
}

pub(super) async fn reject_transfer(owner: &service::Handle) {
    use ae_node::channels::{execution, update_session, updates};
    use ae_tx::channels::Update;

    let over = vec![Update::Transfer {
        from: payer().public_key(),
        to: responder().public_key(),
        amount: 3_000_000_000_000_000u64.into(),
    }];
    let error = owner
        .update(over.into(), Block::Hash(Hash256::ZERO), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap_err();
    let service::CommandError::Round(error) = error else {
        panic!("expected rejected transfer")
    };
    let update_session::Error::Execution(error) = *error else {
        panic!("expected execution error")
    };
    let updates::Error::Execution(execution::Error::Execution(
        ae_chain::channel::execution::Error::Rejected(Some(reason)),
    )) = *error
    else {
        panic!("expected native rejection")
    };
    assert_eq!(reason.tag, "insufficient_balance");
    assert!(!reason.tuple);
    update_service::open(owner, 1).await;
}

pub(super) async fn recover(
    network: &ae_protocol::NetworkProfile,
    owner: &mut service::Running,
    other: &mut Session,
    client: &mut Receiver,
    sender: &Sender,
    channel: &[u8; 32],
    action: Follow,
) {
    let before = shutdown(network, owner, other, client, sender, channel, None).await;
    compete(owner, sender, channel, action).await;
    let timeout = matches!(action, Follow::Timeout);
    let code = if timeout { 3 } else { 2 };
    let conflict = client.recv(deadline()).await.unwrap().message;
    assert_eq!(conflict.channel, Some(*channel));
    assert_eq!(
        conflict.info,
        Payload::Conflict {
            channel: *channel,
            round: 1.into(),
            code
        }
    );
    update_service::open(&owner.handle, 1).await;
    let rejection = Rejected {
        channel_id: channel,
        round: 1.into(),
        error_code: code.into(),
    };
    let expected = match action {
        Follow::PeerUpdate | Follow::Timeout => Message::UpdateError(rejection),
        Follow::PeerDeposit => Message::DepositError(rejection),
        Follow::PeerWithdraw => Message::WithdrawError(rejection),
        _ => Message::ShutdownError(rejection),
    };
    let after = history(owner).await;
    let (head, prior) = after.entries().split_at(2);
    assert_eq!(prior, before.entries());
    assert_eq!(head[0].entry.operation, "snd");
    assert_eq!(
        head[0].entry.tag,
        if timeout {
            "undefined"
        } else {
            expected.name()
        }
    );
    let HistoryValue::Peer(frame) = head[0].entry.value.as_ref() else {
        panic!("expected recovery entry")
    };
    assert_eq!(frame.message().unwrap(), expected);
    assert_eq!(head[1].entry.operation, "rpt");
    assert_eq!(head[1].entry.tag, "conflict");
    assert_eq!(head[1].entry.value.as_report(), Some(&conflict));
    if !timeout {
        assert_eq!(peer(other).await.message().unwrap(), expected);
    }
    // A timeout records an undefined send without a peer error. Check the
    // next ordered frame for both an extra reply and a missing recovery.
    owner
        .handle
        .message(
            None,
            Arc::from(responder().public_key().0),
            Arc::from(b"after ack".as_slice()),
            deadline(),
        )
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    assert!(
        matches!(peer(other).await.message().unwrap(),Message::Inband{channel_id,info,..} if channel_id==channel && info==b"after ack")
    );
    stop(owner).await;
}

async fn stop(owner: &mut service::Running) {
    owner.stop();
    assert!(matches!(
        owner.finish(deadline()).await,
        Err(service::Error::Stopped)
    ));
}

pub(super) async fn control(
    handle: &ae_node::runtime::Handle,
    network: &ae_protocol::NetworkProfile,
    (owner, client): (&mut service::Running, &mut Receiver),
    other: &mut Session,
    sender: &Sender,
    channel: &[u8; 32],
    closing: bool,
) {
    if closing {
        owner
            .handle
            .unilateral(
                ae_channels::unilateral::Kind::CloseSolo,
                Default::default(),
                Block::Hash(Hash256::ZERO),
                deadline(),
            )
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        let r = signing(client, Tag::CloseSolo).await;
        submit(&owner.handle, Tag::CloseSolo, sign(&r, network, false)).await;
        mine(handle, Kind::Micro).await;
        while client.recv(deadline()).await.unwrap().message.info != Payload::Info("closing".into())
        {
        }
        phase(&owner.handle, Phase::Closing).await;
    }
    let initial = shutdown(
        network,
        owner,
        other,
        client,
        sender,
        channel,
        closing.then_some(handle),
    )
    .await;
    let update = incoming(channel, Follow::PeerUpdate);
    send(sender, &update).await;
    barrier(sender, client, channel).await;
    assert_eq!(owner.handle.status().phase, Phase::AwaitingSignature);
    let before = history(owner).await;
    // Only the in-band marker and its client report have been recorded.
    assert_eq!(&before.entries()[2..], initial.entries());
    expire_signature().await;
    if closing {
        phase(&owner.handle, Phase::Closing).await;
        let after = history(owner).await;
        let (drop, prior) = after.entries().split_first().unwrap();
        assert_eq!(prior, before.entries());
        assert_eq!(drop.entry.operation, "drop");
        assert_eq!(drop.entry.tag, "update");
        let HistoryValue::Peer(frame) = drop.entry.value.as_ref() else {
            panic!("expected postponed update")
        };
        assert_eq!(frame.message().unwrap(), update);
        barrier(sender, client, channel).await;
        stop(owner).await;
    } else {
        let timeout = client.recv(deadline()).await.unwrap().message;
        assert_eq!(timeout.info, Payload::Info("timeout".into()));
        let died = client.recv(deadline()).await.unwrap().message;
        assert_eq!(died.info, Payload::Died(ExitReason::Atom("normal".into())));
        let debug = client.recv(deadline()).await.unwrap().message;
        for report in [&timeout, &died, &debug] {
            assert_eq!(report.channel, Some(*channel));
        }
        let Payload::Log(entries) = &debug.info else {
            panic!("expected terminal history")
        };
        let (head, prior) = entries.split_at(2);
        assert_eq!(prior, before.entries());
        assert_eq!(head[0].entry.value.as_report(), Some(&timeout));
        assert_eq!(head[1].entry.operation, "evt");
        assert_eq!(head[1].entry.tag, "close");
        assert_eq!(
            head[1].entry.value.as_ref(),
            &HistoryValue::Event(Event::CloseTimeout("awaiting_signature".into()))
        );
        assert!(matches!(
            client.recv(deadline()).await,
            Err(client::Error::Closed)
        ));
        assert!(
            matches!(owner.finish(deadline()).await,Err(service::Error::EventTimeout(state)) if state=="awaiting_signature")
        );
    }
}
