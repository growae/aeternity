use super::*;
use ae_channels::{
    codec::{Message, Rejected},
    noise::{Role, session::Sender},
};
use ae_node::channels::{
    client::{HistoryQuery, HistorySnapshot, HistoryValue},
    funding_service::Established,
    update_service::Reply,
};

#[tokio::test]
async fn initial_lock_wait_drops_adjustment_errors_without_leaking_into_open() {
    super::run(Case::InitialFundingErrors).await;
}

fn early() -> Message<'static> {
    Message::DepositError(Rejected {
        channel_id: &[9; 32],
        round: 1.into(),
        error_code: 5.into(),
    })
}

pub(super) async fn send(sender: &Sender, message: &Message<'_>) {
    sender
        .try_send(message, deadline())
        .unwrap()
        .wait()
        .await
        .unwrap();
}

pub(super) async fn before_create(sender: &Sender) {
    // The same sender subsequently delivers funding_created, so this frame
    // must have reached the responder before it asks for the second signature.
    send(sender, &early()).await;
}

async fn drops(node: &node::Handle) -> HistorySnapshot {
    let owner = node
        .channel_by_role([9; 32], Role::Responder)
        .unwrap()
        .unwrap();
    let query = HistoryQuery::new(
        64,
        Some(vec!["drop".into()]),
        Some(vec!["deposit_error".into(), "withdraw_error".into()]),
    )
    .unwrap();
    let Reply::History(history) = owner
        .commands
        .history(query, deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap()
    else {
        panic!("responder drop history")
    };
    history
}

pub(super) async fn while_signing(node: &node::Handle) {
    assert!(drops(node).await.entries().is_empty());
}

pub(super) async fn awaiting_locked(
    node: &node::Handle,
    sender: &Sender,
    signed: &ae_execution::channels::state::Signed,
) {
    // The replay queue runs before the next command in the new phase.
    assert_eq!(drops(node).await.entries().len(), 1);
    let channel = ae_execution::channels::channel_key(signed).unwrap();
    let expected = [
        early(),
        Message::WithdrawError(Rejected {
            channel_id: &channel,
            round: 2.into(),
            error_code: 5.into(),
        }),
        Message::DepositError(Rejected {
            channel_id: &channel,
            round: 3.into(),
            error_code: 2.into(),
        }),
        Message::WithdrawError(Rejected {
            channel_id: &[77; 32],
            round: 4.into(),
            error_code: 128.into(),
        }),
    ];
    for frame in &expected[1..] {
        send(sender, frame).await;
    }

    // Wait for the responder's actual history before permitting confirmation.
    let history = within(async {
        loop {
            let snapshot = drops(node).await;
            if snapshot.entries().len() >= expected.len() {
                break snapshot;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert_eq!(history.entries().len(), expected.len());
    for (entry, frame) in history.entries().iter().zip(expected.iter().rev()) {
        assert_eq!(entry.entry.operation, "drop");
        assert_eq!(entry.entry.tag, frame.name());
        let HistoryValue::Peer(peer) = entry.entry.value.as_ref() else {
            panic!("typed peer frame")
        };
        assert_eq!(&peer.message().unwrap(), frame);
        assert_eq!(
            peer.encoded().unwrap(),
            frame.encode(Default::default()).unwrap()
        );
    }
}

pub(super) fn after_open(initiator: &Established, responder: &Established) {
    let tags = ["deposit_error".into(), "withdraw_error".into()];
    let operations = ["drop".into()];
    for (owner, count) in [(initiator, 0), (responder, 4)] {
        assert_eq!(
            owner
                .reports
                .history(64, Some(&operations), Some(&tags))
                .len(),
            count
        );
    }
}

#[tokio::test]
async fn signed_funding_consumes_matching_conflicts_before_open_handoff() {
    for role in [Role::Initiator, Role::Responder] {
        super::run(Case::SignedFundingErrors(role)).await;
    }
}

// True means the frame must be postponed to the next owner.
pub(super) fn signed_errors(channel: &[u8; 32]) -> [(Message<'_>, bool); 7] {
    let error = |code: u16| Rejected {
        channel_id: channel,
        round: 999.into(),
        error_code: code.into(),
    };
    assert_ne!(channel, &[9; 32]);
    [
        (Message::UpdateError(error(2)), false),
        (Message::WithdrawError(error(5)), true),
        (Message::DepositError(error(2)), false),
        (
            Message::DepositError(Rejected {
                channel_id: &[9; 32],
                ..error(2)
            }),
            true,
        ),
        (Message::WithdrawError(error(2)), false),
        (Message::UpdateError(error(42)), true),
        (Message::ShutdownError(error(2)), true),
    ]
}

pub(super) async fn signed_wait(
    node: &node::Handle,
    role: Role,
    sender: &Sender,
    signed: &ae_execution::channels::state::Signed,
) {
    let channel = ae_execution::channels::channel_key(signed).unwrap();
    let owner = node.channel_by_role(channel, role).unwrap().unwrap();
    let reply = owner
        .commands
        .assume_minimum_depth(signed.hash(), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    assert!(matches!(reply, Reply::Done));
    // This command runs after the injected depth callback. The other
    // participant still needs the next key before it can send its lock.
    let query = HistoryQuery::new(
        1,
        Some(vec!["snd".into()]),
        Some(vec!["funding_locked".into()]),
    )
    .unwrap();
    let Reply::History(history) = owner
        .commands
        .history(query, deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap()
    else {
        panic!("signed funding history")
    };
    assert_eq!(history.entries().len(), 1);
    // The peer's actual lock will follow these frames on the same stream.
    for (frame, _) in signed_errors(&channel) {
        send(sender, &frame).await;
    }
}

pub(super) fn signed_handoff(owner: &mut Established) {
    let channel = owner.channel.id();
    let frames = signed_errors(&channel);
    let tags: Vec<_> = frames.iter().map(|(m, _)| m.name().to_owned()).collect();
    assert!(owner.reports.history(64, None, Some(&tags)).is_empty());
    assert_eq!(owner.pending_inputs(), 4);
    for (expected, _) in frames.into_iter().filter(|(_, postponed)| *postponed) {
        let frame = owner.take_postponed_peer().unwrap().unwrap();
        assert_eq!(frame.message().unwrap(), expected);
    }
    assert_eq!(owner.pending_inputs(), 0);
}
