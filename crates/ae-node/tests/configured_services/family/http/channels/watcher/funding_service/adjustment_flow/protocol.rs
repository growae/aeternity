use super::*;
use ae_channels::{
    codec::{Message, Rejected},
    noise::session::Sender,
};
use ae_node::channels::{
    client::{self, Event, ExitReason, HistoryQuery, HistoryValue},
    funding,
    update_session::{Error as UpdateError, Session},
};

#[tokio::test]
async fn half_signed_keeps_the_protocol_close_reason() {
    cases(Phase::AdjustmentHalf).await;
}

#[tokio::test]
async fn waiting_for_depth_keeps_the_protocol_close_reason() {
    cases(Phase::AdjustmentDepth).await;
}

#[tokio::test]
async fn waiting_for_peer_lock_keeps_the_protocol_close_reason() {
    cases(Phase::AdjustmentLocked).await;
}

async fn cases(during: Phase) {
    for kind in [Change::Deposit, Change::Withdraw] {
        for debug in [true, false] {
            for other_channel in [false, true] {
                super::super::run(super::super::Case::AdjustmentFailure(Failure::Protocol {
                    kind,
                    during,
                    debug,
                    other_channel,
                }))
                .await;
            }
        }
    }
}

pub(super) async fn terminal(
    owner: &mut service::Running,
    peer: &mut Session,
    client: &mut Receiver,
    sender: &Sender,
    channel: &[u8; 32],
    case: Failure,
) {
    let Failure::Protocol {
        during,
        debug,
        other_channel,
        ..
    } = case
    else {
        unreachable!()
    };
    phase(&owner.handle, during).await;
    let initial = error_history(&owner.handle).await;
    sender
        .post(
            &Message::UpdateError(Rejected {
                channel_id: channel,
                round: 999.into(),
                error_code: 2.into(),
            }),
            deadline(),
        )
        .unwrap();
    // This matching conflict is a straggler. The marker travels through
    // the same mailbox after it and must leave the adjustment in progress.
    barrier(sender, client, channel).await;
    assert_eq!(owner.handle.status().phase, during);
    assert_eq!(
        error_history(&owner.handle).await.entries(),
        initial.entries()
    );
    drop(initial);
    let prior = read_history(&owner.handle, HistoryQuery::new(128, None, None).unwrap()).await;
    assert!(!prior.entries().is_empty());

    let mut other = *channel;
    other[0] ^= 1;
    sender
        .post(
            &Message::UpdateError(Rejected {
                channel_id: if other_channel { &other } else { channel },
                round: 999.into(),
                error_code: if other_channel { 2.into() } else { 42.into() },
            }),
            deadline(),
        )
        .unwrap();
    let died = client.recv(deadline()).await.unwrap().message;
    assert_eq!(died.channel, Some(*channel));
    assert_eq!(died.tag, "info");
    assert_eq!(
        died.info,
        Payload::Died(ExitReason::Atom("protocol_error".into()))
    );
    if debug {
        let report = client.recv(deadline()).await.unwrap().message;
        assert_eq!(report.channel, Some(*channel));
        assert_eq!(report.tag, "debug");
        let Payload::Log(log) = &report.info else {
            panic!("missing terminal history")
        };
        let (last, earlier) = log.split_first().unwrap();
        assert_eq!(
            (last.entry.operation.as_str(), last.entry.tag.as_str()),
            ("evt", "close")
        );
        assert_eq!(
            last.entry.value.as_ref(),
            &HistoryValue::Event(Event::CloseAtom("protocol_error".into()))
        );
        assert_eq!(earlier, prior.entries());
    }
    assert!(matches!(
        client.recv(deadline()).await,
        Err(client::Error::Closed)
    ));
    assert!(matches!(
        owner.finish(deadline()).await,
        Err(service::Error::ProtocolError)
    ));

    // A bare protocol_error closes the session without sending a peer error.
    // There can still be chain observations from confirming the adjustment.
    let until = deadline();
    loop {
        match peer.next_event(until).await {
            Ok(funding::Event::Chain(_)) => (),
            Err(UpdateError::Funding(error)) if matches!(*error, funding::Error::Closed) => break,
            Ok(_) => panic!("unexpected peer event after the adjustment stopped"),
            Err(error) => panic!("unexpected adjustment exit {error:?}"),
        }
    }
}
