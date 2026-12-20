use super::super::initial_funding::send;
use super::*;
use ae_channels::{
    codec::{Message, Rejected},
    noise::session::Sender,
};
use ae_node::channels::{
    client::{HistoryQuery, HistoryValue},
    update_session::Session,
};
use ae_tx::channels::Update;

#[tokio::test]
async fn initiator_transfer_signing_recovers_from_races_and_timeout() {
    cases(Role::Initiator).await;
}

#[tokio::test]
async fn responder_transfer_signing_recovers_from_races_and_timeout() {
    cases(Role::Responder).await;
}

async fn cases(role: Role) {
    for report in [true, false] {
        for keep_running in [false, true] {
            super::super::run(Case::AdjustmentFailure(Failure::Transfer {
                role,
                report,
                keep_running,
            }))
            .await;
        }
    }
}

pub(super) async fn exercise(
    owner: &mut service::Running,
    other: &mut Session,
    client: &mut Receiver,
    sender: &Sender,
    channel: &[u8; 32],
    role: Role,
    report: bool,
) {
    let (from, to) = match role {
        Role::Initiator => (payer().public_key(), responder().public_key()),
        Role::Responder => (responder().public_key(), payer().public_key()),
    };
    let query = || HistoryQuery::new(128, None, None).unwrap();
    for action in [
        Follow::PeerUpdate,
        Follow::PeerDeposit,
        Follow::PeerWithdraw,
        Follow::LocalTransfer,
        Follow::LocalDeposit,
        Follow::LocalWithdraw,
        Follow::Timeout,
    ] {
        let transfer = Update::Transfer {
            from,
            to,
            amount: 1.into(),
        };
        let reply = owner
            .handle
            .update(
                Arc::from([transfer.clone()]),
                Block::Hash(Hash256::ZERO),
                deadline(),
            )
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        let service::Reply::Prepared(p) = reply else {
            panic!("transfer preparation")
        };
        let request = client.recv(deadline()).await.unwrap().message;
        let Payload::Sign(r) = &request.info else {
            panic!("expected transfer signature")
        };
        assert_eq!(request.channel, Some(*channel));
        assert_eq!(r, &p.request);
        assert_eq!(r.tag, Tag::Update);
        assert_eq!(r.updates(), &[transfer]);
        assert_eq!(r.block_hash(), &[0; 32]);
        assert_eq!(r.signed().transaction().leaf().nonce(), &2u64.into());
        phase(&owner.handle, Phase::AwaitingSignature).await;
        let before = read_history(&owner.handle, query()).await;
        let sign = &before.entries()[0].entry;
        assert_eq!(
            (sign.operation.as_str(), sign.tag.as_str()),
            ("req", "sign")
        );
        assert_eq!(sign.value.as_report(), Some(&request));
        let before = if matches!(action, Follow::PeerUpdate) {
            // A matching conflict left over from an earlier exchange does
            // not cancel a new transfer. Use a marker on the same stream.
            let stale = Rejected {
                channel_id: channel,
                round: 999.into(),
                error_code: 2.into(),
            };
            for message in [
                Message::UpdateError(stale.clone()),
                Message::DepositError(stale.clone()),
                Message::WithdrawError(stale),
            ] {
                send(sender, &message).await;
            }
            send(
                sender,
                &Message::Inband {
                    channel_id: channel,
                    from: to.as_ref(),
                    to: from.as_ref(),
                    info: b"pending",
                },
            )
            .await;
            let marker = client.recv(deadline()).await.unwrap();
            assert!(
                matches!(&marker.message.info, Payload::Message { info, .. } if info.as_ref() == b"pending")
            );
            assert_eq!(owner.handle.status().phase, Phase::AwaitingSignature);
            let marked = read_history(&owner.handle, query()).await;
            assert_eq!(&marked.entries()[2..], before.entries());
            marked
        } else {
            before
        };

        shutdown_ack::compete(owner, sender, channel, action).await;
        update_service::open(&owner.handle, 1).await;
        let timeout = matches!(action, Follow::Timeout);
        let code = if timeout { 3u16 } else { 2 };
        let rejection = Rejected {
            channel_id: channel,
            round: 1.into(),
            error_code: code.into(),
        };
        // Peer races use the incoming tag. Local calls use the pending update.
        let expected = match action {
            Follow::PeerDeposit => Message::DepositError(rejection),
            Follow::PeerWithdraw => Message::WithdrawError(rejection),
            _ => Message::UpdateError(rejection),
        };
        let after = read_history(&owner.handle, query()).await;
        let (head, prior) = after.entries().split_at(1 + usize::from(report));
        assert_eq!(prior, before.entries());
        let sent = &head[0].entry;
        assert_eq!(sent.operation, "snd");
        assert_eq!(
            sent.tag,
            if timeout {
                "undefined"
            } else {
                expected.name()
            }
        );
        let HistoryValue::Peer(frame) = sent.value.as_ref() else {
            panic!("recovery frame")
        };
        assert_eq!(frame.message().unwrap(), expected);
        if report {
            let conflict = client.recv(deadline()).await.unwrap().message;
            assert_eq!(conflict.channel, Some(*channel));
            assert_eq!(conflict.tag, "conflict");
            assert_eq!(
                conflict.info,
                Payload::Conflict {
                    channel: *channel,
                    round: 1.into(),
                    code
                }
            );
            assert_eq!(head[1].entry.operation, "rpt");
            assert_eq!(head[1].entry.tag, "conflict");
            assert_eq!(head[1].entry.value.as_report(), Some(&conflict));
        }
        if !timeout {
            assert_eq!(peer(other).await.message().unwrap(), expected);
        }

        // Observe both ordered streams, including silence when a report is
        // disabled or timeout recovery only records the undefined send.
        owner
            .handle
            .message(
                None,
                Arc::from(to.0),
                Arc::from(b"ready".as_slice()),
                deadline(),
            )
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        assert!(matches!(
            peer(other).await.message().unwrap(),
            Message::Inband { channel_id, info, .. } if channel_id == channel && info == b"ready"
        ));
        send(
            sender,
            &Message::Inband {
                channel_id: channel,
                from: to.as_ref(),
                to: from.as_ref(),
                info: b"received",
            },
        )
        .await;
        let marker = client.recv(deadline()).await.unwrap();
        assert!(
            matches!(&marker.message.info, Payload::Message { info, .. } if info.as_ref() == b"received")
        );
    }
    owner.stop();
    assert!(matches!(
        owner.finish(deadline()).await,
        Err(service::Error::Stopped)
    ));
}
