use super::*;
use ae_channels::{
    codec::{self, Message},
    funding::exchange::Failure,
    noise::Role,
};
use ae_node::channels::{
    client::{self, Event, ExitReason, HistoryQuery, HistoryValue},
    update_service::Reply,
};

const TEMPORARY: [u8; 32] = [9; 32];
const OTHER: [u8; 32] = [10; 32];

#[derive(Clone, Copy)]
pub(super) struct Options {
    role: Role,
    temporary: bool,
    final_id: bool,
    queued: bool,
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
            super::run(Case::SignedLock(Options {
                role,
                temporary,
                final_id,
                queued,
            }))
            .await;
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
    let role = options.role;
    let (local, mut peer) = match role {
        Role::Initiator => (initiator, receiver),
        Role::Responder => (receiver, initiator),
    };
    let report = !options.queued;
    let info = !(options.temporary && options.final_id);
    config.reports.log_keep = 64;
    config.reports.flags.set("debug", true).unwrap();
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
            initial_funding::send(
                &sender,
                &Message::FundingSigned(codec::Signed {
                    channel_id: msg.channel_id,
                    block_hash: msg.block_hash,
                    tx: &both.encode(),
                }),
            )
            .await;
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
            let tx = request.transaction().transaction().clone();
            let mut bytes = network.signing_prefix(false);
            bytes.extend(tx.encode());
            let half = SignedTransaction::new(tx, vec![payer().sign(&bytes)]);
            initial_funding::send(
                &sender,
                &Message::FundingCreated(codec::Created {
                    channel_id: &TEMPORARY,
                    block_hash: request.block_hash(),
                    tx: &half.encode(),
                    updates: vec![],
                }),
            )
            .await;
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
