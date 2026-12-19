use super::*;
use ae_chain::channel::report::Unlocked;
use ae_channels::noise::session::Sender;
use ae_node::channels::{
    client::{self, Event, ExitReason, HistoryQuery, HistoryValue},
    funding::Event as Input,
    watcher::Notification,
};

#[tokio::test]
async fn mutual_closed_replays_watcher_and_peer_casts_in_arrival_order() {
    for which in [Late::Ordered, Late::Reversed] {
        super::super::run(Case::MutualLate(which)).await;
    }
}

#[tokio::test]
async fn mutual_closing_rejects_unhandled_watcher_and_peer_casts() {
    for which in [Late::Deposit, Late::Unlock, Late::Withdraw, Late::Leave] {
        super::super::run(Case::MutualLate(which)).await;
    }
}

#[tokio::test]
async fn mutual_closing_timeout_returns_to_the_solo_close() {
    super::super::run(Case::MutualLate(Late::Timeout)).await;
}

fn sequence(which: Late) -> [Late; 4] {
    let mut order = [Late::Deposit, Late::Unlock, Late::Withdraw, Late::Leave];
    if matches!(which, Late::Reversed) {
        order.reverse();
    }
    order
}

fn depth(which: Late) -> (&'static str, Hash256) {
    match which {
        Late::Deposit => ("deposit", Hash256([81; 32])),
        Late::Withdraw => ("withdraw", Hash256([82; 32])),
        _ => unreachable!(),
    }
}

async fn marker(client: &mut Receiver, peer: &Sender, channel: &[u8; 32]) {
    peer.try_send(
        &codec::Message::Inband {
            channel_id: channel,
            from: responder().public_key().as_ref(),
            to: payer().public_key().as_ref(),
            info: b"marker",
        },
        deadline(),
    )
    .unwrap()
    .wait()
    .await
    .unwrap();
    let message = client.recv(deadline()).await.unwrap().message;
    assert_eq!(message.channel, Some(*channel));
    assert_eq!(message.tag, "message");
    assert!(matches!(&message.info, Payload::Message { info, .. } if info.as_ref() == b"marker"));
}

async fn deliver(
    handle: &ae_node::runtime::Handle,
    mut owner: service::Running,
    peer: &Sender,
    unlock: &Unlocked,
    which: Late,
    pending: usize,
) -> service::Running {
    let event = match which {
        Late::Leave => {
            peer.try_send(
                &codec::Message::Leave {
                    channel_id: &unlock.channel_id,
                },
                deadline(),
            )
            .unwrap()
            .wait()
            .await
            .unwrap();
            return owner;
        }
        Late::Unlock => Notification::Unlocked(Box::new(unlock.clone())),
        Late::Deposit | Late::Withdraw => {
            let (tag, hash) = depth(which);
            Notification::MinimumDepth {
                channel: unlock.channel_id,
                transaction: Some(hash),
                tag: tag.into(),
            }
        }
        _ => unreachable!(),
    };
    // The ordinary handoff helper assumes zero pending inputs. Preserve the
    // earlier casts in this owner's actual inbox across every resumption.
    owner
        .handle
        .handoff(deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let mut handoff = owner
        .finish(deadline())
        .await
        .unwrap()
        .into_handoff()
        .unwrap();
    assert!(matches!(handoff.reason, service::Reason::Requested));
    assert_eq!(handoff.session.pending_inputs(), pending, "{which:?}");
    handoff.reason = service::Reason::Event(Input::Chain(event));
    handle
        .resume_channel_updates(handoff, Default::default())
        .unwrap()
}

pub(super) async fn postpone(
    handle: &ae_node::runtime::Handle,
    mut owner: service::Running,
    client: &mut Receiver,
    peer: &Sender,
    unlock: &Unlocked,
    which: Late,
) -> service::Running {
    for (pending, cast) in sequence(which).into_iter().enumerate() {
        owner = deliver(handle, owner, peer, unlock, cast, pending).await;
        // A later in-band message fences the preceding peer leave even in
        // the reverse sequence. It is handled immediately in both states.
        if matches!(cast, Late::Leave) {
            marker(client, peer, &unlock.channel_id).await;
        }
    }
    let log = read_close_history(&owner.handle, HistoryQuery::new(128, None, None).unwrap()).await;
    assert_eq!(owner.handle.status().phase, Phase::MutualClosed);
    assert!(
        log.entries()
            .iter()
            .all(|row| row.entry.operation != "drop")
    );
    let mut rows = log.entries().iter().map(|row| &row.entry);
    let marker = rows.next().unwrap();
    assert_eq!(
        (marker.operation.as_str(), marker.tag.as_str()),
        ("rpt", "message")
    );
    let received = rows.next().unwrap();
    assert_eq!(
        (received.operation.as_str(), received.tag.as_str()),
        ("rcv", "inband_msg")
    );
    owner
}

pub(super) async fn replayed(owner: &service::Handle, unlock: &Unlocked, which: Late) {
    let query = HistoryQuery::new(5, Some(vec!["drop".into()]), None).unwrap();
    let log = read_close_history(owner, query).await;
    assert_eq!(log.entries().len(), 4);
    for (row, cast) in log.entries().iter().zip(sequence(which).into_iter().rev()) {
        let value = row.entry.value.as_ref();
        match cast {
            Late::Leave => {
                assert_eq!(row.entry.tag, "leave");
                let HistoryValue::Peer(peer) = value else {
                    panic!("missing leave")
                };
                assert_eq!(
                    peer.message().unwrap(),
                    codec::Message::Leave {
                        channel_id: &unlock.channel_id
                    }
                );
            }
            Late::Unlock => {
                assert_eq!(row.entry.tag, "channel_unlocked");
                assert_eq!(
                    value,
                    &HistoryValue::ChannelUnlocked {
                        channel_id: unlock.channel_id,
                        block: unlock.block,
                        channel: unlock.status.channel.serialize().unwrap().into(),
                        changed: false,
                        latest: None,
                    }
                );
            }
            Late::Deposit | Late::Withdraw => {
                let (tag, transaction) = depth(cast);
                assert_eq!(row.entry.tag, "minimum_depth_achieved");
                assert_eq!(
                    value,
                    &HistoryValue::DroppedDepth {
                        channel_id: unlock.channel_id,
                        transaction: Some(transaction),
                        tag: tag.into(),
                    }
                );
            }
            _ => unreachable!(),
        }
    }
    assert_eq!(log.json(4096).unwrap(), b"[]");
}

pub(super) async fn rejected(
    handle: &ae_node::runtime::Handle,
    owner: service::Running,
    client: &mut Receiver,
    peer: &Sender,
    unlock: &Unlocked,
    which: Late,
) {
    phase(&owner.handle, Phase::MutualClosing).await;
    let prior =
        read_close_history(&owner.handle, HistoryQuery::new(128, None, None).unwrap()).await;
    let mut owner = deliver(handle, owner, peer, unlock, which, 0).await;
    let died = client.recv(deadline()).await.unwrap().message;
    assert_eq!(died.channel, Some(unlock.channel_id));
    assert_eq!(died.tag, "info");
    assert_eq!(
        died.info,
        Payload::Died(ExitReason::Atom("protocol_error".into()))
    );
    let debug = client.recv(deadline()).await.unwrap().message;
    assert_eq!(debug.channel, Some(unlock.channel_id));
    assert_eq!(debug.tag, "debug");
    let Payload::Log(entries) = &debug.info else {
        panic!("missing terminal history")
    };
    let (last, earlier) = entries.split_first().unwrap();
    assert_eq!(
        (last.entry.operation.as_str(), last.entry.tag.as_str()),
        ("evt", "close")
    );
    assert_eq!(
        last.entry.value.as_ref(),
        &HistoryValue::Event(Event::CloseAtom("protocol_error".into()))
    );
    assert_eq!(earlier, prior.entries());
    assert!(matches!(
        client.recv(deadline()).await,
        Err(client::Error::Closed)
    ));
    assert!(matches!(
        owner.finish(deadline()).await,
        Err(service::Error::ProtocolError)
    ));
}

pub(super) async fn returned(
    owner: &service::Handle,
    client: &mut Receiver,
    peer: &Sender,
    channel: &[u8; 32],
) {
    phase(owner, Phase::Closing).await;
    marker(client, peer, channel).await;
    let query = HistoryQuery::new(1, Some(vec!["evt".into()]), Some(vec!["close".into()])).unwrap();
    assert!(read_close_history(owner, query).await.entries().is_empty());
    assert_eq!(owner.status().phase, Phase::Closing);
}
