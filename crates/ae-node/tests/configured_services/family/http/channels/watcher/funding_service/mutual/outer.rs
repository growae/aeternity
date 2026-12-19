use super::*;
use ae_channels::{
    codec::{Message, Rejected},
    noise::{Role, session::Sender},
};
use ae_node::channels::client::{self, ExitReason, HistoryQuery, HistoryValue};

#[tokio::test]
async fn open_shutdown_keeps_history_for_temporary_and_other_ids() {
    cases(false).await;
}

#[tokio::test]
async fn closing_shutdown_keeps_history_for_temporary_and_other_ids() {
    cases(true).await;
}

async fn cases(closing: bool) {
    for role in [Role::Initiator, Role::Responder] {
        for temporary in [true, false] {
            super::super::run(Case::MutualLate(Late::Outer {
                role,
                closing,
                temporary,
            }))
            .await;
        }
    }
}

pub(super) fn id(peer: &Established, temporary: bool) -> [u8; 32] {
    let initial = peer.channel.negotiation().temporary_id().unwrap();
    let channel = peer.channel.id();
    assert_ne!(initial, channel);
    if temporary {
        return initial;
    }
    let mut other = channel;
    other[0] ^= 1;
    assert_ne!(other, initial);
    other
}

// The peer signs its real proposal for this channel. Only the outer ID differs.
pub(in super::super) fn proposal(
    network: &ae_protocol::NetworkProfile,
    owner: Role,
    request: &ae_channels::signing::Request,
    channel: [u8; 32],
) -> Vec<u8> {
    let peer = match owner {
        Role::Initiator => responder(),
        Role::Responder => payer(),
    };
    let transaction = request.signed().transaction().clone();
    let mut bytes = network.signing_prefix(false);
    bytes.extend(transaction.encode());
    let signed = SignedTransaction::new(transaction, vec![peer.sign(&bytes)]);
    signed
        .verify_signers(
            &[peer.public_key()],
            network,
            network.protocol_at(1).unwrap(),
            false,
        )
        .unwrap();
    ae_channels::mutual::expected(&signed, channel).unwrap();
    signed.encode()
}

pub(super) async fn check(
    network: &ae_protocol::NetworkProfile,
    role: Role,
    expected: Phase,
    (owner, client): (&mut service::Running, &mut Receiver),
    (peer, peer_client): (&mut service::Running, &mut Receiver),
    sender: &Sender,
    (channel, outside): ([u8; 32], [u8; 32]),
) {
    phase(&owner.handle, expected).await;
    phase(&peer.handle, expected).await;
    let r = request(&peer.handle, peer_client, None, 0).await;
    let tx = proposal(network, role, &r, channel);
    let (me, other) = match role {
        Role::Initiator => (payer(), responder()),
        Role::Responder => (responder(), payer()),
    };

    // The notice with this same outer ID is dropped. The following in-band
    // marker confirms it was processed before the shutdown request.
    let notice = Message::ShutdownError(Rejected {
        channel_id: &outside,
        round: 1.into(),
        error_code: 2.into(),
    });
    let send = super::super::initial_funding::send;
    send(sender, &notice).await;
    send(
        sender,
        &Message::Inband {
            channel_id: &channel,
            from: other.public_key().as_ref(),
            to: me.public_key().as_ref(),
            info: b"after shutdown error",
        },
    )
    .await;
    let marker = client.recv(deadline()).await.unwrap().message;
    assert_eq!(marker.channel, Some(channel));
    assert!(
        matches!(&marker.info, Payload::Message { info, .. } if info.as_ref() == b"after shutdown error")
    );
    assert_eq!(owner.handle.status().phase, expected);
    let before =
        read_close_history(&owner.handle, HistoryQuery::new(128, None, None).unwrap()).await;
    let mut dropped = before
        .entries()
        .iter()
        .filter(|row| row.entry.operation == "drop" && row.entry.tag == "shutdown_error");
    let HistoryValue::Peer(frame) = dropped.next().unwrap().entry.value.as_ref() else {
        panic!("dropped shutdown error")
    };
    assert_eq!(frame.message().unwrap(), notice);
    assert!(dropped.next().is_none());

    send(
        sender,
        &Message::Shutdown(codec::Signed {
            channel_id: &outside,
            block_hash: r.block_hash(),
            tx: &tx,
        }),
    )
    .await;
    let death = client.recv(deadline()).await.unwrap().message;
    assert_eq!(death.channel, Some(channel));
    assert_eq!(death.tag, "info");
    assert_eq!(
        death.info,
        Payload::Died(ExitReason::Exception("function_clause".into()))
    );
    let debug = client.recv(deadline()).await.unwrap().message;
    assert_eq!(debug.channel, Some(channel));
    assert_eq!(debug.tag, "debug");
    let Payload::Log(log) = &debug.info else {
        panic!("missing history")
    };
    assert_eq!(log.as_ref(), before.entries());
    assert!(matches!(
        client.recv(deadline()).await,
        Err(client::Error::Closed)
    ));
    assert!(matches!(
        owner.finish(deadline()).await,
        Err(service::Error::NativeException("function_clause"))
    ));
    peer.stop();
    assert!(peer.finish(deadline()).await.is_err());
}
