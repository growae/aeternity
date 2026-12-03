use super::*;
use ae_channels::noise::{Role, connection::Connection, session};
use ae_node::channels::{restore::Restored, update_session::Phase};

#[tokio::test]
async fn cached_initiator_solo_keeps_pending_noise_and_queues_rejection_before_connection() {
    super::test(Case::Prepeer(false)).await;
}
#[tokio::test]
async fn cached_initiator_solo_postpones_connected_event_until_signature_rejection() {
    super::test(Case::Prepeer(true)).await;
}
pub(super) async fn run(
    connect_before_reject: bool,
    handle: &node::Handle,
    binding: Binding,
    (a, b, mut ac, _bc): (Restored, Restored, Receiver, Receiver),
) {
    drop(b);
    let raw = a.state.latest_signed().unwrap().1.encode();
    let commands = a.commands(1 << 20);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let budget = Budget::new(8 << 20, 8 << 20).unwrap();
    let token = Token::from_bytes([47; 32]);
    let (mut service, mut resident) = super::start(
        handle,
        service::restored::Request {
            restored: a,
            peer: Peer::Connect {
                address: listener.local_addr().unwrap(),
                admission: Admission::new(8, 8),
                budget: budget.clone(),
                config: Default::default(),
            },
            token: token.clone(),
        },
    );
    up(&mut ac, &token).await;
    let socket = tokio::time::timeout_at(deadline(), listener.accept())
        .await
        .unwrap()
        .unwrap()
        .0;
    commands
        .unilateral(
            ae_channels::unilateral::Kind::CloseSolo,
            Default::default(),
            ae_node::channels::updates::Block::Hash(ae_types::Hash256::ZERO),
            deadline(),
        )
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    signing(&mut ac, Tag::CloseSolo).await;
    let updates = super::active(&mut service).await;
    assert_eq!(updates.status().phase, Phase::AwaitingSignature);
    assert!(!updates.status().peer_connected);
    commands
        .message(
            None,
            Arc::from(responder().public_key().as_ref()),
            Arc::from(b"before handshake".as_slice()),
            deadline(),
        )
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    if !connect_before_reject {
        commands
            .reject_signature(Tag::CloseSolo, 42, deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        update_service::open(&updates, 1).await;
    }
    let peer = Connection::handshake(socket, Role::Responder, b"", Default::default(), deadline())
        .await
        .unwrap();
    let mut peer = session::Session::spawn(peer, budget.clone(), Default::default()).unwrap();
    let message = tokio::time::timeout_at(deadline(), peer.receive())
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(message.message().unwrap(), codec::Message::Inband { info, .. } if info == b"before handshake")
    );
    drop(message);
    peer.sender()
        .post(
            &codec::Message::ChannelReestablishAck(codec::Reestablish {
                chain_hash: &binding.chain,
                channel_id: &binding.channel,
                tx: &raw,
            }),
            deadline(),
        )
        .unwrap();
    peer.sender()
        .post(
            &codec::Message::Inband {
                channel_id: &binding.channel,
                from: responder().public_key().as_ref(),
                to: payer().public_key().as_ref(),
                info: b"ack barrier",
            },
            deadline(),
        )
        .unwrap();
    loop {
        let notice = ac.recv(deadline()).await.unwrap();
        if matches!(&notice.message.info, Payload::Message { info, .. } if info.as_ref() == b"ack barrier")
        {
            break;
        }
    }
    if connect_before_reject {
        let updates::Reply::History(history) = commands
            .history(
                ae_node::channels::client::HistoryQuery::new(64, Some(vec!["drop".into()]), None)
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
        assert!(
            !history
                .entries()
                .iter()
                .any(|entry| entry.entry.tag == "channel_reest_ack")
        );
        assert_eq!(updates.status().phase, Phase::AwaitingSignature);
        assert!(!updates.status().peer_connected);
        commands
            .reject_signature(Tag::CloseSolo, 42, deadline())
            .unwrap()
            .wait(deadline())
            .await
            .unwrap();
        update_service::open(&updates, 1).await;
    }
    let message = tokio::time::timeout_at(deadline(), peer.receive())
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(message.message().unwrap(),codec::Message::UpdateError(ref m) if m.channel_id==binding.channel && m.error_code==42.into())
    );
    drop(message);
    assert!(!updates.status().peer_connected);
    tokio::time::timeout_at(deadline(), async {
        loop {
            let updates::Reply::History(history) = commands
                .history(
                    ae_node::channels::client::HistoryQuery::new(
                        64,
                        Some(vec!["drop".into()]),
                        None,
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
            if history
                .entries()
                .iter()
                .any(|entry| entry.entry.tag == "channel_reest_ack")
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(30), peer.receive())
            .await
            .is_err(),
        "replaced reconnect operation sent a handshake frame"
    );
    commands
        .query(ae_channels::query::Request::Round, 1 << 20, deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    service.stop();
    super::terminal(&mut resident).await;
    peer.shutdown().await;
    super::cache_retired(handle, binding.channel).await;
    assert_eq!(budget.available(), (8 << 20, 8 << 20));
}
