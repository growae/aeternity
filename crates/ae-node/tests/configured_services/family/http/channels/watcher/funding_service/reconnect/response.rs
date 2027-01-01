use super::*;
use ae_channels::{
    adjustment::Kind as Change, opening::reconnect::Transport, signing::abort::Code,
};
use ae_node::channels::{
    update_service as service,
    update_session::{Phase, Session},
};

#[tokio::test]
async fn restored_responder_replays_postponed_proposals_after_client_abort() {
    for kind in [
        Queued::Update,
        Queued::Adjustment(Change::Deposit),
        Queued::Adjustment(Change::Withdraw),
    ] {
        for pair in [(Queued::Shutdown, kind), (kind, Queued::Shutdown)] {
            super::super::run(super::super::Case::Reconnect(Case::Response(
                pair.0,
                pair.1,
                Decision::Abort,
            )))
            .await;
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Decision {
    Abort,
    Sign,
}

#[tokio::test]
async fn restored_responder_signs_postponed_proposals_after_aborting_shutdown() {
    for kind in [
        Queued::Update,
        Queued::Adjustment(Change::Deposit),
        Queued::Adjustment(Change::Withdraw),
    ] {
        super::super::run(super::super::Case::Reconnect(Case::Response(
            Queued::Shutdown,
            kind,
            Decision::Sign,
        )))
        .await;
    }
}

async fn onchain(
    client: &mut Receiver,
    expected: &str,
    signed: &ae_execution::channels::state::Signed,
) {
    let message = client.recv(deadline()).await.unwrap().message;
    assert!(
        matches!(&message.info, Payload::OnChain {transaction,info,..} if transaction.as_ref()==signed.encode() && info==expected),
        "{message:?}"
    );
}

async fn complete(
    handle: &node::Handle,
    live: &mut service::Running,
    client: &mut Receiver,
    peer: &mut Transport,
    kind: Queued,
    signed: ae_execution::channels::state::Signed,
) -> service::Handoff {
    let channel = peer.binding().channel;
    let (notice, tag) = kind.tags();
    live.handle
        .submit_signature(tag, signed.clone(), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let raw = signed.encode();
    let ack = codec::Signed {
        channel_id: &channel,
        block_hash: &[0; 32],
        tx: &raw,
    };
    let frame = peer.receive(deadline()).await.unwrap();
    match kind {
        Queued::Update => assert_eq!(
            frame.message().unwrap(),
            codec::Message::UpdateAck(codec::Data {
                channel_id: &channel,
                data: &raw
            })
        ),
        Queued::Adjustment(Change::Deposit) => {
            assert_eq!(frame.message().unwrap(), codec::Message::DepositSigned(ack))
        }
        Queued::Adjustment(Change::Withdraw) => assert_eq!(
            frame.message().unwrap(),
            codec::Message::WithdrawSigned(ack)
        ),
        Queued::Shutdown => unreachable!(),
    }
    drop(frame);
    if let Queued::Adjustment(change) = kind {
        onchain(client, notice, &signed).await;
        assert_eq!(live.handle.status().round, 1.into());
        // The proposing peer publishes the co-signed transaction.
        admit(handle, Arc::new(signed.clone())).await;
        mine(handle, Kind::Micro).await;
        onchain(client, "channel_changed", &signed).await;
        mine(handle, Kind::Key).await;
        let locked = format!("{}_locked", change.name());
        assert_eq!(
            client.recv(deadline()).await.unwrap().message.info,
            Payload::Info(format!("own_{locked}"))
        );
        let hash = signed.hash();
        let data = codec::Data {
            channel_id: &channel,
            data: &hash.0,
        };
        let lock = match change {
            Change::Deposit => codec::Message::DepositLocked(data),
            Change::Withdraw => codec::Message::WithdrawLocked(data),
        };
        assert_eq!(
            peer.receive(deadline()).await.unwrap().message().unwrap(),
            lock
        );
        assert_eq!(live.handle.status().round, 1.into());
        initial_funding::send(&peer.sender(), &lock).await;
        assert_eq!(
            client.recv(deadline()).await.unwrap().message.info,
            Payload::Info(locked)
        );
    }
    assert_eq!(update_service::update(client, 2).await, raw);
    update_service::open(&live.handle, 2).await;
    let saved = paused(live).await;
    assert_eq!(
        saved.session.state().latest_signed().unwrap(),
        (2.into(), &signed)
    );
    saved
}

async fn paused(live: &mut service::Running) -> service::Handoff {
    live.handle
        .handoff(deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let saved = live
        .finish(deadline())
        .await
        .unwrap()
        .into_handoff()
        .unwrap();
    assert!(matches!(saved.reason, service::Reason::Requested));
    assert!(saved.session.peer_connected());
    saved
}

async fn expect_request(client: &mut Receiver, proposal: &PeerProposal) {
    let (info, tag) = proposal.kind.tags();
    let notice = client.recv(deadline()).await.unwrap().message;
    assert_eq!(notice.tag, "info");
    assert_eq!(notice.info, Payload::Info(info.into()));
    let sign = client.recv(deadline()).await.unwrap().message;
    assert_eq!(sign.tag, tag.name());
    let Payload::Sign(req) = &sign.info else {
        panic!("missing signature request")
    };
    assert_eq!(req.tag, tag);
    assert_eq!(req.signed_bytes(), proposal.tx);
    assert_eq!(req.updates(), proposal.updates);
    assert_eq!(req.block_hash(), &[0; 32]);
}

async fn abort(live: &service::Running, client: &mut Receiver, peer: &mut Transport, kind: Queued) {
    let result = live
        .handle
        .abort_signature(Some(kind.tags().1), Code::Integer(42), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    assert!(matches!(result, service::Reply::Done));
    assert_eq!(
        client.recv(deadline()).await.unwrap().message.info,
        Payload::Info("aborted_update".into())
    );
    let channel = peer.binding().channel;
    let reason = codec::Rejected {
        channel_id: &channel,
        round: 1.into(),
        error_code: 42.into(),
    };
    let expected = match kind {
        Queued::Shutdown => codec::Message::ShutdownError(reason),
        Queued::Update => codec::Message::UpdateError(reason),
        Queued::Adjustment(Change::Deposit) => codec::Message::DepositError(reason),
        Queued::Adjustment(Change::Withdraw) => codec::Message::WithdrawError(reason),
    };
    let frame = peer.receive(deadline()).await.unwrap();
    assert_eq!(frame.message().unwrap(), expected);
}

pub(super) async fn exercise(
    handle: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    session: Box<Session>,
    client: &mut Receiver,
    peer: &mut Transport,
    [first, second]: [PeerProposal; 2],
    decision: Decision,
) {
    let before = session.state();
    let start = service::Handoff {
        session: *session,
        reason: service::Reason::Requested,
    };
    let mut live = handle
        .resume_channel_updates(start, Default::default())
        .unwrap();
    let channel = peer.binding().channel;
    let sender = peer.sender();
    initial_funding::send(&sender, &first.frame(&channel)).await;
    expect_request(client, &first).await;
    initial_funding::send(&sender, &second.frame(&channel)).await;
    // The later message is a barrier on the same ordered connection.
    let from = payer().public_key().0;
    let to = responder().public_key().0;
    initial_funding::send(
        &sender,
        &codec::Message::Inband {
            channel_id: &channel,
            from: &from,
            to: &to,
            info: b"next",
        },
    )
    .await;
    assert_eq!(
        client.recv(deadline()).await.unwrap().message.info,
        Payload::Message {
            from: from.as_slice().into(),
            to: to.as_slice().into(),
            info: b"next".as_slice().into()
        }
    );
    let saved = paused(&mut live).await;
    assert_eq!(saved.session.phase(), Phase::AwaitingSignature);
    assert_eq!(saved.session.pending_inputs(), 1);
    assert_eq!(saved.session.request().unwrap().signed_bytes(), first.tx);
    live = handle
        .resume_channel_updates(saved, Default::default())
        .unwrap();
    abort(&live, client, peer, first.kind).await;
    expect_request(client, &second).await;
    let saved = match decision {
        Decision::Abort => {
            abort(&live, client, peer, second.kind).await;
            let saved = paused(&mut live).await;
            assert_eq!(
                saved.session.state().serialize(Default::default()).unwrap(),
                before.serialize(Default::default()).unwrap()
            );
            saved
        }
        Decision::Sign => {
            let next = paused(&mut live).await;
            assert_eq!(next.session.pending_inputs(), 0);
            let request = next.session.request().unwrap();
            assert_eq!(request.signed_bytes(), second.tx);
            let signed = sign(request, network, true);
            live = handle
                .resume_channel_updates(next, Default::default())
                .unwrap();
            let saved = complete(handle, &mut live, client, peer, second.kind, signed).await;
            let from = payer().public_key();
            let to = responder().public_key();
            let a = before.balance(from).unwrap().unwrap();
            let b = before.balance(to).unwrap().unwrap();
            let (a, b) = match second.kind {
                Queued::Update => (a.checked_sub(&3.into()).unwrap(), b.add(&3.into())),
                Queued::Adjustment(Change::Deposit) => (a.add(&3.into()), b),
                Queued::Adjustment(Change::Withdraw) => (a.checked_sub(&3.into()).unwrap(), b),
                Queued::Shutdown => unreachable!(),
            };
            assert_eq!(saved.session.state().balance(from).unwrap(), Some(a));
            assert_eq!(saved.session.state().balance(to).unwrap(), Some(b));
            saved
        }
    };
    assert_eq!(saved.session.phase(), Phase::Open);
    assert_eq!(saved.session.pending_inputs(), 0);
    assert!(saved.session.request().is_none());
    assert_eq!(
        saved
            .session
            .cache()
            .fetch(deadline())
            .await
            .unwrap()
            .state
            .serialize(Default::default())
            .unwrap(),
        saved.session.state().serialize(Default::default()).unwrap()
    );
    saved.session.shutdown().await;
}
