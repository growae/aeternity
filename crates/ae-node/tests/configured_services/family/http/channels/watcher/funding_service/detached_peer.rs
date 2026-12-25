use super::*;
use ae_channels::adjustment::Kind as Change;
use ae_node::channels::{
    adjustment::Command, client, funding::Event, funding_service::Established,
    update_service as service, update_session, updates::Block,
};

#[tokio::test]
async fn detached_signer_on_peer_retry_returns_transfer_conflict() {
    super::run(Case::DetachedPeer(None)).await;
}

#[tokio::test]
async fn detached_signer_on_peer_retry_returns_deposit_conflict() {
    super::run(Case::DetachedPeer(Some(Change::Deposit))).await;
}

#[tokio::test]
async fn detached_signer_on_peer_retry_returns_withdrawal_conflict() {
    super::run(Case::DetachedPeer(Some(Change::Withdraw))).await;
}

pub(super) async fn run(
    change: Option<Change>,
    handle: &ae_node::runtime::Handle,
    network: &ae_protocol::NetworkProfile,
    pair: (Established, Established, Receiver, Receiver),
) {
    let (a, b, mut ac, bc) = pair;
    let channel = a.channel.id();
    let a = handle.start_channel_updates(a, Default::default()).unwrap();
    let mut b = b.updates(handle, Default::default()).unwrap();
    b.reports().change_log_keep(16).unwrap();

    // Block only the incoming proposal's info report. The peer frame is
    // validated and retained before this bounded mailbox can accept it.
    for _ in 0..32 {
        assert!(
            b.reports()
                .report("info", Payload::Info("open".into()), None, deadline())
                .await
                .unwrap()
        );
    }
    let block = Block::Hash(Hash256::ZERO);
    let mut proposed = match change {
        None => a
            .handle
            .update(update_service::transfer(), block, deadline()),
        Some(kind) => a.handle.adjustment(
            Command {
                kind,
                account: None,
                amount: 17.into(),
                metadata: Arc::from([]),
                options: Default::default(),
                block,
            },
            deadline(),
        ),
    }
    .unwrap();
    proposed.wait(deadline()).await.unwrap();
    let tag = change.map_or(Tag::Update, Change::tag);
    let request = signing(&mut ac, tag).await;
    a.handle
        .submit_signature(tag, sign(&request, network, false), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let frame = loop {
        match b.next_event(deadline()).await.unwrap() {
            Event::Peer(frame) => break frame,
            Event::Chain(_) => (),
            _ => panic!("expected peer proposal"),
        }
    };
    let error = b
        .receive(&frame, Instant::now() + Duration::from_secs(1))
        .await
        .unwrap_err();
    assert!(
        matches!(&error, update_session::Error::Client(e) if matches!(e.as_ref(), client::Error::Timeout)),
        "{error:?}"
    );
    assert_eq!(b.phase(), update_session::Phase::AwaitingSignature);
    assert_eq!(
        b.request().unwrap().tag,
        change.map_or(Tag::UpdateAck, Change::created_tag)
    );
    assert!(b.reports().signing_request().is_none());
    drop(frame);
    drop(bc);

    // Resume the already validated operation without replaying its frame.
    let mut b = handle
        .resume_channel_updates(
            service::Handoff {
                session: b,
                reason: service::Reason::Operational { error, event: None },
            },
            Default::default(),
        )
        .unwrap();
    let conflict = tokio::select! {
        _ = b.finish(deadline()) => panic!("{change:?} lost its owner during recovery"),
        message = ac.recv(deadline()) => message.unwrap(),
    };
    assert_eq!(
        conflict.message.info,
        Payload::Conflict {
            channel,
            round: 1.into(),
            code: 2
        }
    );
    update_service::open(&a.handle, 1).await;
    update_service::open(&b.handle, 1).await;
    assert!(!b.handle.status().connected);
    let service::Reply::History(history) = b
        .handle
        .history(
            client::HistoryQuery::new(
                16,
                Some(vec!["snd".into(), "rcv".into(), "req".into()]),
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
        panic!("expected proposal and error in history")
    };
    let (received, sent) = match change {
        None => ("update", "update_error"),
        Some(Change::Deposit) => ("deposit_created", "deposit_error"),
        Some(Change::Withdraw) => ("withdraw_created", "withdraw_error"),
    };
    let frames = history
        .entries()
        .iter()
        .map(|entry| (entry.entry.operation.as_str(), entry.entry.tag.as_str()))
        .collect::<Vec<_>>();
    assert_eq!(frames, [("snd", sent), ("rcv", received)]);
    update_service::finish(a, b, 1).await;
}
