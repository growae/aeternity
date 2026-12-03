use super::*;
use ae_node::channels::{funding_service as funding, update_service as service, updates::Block};

#[tokio::test]
async fn funding_wrong_tag_is_postponed_until_locked_state_rejects_it() {
    super::run(Case::SignatureProtocol).await;
}
#[tokio::test]
async fn original_signature_mailbox_survives_funding_and_update_handoffs() {
    super::run(Case::SignatureMailbox).await;
}
pub(super) async fn protocol(
    network: &ae_protocol::NetworkProfile,
    (mut a, mut ac, mut b, mut bc): (funding::Running, Receiver, funding::Running, Receiver),
    request: Arc<ae_channels::signing::Request>,
) {
    let signed = sign(&request, network, false);
    let mut wrong = a
        .handle
        .submit_signature(SignTag::FundingCreated, signed.clone(), deadline())
        .unwrap();
    assert!(matches!(
        wrong.wait(Instant::now() + Duration::from_millis(10)).await,
        Err(CommandError::Timeout)
    ));
    a.handle
        .submit_signature(SignTag::Create, signed, deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let request = signing(&mut bc, Tag::FundingCreated).await;
    assert!(matches!(
        wrong.wait(Instant::now() + Duration::from_millis(10)).await,
        Err(CommandError::Timeout)
    ));
    b.handle
        .submit_signature(
            SignTag::FundingCreated,
            sign(&request, network, true),
            deadline(),
        )
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    transaction_report(&mut ac, "funding_signed").await;
    assert!(matches!(
        wrong.wait(deadline()).await,
        Err(CommandError::Protocol)
    ));
    assert!(matches!(
        a.finish(deadline()).await,
        Err(Error::Opening(opening::Error::Protocol))
    ));
    assert_eq!(
        ac.recv(deadline()).await.unwrap().message.info,
        Payload::Died(ae_node::channels::client::ExitReason::Atom(
            "protocol_error".into()
        ))
    );
    b.stop();
    let _ = b.finish(deadline()).await;
}
pub(super) async fn mailbox(
    handle: &ae_node::runtime::Handle,
    network: &ae_protocol::NetworkProfile,
    (a, b, mut ac, mut bc): (
        funding::Established,
        funding::Established,
        Receiver,
        Receiver,
    ),
    original: funding::Handle,
    signed: ae_execution::channels::state::Signed,
) {
    let mut first = original
        .submit_signature(SignTag::Create, signed.clone(), deadline())
        .unwrap();
    assert!(matches!(
        first.wait(Instant::now() + Duration::from_millis(10)).await,
        Err(CommandError::Timeout)
    ));
    let mut a = handle.start_channel_updates(a, Default::default()).unwrap();
    let b = handle.start_channel_updates(b, Default::default()).unwrap();
    first.wait(deadline()).await.unwrap();
    a.handle
        .update(
            update_service::transfer(),
            Block::Hash(ae_types::Hash256::ZERO),
            deadline(),
        )
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let request = signing(&mut ac, Tag::Update).await;
    let mut late = original
        .submit_signature(SignTag::Create, signed.clone(), deadline())
        .unwrap();
    assert!(matches!(
        late.wait(Instant::now() + Duration::from_millis(10)).await,
        Err(CommandError::Timeout)
    ));
    a.handle
        .submit_signature(Tag::Update, sign(&request, network, false), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let request = signing(&mut bc, Tag::UpdateAck).await;
    b.handle
        .submit_signature(Tag::UpdateAck, sign(&request, network, true), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    update_service::update(&mut ac, 2).await;
    update_service::update(&mut bc, 2).await;
    late.wait(deadline()).await.unwrap();
    a.handle
        .handoff(deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let handoff = a.finish(deadline()).await.unwrap().into_handoff().unwrap();
    let mut queued = original
        .submit_signature(SignTag::Create, signed.clone(), deadline())
        .unwrap();
    assert!(matches!(
        queued
            .wait(Instant::now() + Duration::from_millis(10))
            .await,
        Err(CommandError::Timeout)
    ));
    let a = handle
        .resume_channel_updates(handoff, Default::default())
        .unwrap();
    queued.wait(deadline()).await.unwrap();
    let service::Reply::History(history) = a
        .handle
        .history(
            ae_node::channels::client::HistoryQuery::new(
                64,
                Some(vec!["drop".into()]),
                Some(vec!["signed".into()]),
            )
            .unwrap(),
            deadline(),
        )
        .unwrap()
        .wait(deadline())
        .await
        .unwrap()
    else {
        panic!("history")
    };
    assert_eq!(history.entries().len(), 3);
    for entry in history.entries() {
        let ae_node::channels::client::HistoryValue::Signature { tag, transaction } =
            entry.entry.value.as_ref()
        else {
            panic!("dropped signature")
        };
        assert_eq!(*tag, Tag::Create);
        assert_eq!(transaction.as_ref(), signed.encode());
    }
    update_service::finish(a, b, 2).await;
    assert!(matches!(
        original.submit_signature(SignTag::Create, signed, deadline()),
        Err(CommandError::Closed)
    ));
}

#[tokio::test]
async fn postponed_funding_signature_precedes_zero_open_timeout() {
    super::run(Case::SignatureZero).await;
}
pub(super) async fn zero(
    handle: &ae_node::runtime::Handle,
    network: &ae_protocol::NetworkProfile,
    (mut a, mut ac, mut b, mut bc): (funding::Running, Receiver, funding::Running, Receiver),
    request: Arc<ae_channels::signing::Request>,
) {
    a.handle
        .submit_signature(SignTag::Create, sign(&request, network, false), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let request = signing(&mut bc, Tag::FundingCreated).await;
    for _ in 0..32 {
        let invalid = SignedTransaction::new(request.signed().transaction().clone(), vec![]);
        assert!(matches!(
            b.handle
                .submit_signature(SignTag::FundingCreated, invalid, deadline())
                .unwrap()
                .wait(deadline())
                .await,
            Err(CommandError::Signature(_))
        ));
    }
    let signed = sign(&request, network, true);
    b.handle
        .submit_signature(SignTag::FundingCreated, signed.clone(), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    transaction_report(&mut ac, "funding_signed").await;
    mine(handle, Kind::Micro).await;
    mine(handle, Kind::Key).await;
    assert_eq!(
        transaction_report(&mut ac, "channel_changed").await,
        signed.encode()
    );
    assert_eq!(
        ac.recv(deadline()).await.unwrap().message.info,
        Payload::Info("own_funding_locked".into())
    );
    let mut late = a
        .handle
        .submit_signature(SignTag::Create, signed, deadline())
        .unwrap();
    assert!(matches!(
        late.wait(Instant::now() + Duration::from_millis(10)).await,
        Err(CommandError::Timeout)
    ));
    for _ in 0..32 {
        assert_eq!(
            bc.recv(deadline()).await.unwrap().message.info,
            Payload::Info("bad_signature".into())
        );
    }
    transaction_report(&mut bc, "funding_created").await;
    let (a, b) = tokio::join!(a.finish(deadline()), b.finish(deadline()));
    let (a, b) = (a.unwrap(), b.unwrap());
    let mut a = handle.start_channel_updates(a, Default::default()).unwrap();
    late.wait(deadline()).await.unwrap();
    assert!(
        matches!(a.finish(deadline()).await,Err(service::Error::EventTimeout(state)) if state=="open")
    );
    let mut saw = false;
    loop {
        let report = match ac.recv(deadline()).await {
            Ok(r) => r,
            Err(ae_node::channels::client::Error::Closed) => break,
            Err(e) => panic!("{e:?}"),
        };
        if let Payload::Log(entries) = &report.message.info {
            assert_eq!(
                entries
                    .iter()
                    .filter(|entry| entry.entry.operation == "drop" && entry.entry.tag == "signed")
                    .count(),
                1
            );
            saw = true;
        }
    }
    assert!(
        saw,
        "terminal history includes the replay before zero timeout"
    );
    b.shutdown().await;
}
