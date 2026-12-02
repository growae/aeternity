use super::*;
use ae_node::channels::{
    funding::Event,
    funding_service::Established,
    update_session::{Error as UpdateError, Phase, Session},
    updates::Block,
};
use ae_tx::channels::Update;
use ae_types::Hash256;

async fn peer(session: &mut Session) -> ae_channels::noise::session::Received {
    loop {
        match session.next_event(deadline()).await.unwrap() {
            Event::Peer(frame) => return frame,
            Event::Chain(_) => (),
            Event::OwnLocked { .. } => panic!("funding has completed"),
        }
    }
}
async fn report(receiver: &mut Receiver, round: u64) -> Vec<u8> {
    let message = receiver.recv(deadline()).await.unwrap();
    assert_eq!(message.message.tag, "update");
    let Payload::Signed(bytes) = &message.message.info else {
        panic!("expected update")
    };
    let signed = ae_execution::channels::state::Signed::decode(bytes).unwrap();
    assert_eq!(signed.transaction().leaf().nonce(), &round.into());
    bytes.to_vec()
}
pub(super) async fn run(
    handle: &ae_node::runtime::Handle,
    network: &ae_protocol::NetworkProfile,
    a: Established,
    b: Established,
    a_client: &mut Receiver,
    b_client: &mut Receiver,
) -> (Established, Established) {
    let channel = a.funding.exchange().channel().unwrap();
    let genesis = *a.funding.exchange().opening().negotiation().chain_hash();
    let sender = a.funding.exchange().opening().sender();
    let mut a = a.updates(handle, Default::default()).unwrap();
    let mut b = b.updates(handle, Default::default()).unwrap();
    let stable = a.state();
    let balance = stable.balance(payer().public_key()).unwrap().unwrap();
    let updates: Arc<[Update]> = vec![
        Update::Transfer {
            from: payer().public_key(),
            to: responder().public_key(),
            amount: 13.into(),
        },
        Update::Meta {
            data: b"round two".to_vec(),
        },
    ]
    .into();
    let prepared = a
        .prepare(updates.clone(), Block::Hash(Hash256::ZERO), deadline())
        .await
        .unwrap();
    assert_eq!(prepared.action, ae_channels::signing::Action::Deliver);
    assert_eq!(prepared.request.block_hash(), &[0; 32]);
    assert!(prepared.calls.iter().all(Option::is_none));
    assert_eq!(a.phase(), Phase::AwaitingSignature);
    assert!(Arc::ptr_eq(&a.state(), &stable));
    // The unsigned transaction cannot authorize a transition, even when the
    // fields match the retained request.
    assert!(matches!(
        a.submit_signature(
            Tag::Update,
            prepared.request.signed().as_ref().clone(),
            deadline()
        )
        .await,
        Err(UpdateError::Authentication(_))
    ));
    assert_eq!(a.phase(), Phase::AwaitingSignature);
    a.deliver_signature_request(deadline()).await.unwrap();
    let request = signing(a_client, Tag::Update).await;
    assert_eq!(&request, &prepared.request);
    let half = sign(&request, network, false);
    a.submit_signature(Tag::Update, half.clone(), deadline())
        .await
        .unwrap();
    assert_eq!(a.phase(), Phase::AwaitingAck);
    assert!(a.half_signed().is_some());
    assert!(Arc::ptr_eq(
        &a.cache().fetch(deadline()).await.unwrap().state,
        &stable
    ));

    let frame = peer(&mut b).await;
    assert!(b.receive(&frame, deadline()).await.unwrap());
    let info = b_client.recv(deadline()).await.unwrap();
    assert_eq!(info.message.info, Payload::Info("update".into()));
    b.deliver_signature_request(deadline()).await.unwrap();
    let request = signing(b_client, Tag::UpdateAck).await;
    assert!(matches!(
        b.submit_signature(Tag::UpdateAck, half, deadline()).await,
        Err(UpdateError::Authentication(_))
    ));
    let signed = sign(&request, network, true);
    // A third signature promotes a one-participant request to full checking;
    // authorization rejects the surplus signature instead of skipping it.
    let mut signatures = signed.signatures().to_vec();
    signatures.push(ae_types::Signature([0; 64]));
    let extra = SignedTransaction::new(signed.transaction().clone(), signatures);
    assert!(
        handle
            .verify_channel_update(
                genesis,
                channel,
                Arc::new(extra),
                ae_chain::channel::authentication::UpdateSigners::One(payer().public_key()),
                Default::default(),
                deadline()
            )
            .await
            .is_err()
    );

    // Fill the report mailbox. The ACK and stable cache commit must precede the
    // update report. A timed-out report is resumed without another peer ACK.
    for _ in 0..32 {
        b.reports()
            .report("info", Payload::Info("hold".into()), None, deadline())
            .await
            .unwrap();
    }
    let result = b
        .submit_signature(
            Tag::UpdateAck,
            signed.clone(),
            Instant::now() + Duration::from_secs(2),
        )
        .await;
    assert!(
        matches!(result,Err(UpdateError::Client(ref e)) if matches!(e.as_ref(),ae_node::channels::client::Error::Timeout)),
        "{result:?}"
    );
    assert_eq!(b.phase(), Phase::Committing);
    let committed = b.cache().fetch(deadline()).await.unwrap().state;
    assert_eq!(committed.latest_signed().unwrap().0, 2.into());
    assert!(Arc::ptr_eq(&b.state(), &committed));
    assert!(matches!(
        b.recover(3, true, deadline()).await,
        Err(UpdateError::AlreadyAccepted)
    ));
    assert!(matches!(
        b.submit_signature(
            Tag::UpdateAck,
            SignedTransaction::new(signed.transaction().clone(), vec![]),
            deadline()
        )
        .await,
        Err(UpdateError::AlreadyAccepted)
    ));
    let ack = peer(&mut a).await;
    assert!(a.receive(&ack, deadline()).await.unwrap());
    assert_eq!(a.phase(), Phase::Open);
    assert_eq!(report(a_client, 2).await, signed.encode());
    for _ in 0..32 {
        assert_eq!(
            b_client.recv(deadline()).await.unwrap().message.info,
            Payload::Info("hold".into())
        );
    }
    b.resume_commit(deadline()).await.unwrap();
    assert_eq!(b.phase(), Phase::Open);
    assert!(Arc::ptr_eq(
        &b.cache().fetch(deadline()).await.unwrap().state,
        &committed
    ));
    assert_eq!(report(b_client, 2).await, signed.encode());
    assert_eq!(a.state().hash(), b.state().hash());
    assert_eq!(
        a.state().balance(payer().public_key()).unwrap().unwrap(),
        balance.checked_sub(&13.into()).unwrap()
    );

    // Invalid pin is rejected before incoming round/state checks, and leaves
    // both signed ledgers intact. This frame is delivered through real Noise.
    let tx = signed.encode();
    let encoded: Vec<_> = updates.iter().map(Update::encode).collect();
    sender
        .post(
            &ae_channels::codec::Message::Update(ae_channels::codec::Created {
                channel_id: &channel,
                block_hash: &[0x66; 32],
                tx: &tx,
                updates: encoded.iter().map(Vec::as_slice).collect(),
            }),
            deadline(),
        )
        .unwrap();
    let invalid = peer(&mut b).await;
    assert!(
        matches!(b.receive(&invalid,deadline()).await,Err(UpdateError::Execution(ref e)) if matches!(e.as_ref(),ae_node::channels::updates::Error::Pin(ae_chain::channel::pin::Error::UnknownHash)))
    );
    assert_eq!(b.phase(), Phase::Open);
    assert!(Arc::ptr_eq(&b.state(), &committed));

    // A later round is initiated by the other participant with a concrete
    // selected pin. Authenticated recovery discards half state, never stable.
    let reverse: Arc<[Update]> = vec![Update::Transfer {
        from: responder().public_key(),
        to: payer().public_key(),
        amount: 5.into(),
    }]
    .into();
    let prepared = b
        .prepare(
            reverse.clone(),
            Block::Policy(Default::default()),
            deadline(),
        )
        .await
        .unwrap();
    assert_ne!(prepared.request.block_hash(), &[0; 32]);
    b.deliver_signature_request(deadline()).await.unwrap();
    let request = signing(b_client, Tag::Update).await;
    let transaction = request.signed().transaction().clone();
    let mut bytes = network.signing_prefix(false);
    bytes.extend(transaction.encode());
    b.submit_signature(
        Tag::Update,
        SignedTransaction::new(transaction, vec![responder().sign(&bytes)]),
        deadline(),
    )
    .await
    .unwrap();
    let frame = peer(&mut a).await;
    a.receive(&frame, deadline()).await.unwrap();
    assert_eq!(
        a_client.recv(deadline()).await.unwrap().message.info,
        Payload::Info("update".into())
    );
    a.recover(2, true, deadline()).await.unwrap();
    let conflict = a_client.recv(deadline()).await.unwrap();
    assert_eq!(
        conflict.message.info,
        Payload::Conflict {
            channel,
            round: 2.into(),
            code: 2
        }
    );
    let frame = peer(&mut b).await;
    b.receive(&frame, deadline()).await.unwrap();
    assert_eq!(
        b_client.recv(deadline()).await.unwrap().message.info,
        Payload::Conflict {
            channel,
            round: 2.into(),
            code: 2
        }
    );
    assert!(b.half_signed().is_none());
    assert_eq!(b.phase(), Phase::Open);
    assert!(Arc::ptr_eq(&b.state(), &committed));
    assert_eq!(a.state().hash(), b.state().hash());
    b.prepare(reverse, Block::Policy(Default::default()), deadline())
        .await
        .unwrap();
    b.deliver_signature_request(deadline()).await.unwrap();
    let request = signing(b_client, Tag::Update).await;
    let transaction = request.signed().transaction().clone();
    let mut bytes = network.signing_prefix(false);
    bytes.extend(transaction.encode());
    b.submit_signature(
        Tag::Update,
        SignedTransaction::new(transaction, vec![responder().sign(&bytes)]),
        deadline(),
    )
    .await
    .unwrap();
    let frame = peer(&mut a).await;
    a.receive(&frame, deadline()).await.unwrap();
    assert_eq!(
        a_client.recv(deadline()).await.unwrap().message.info,
        Payload::Info("update".into())
    );
    a.deliver_signature_request(deadline()).await.unwrap();
    let request = signing(a_client, Tag::UpdateAck).await;
    let signed = sign(&request, network, true);
    a.submit_signature(Tag::UpdateAck, signed.clone(), deadline())
        .await
        .unwrap();
    let frame = peer(&mut b).await;
    b.receive(&frame, deadline()).await.unwrap();
    assert_eq!(report(a_client, 3).await, signed.encode());
    assert_eq!(report(b_client, 3).await, signed.encode());
    assert_eq!(a.state().hash(), b.state().hash());
    assert_eq!(
        a.state().balance(payer().public_key()).unwrap().unwrap(),
        balance.checked_sub(&8.into()).unwrap()
    );
    (
        a.into_established().ok().unwrap(),
        b.into_established().ok().unwrap(),
    )
}
