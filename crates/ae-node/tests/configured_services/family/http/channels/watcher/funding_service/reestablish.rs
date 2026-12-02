use super::*;
use ae_execution::channels::state::{Signed, State};
use ae_node::channels::{
    funding_service::Established,
    reestablish::{self as check, Input, Mode},
    update_service as service,
    updates::Block,
};
async fn take(s: &mut service::Running) -> service::Handoff {
    s.handle
        .handoff(deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    s.finish(deadline()).await.unwrap().into_handoff().unwrap()
}
async fn native(h: &node::Handle, genesis: [u8; 32], input: Input, reason: &str) {
    assert!(
        matches!(h.check_channel_reestablish(genesis,input,Default::default(),deadline()).await,Err(check::Error::Native(s)) if s==reason),
        "{reason}"
    );
}
pub(super) async fn checks(
    handle: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    a: Established,
    b: Established,
    mut ac: Receiver,
    mut bc: Receiver,
) {
    let genesis = *a.funding.exchange().opening().negotiation().chain_hash();
    let channel = a.funding.exchange().channel().unwrap();
    let initial = a
        .funding
        .exchange()
        .opening()
        .negotiation()
        .ledger_snapshot();
    let raw: Arc<[u8]> = initial.latest_signed().unwrap().1.encode().into();
    let mut input = Input {
        mode: Mode::Incoming,
        chain: genesis,
        channel,
        transaction: raw.clone(),
        state: initial.clone(),
    };
    let current = handle
        .check_channel_reestablish(genesis, input.clone(), Default::default(), deadline())
        .await
        .unwrap();
    assert!(current.minimum_depth.is_none());
    assert!(current.channel.is_active());
    let ack = Mode::Acknowledgement {
        expected_channel: channel,
        minimum_depth: Default::default(),
    };
    input.mode = ack.clone();
    let current = handle
        .check_channel_reestablish(genesis, input.clone(), Default::default(), deadline())
        .await
        .unwrap();
    assert_eq!(current.minimum_depth.unwrap().value, 10.into());
    assert_ne!(current.top, Hash256::ZERO);
    assert!(matches!(
        handle
            .check_channel_reestablish([255; 32], input.clone(), Default::default(), deadline())
            .await,
        Err(check::Error::Genesis)
    ));
    assert!(matches!(
        handle
            .check_channel_reestablish(genesis, input.clone(), Default::default(), Instant::now())
            .await,
        Err(check::Error::Timeout)
    ));
    let mut bad = input.clone();
    bad.transaction = vec![0; (1 << 20) + 1].into();
    assert!(matches!(
        handle
            .check_channel_reestablish(genesis, bad, Default::default(), deadline())
            .await,
        Err(check::Error::Capacity)
    ));
    let mut bad = input.clone();
    bad.transaction = vec![1, 2, 3].into();
    bad.chain = [255; 32];
    assert!(matches!(
        handle
            .check_channel_reestablish(genesis, bad.clone(), Default::default(), deadline())
            .await,
        Err(check::Error::Decode(_))
    ));
    bad.mode = Mode::Incoming;
    native(handle, genesis, bad.clone(), "chain_hash_mismatch").await;
    bad.chain = genesis;
    bad.channel = [255; 32];
    native(handle, genesis, bad.clone(), "not_found").await;
    bad.channel = channel;
    native(handle, genesis, bad, "invalid_reestablish").await;
    let mut bad = input.clone();
    bad.channel = [255; 32];
    native(handle, genesis, bad.clone(), "channel_id_mismatch").await;
    bad.mode = Mode::Acknowledgement {
        expected_channel: [255; 32],
        minimum_depth: Default::default(),
    };
    assert!(matches!(
        handle
            .check_channel_reestablish(genesis, bad, Default::default(), deadline())
            .await,
        Err(check::Error::NativeException)
    ));
    let unknown = Signed::new(
        initial.latest_signed().unwrap().1.transaction().clone(),
        vec![],
    );
    let mut bad = input.clone();
    bad.transaction = unknown.encode().into();
    native(handle, genesis, bad, "on_chain_transaction_rejected").await;
    let mut a = handle.start_channel_updates(a, Default::default()).unwrap();
    let mut b = handle.start_channel_updates(b, Default::default()).unwrap();
    a.handle
        .update(
            update_service::transfer(),
            Block::Hash(Hash256::ZERO),
            deadline(),
        )
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let r = signing(&mut ac, Tag::Update).await;
    a.handle
        .submit_signature(Tag::Update, sign(&r, network, false), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let r = signing(&mut bc, Tag::UpdateAck).await;
    let signed = sign(&r, network, true);
    b.handle
        .submit_signature(Tag::UpdateAck, signed.clone(), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    assert_eq!(update_service::update(&mut ac, 2).await, signed.encode());
    assert_eq!(update_service::update(&mut bc, 2).await, signed.encode());
    let handoff = take(&mut a).await;
    let state: Arc<State> = handoff.session.state();
    input.state = state.clone();
    input.transaction = signed.encode().into();
    handle
        .check_channel_reestablish(genesis, input.clone(), Default::default(), deadline())
        .await
        .unwrap();
    input.mode = Mode::Incoming;
    handle
        .check_channel_reestablish(genesis, input.clone(), Default::default(), deadline())
        .await
        .unwrap();
    input.mode = ack;
    let mut bad = input.clone();
    bad.state = initial;
    native(handle, genesis, bad, "offchain_state_mismatch").await;
    let mut bad = input.clone();
    bad.transaction = Signed::new(
        signed.transaction().clone(),
        vec![ae_types::Signature([0; 64])],
    )
    .encode()
    .into();
    native(handle, genesis, bad, "signatures_invalid").await;
    let mut a = handle
        .resume_channel_updates(handoff, Default::default())
        .unwrap();
    a.handle
        .unilateral(
            ae_channels::unilateral::Kind::CloseSolo,
            Default::default(),
            Block::Hash(Hash256::ZERO),
            deadline(),
        )
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let r = signing(&mut ac, Tag::CloseSolo).await;
    let pending = sign(&r, network, false);
    a.handle
        .submit_signature(Tag::CloseSolo, pending.clone(), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    update_service::open(&a.handle, 2).await;
    input.transaction = pending.encode().into();
    native(handle, genesis, input, "on_chain_transaction_in_mempool").await;
    let a = take(&mut a).await;
    let b = take(&mut b).await;
    tokio::join!(a.session.shutdown(), b.session.shutdown());
}
