use super::update_service::{finish, open, transfer, update};
use super::*;
use ae_execution::channels::state::{ProofKey, Signed, State};
use ae_node::channels::{
    funding::Event,
    funding_service::Established,
    update_service as service,
    update_session::{ChainTransition, Phase},
    updates::Block,
};
use ae_tx::channels::{OffchainTrees, Update};

fn onchain(
    network: &ae_protocol::NetworkProfile,
    nonce: u64,
    operation: Operation,
    both: bool,
) -> Arc<Signed> {
    // Force progress has thirty times the ordinary transaction base gas.
    let fee = if matches!(operation, Operation::ForceProgress { .. }) {
        1_000_000_000_000_000u64
    } else {
        100_000_000_000_000u64
    };
    let tx = ChannelTransaction::new(
        operation,
        nonce.into(),
        fee.into(),
        0.into(),
        Default::default(),
    )
    .unwrap();
    let transaction = Transaction::new(TransactionLeaf::Channel(Box::new(tx)));
    let mut bytes = network.signing_prefix(false);
    bytes.extend(transaction.encode());
    let mut signatures = vec![payer().sign(&bytes)];
    if both {
        signatures.push(responder().sign(&bytes));
    }
    Arc::new(SignedTransaction::new(transaction, signatures))
}
async fn report(client: &mut Receiver, info: &str, signed: &Signed) {
    let message = client.recv(deadline()).await.unwrap();
    assert_eq!(message.message.tag, "on_chain_tx");
    assert_eq!(
        message.message.info,
        Payload::OnChain {
            transaction: signed.encode().into(),
            transaction_type: signed.transaction().leaf().kind().native_name().into(),
            info: info.into(),
        }
    );
}
async fn cosign(
    network: &ae_protocol::NetworkProfile,
    a: &service::Handle,
    b: &service::Handle,
    a_client: &mut Receiver,
    b_client: &mut Receiver,
    updates: Arc<[Update]>,
    round: u64,
) -> Signed {
    a.update(updates, Block::Hash(Hash256::ZERO), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let request = signing(a_client, Tag::Update).await;
    complete(network, a, b, a_client, b_client, &request, round).await
}
async fn complete(
    network: &ae_protocol::NetworkProfile,
    a: &service::Handle,
    b: &service::Handle,
    a_client: &mut Receiver,
    b_client: &mut Receiver,
    request: &ae_channels::signing::Request,
    round: u64,
) -> Signed {
    a.submit_signature(Tag::Update, sign(request, network, false), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let request = signing(b_client, Tag::UpdateAck).await;
    let signed = sign(&request, network, true);
    b.submit_signature(Tag::UpdateAck, signed.clone(), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    assert_eq!(update(a_client, round).await, signed.encode());
    assert_eq!(update(b_client, round).await, signed.encode());
    open(a, round).await;
    open(b, round).await;
    signed
}
async fn take(mut running: service::Running) -> service::Handoff {
    running
        .handle
        .handoff(deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let handoff = running.finish(deadline()).await.unwrap();
    assert!(matches!(handoff.reason, service::Reason::Requested));
    assert!(handoff.postponed.is_empty());
    handoff
}
fn start(handle: &node::Handle, handoff: service::Handoff) -> service::Running {
    handle
        .start_channel_updates(
            handoff.session.into_established().ok().unwrap(),
            Default::default(),
        )
        .unwrap()
}
pub(super) async fn run(
    case: Case,
    handle: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    a: Established,
    b: Established,
    mut a_client: Receiver,
    mut b_client: Receiver,
) {
    let channel = a.funding.exchange().channel().unwrap();
    let initial = a
        .funding
        .exchange()
        .opening()
        .negotiation()
        .ledger_snapshot();
    let a = handle.start_channel_updates(a, Default::default()).unwrap();
    let b = handle.start_channel_updates(b, Default::default()).unwrap();
    match case {
        Case::ChainEvents => {
            snapshot_close(handle, network, channel, a, b, &mut a_client, &mut b_client).await
        }
        Case::ForceProgress => {
            force(handle, network, channel, a, b, &mut a_client, &mut b_client).await
        }
        Case::Closed => {
            closed(
                handle,
                network,
                channel,
                initial,
                a,
                b,
                &mut a_client,
                &mut b_client,
            )
            .await
        }
        _ => unreachable!(),
    }
}
async fn snapshot_close(
    handle: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    channel: [u8; 32],
    a: service::Running,
    mut b: service::Running,
    a_client: &mut Receiver,
    b_client: &mut Receiver,
) {
    let signed = cosign(
        network,
        &a.handle,
        &b.handle,
        a_client,
        b_client,
        transfer(),
        2,
    )
    .await;
    let handoff = take(a).await;
    let state = handoff.session.state();
    let mut a = start(handle, handoff);
    a.handle
        .update(transfer(), Block::Hash(Hash256::ZERO), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let request = signing(a_client, Tag::Update).await;
    let snapshot = onchain(
        network,
        2,
        Operation::SnapshotSolo {
            channel,
            from: payer().public_key(),
            payload: signed.encode(),
        },
        false,
    );
    admit(handle, snapshot.clone()).await;
    mine(handle, Kind::Micro).await;
    report(a_client, "channel_changed", &snapshot).await;
    report(b_client, "channel_changed", &snapshot).await;
    // This command is processed after the accepted chain stage has installed
    // its watch, even though the client's signature request remains pending.
    a.handle
        .message(
            None,
            Arc::from(responder().public_key().0),
            Arc::from(b"snapshot barrier".as_slice()),
            deadline(),
        )
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    assert!(
        matches!(&b_client.recv(deadline()).await.unwrap().message.info, Payload::Message{info,..} if info.as_ref()==b"snapshot barrier")
    );
    assert_eq!(a.handle.status().phase, Phase::AwaitingSignature);
    mine(handle, Kind::Key).await;
    assert_eq!(
        a_client.recv(deadline()).await.unwrap().message.info,
        Payload::MinimumDepth {
            event: "min_depth_achieved".into(),
            transaction_type: "channel_snapshot_solo_tx".into(),
            transaction: snapshot.hash(),
        }
    );
    let latest = complete(
        network, &a.handle, &b.handle, a_client, b_client, &request, 3,
    )
    .await;
    let close = onchain(
        network,
        3,
        Operation::CloseSolo {
            channel,
            from: payer().public_key(),
            payload: vec![],
            proof: state
                .proof(
                    &[
                        ProofKey::Account(payer().public_key()),
                        ProofKey::Account(responder().public_key()),
                    ],
                    Default::default(),
                )
                .unwrap(),
        },
        false,
    );
    admit(handle, close.clone()).await;
    mine(handle, Kind::Micro).await;
    for client in [a_client, b_client] {
        report(client, "can_slash", &latest).await;
        assert_eq!(
            client.recv(deadline()).await.unwrap().message.info,
            Payload::Info("closing".into())
        );
    }
    for handoff in [
        a.finish(deadline()).await.unwrap(),
        b.finish(deadline()).await.unwrap(),
    ] {
        assert!(matches!(
            handoff.reason,
            service::Reason::ChainTransition(ChainTransition::Closing { .. })
        ));
        assert_eq!(handoff.session.state().latest_signed().unwrap().0, 3.into());
        let cached = handoff.session.cache().fetch(deadline()).await.unwrap();
        assert_eq!(cached.state.latest_signed().unwrap().0, 3.into());
        assert_eq!(
            cached.options["last_channel_change"],
            [vec![1], snapshot.hash().0.to_vec()].concat()
        );
        handoff.session.shutdown().await;
    }
}
#[allow(clippy::too_many_arguments)]
async fn closed(
    handle: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    channel: [u8; 32],
    state: Arc<State>,
    mut a: service::Running,
    mut b: service::Running,
    a_client: &mut Receiver,
    b_client: &mut Receiver,
) {
    let close = onchain(
        network,
        2,
        Operation::CloseMutual {
            channel,
            from: Id::new(IdTag::Account, payer().public_key().0),
            initiator_amount: state
                .balance(payer().public_key())
                .unwrap()
                .unwrap()
                .checked_sub(&100_000_000_000_000u64.into())
                .unwrap(),
            responder_amount: state.balance(responder().public_key()).unwrap().unwrap(),
        },
        true,
    );
    admit(handle, close.clone()).await;
    mine(handle, Kind::Micro).await;
    report(a_client, "channel_closed", &close).await;
    report(b_client, "channel_closed", &close).await;
    let a = a.finish(deadline()).await.unwrap();
    let b = b.finish(deadline()).await.unwrap();
    mine(handle, Kind::Key).await;
    let mut handoffs = [a, b];
    for handoff in &mut handoffs {
        assert!(
            matches!(handoff.reason, service::Reason::ChainTransition(ChainTransition::Closed{transaction,..}) if transaction==close.hash())
        );
        let Event::Chain(Notification::MinimumDepth {
            transaction: Some(hash),
            tag,
            ..
        }) = handoff.session.next_event(deadline()).await.unwrap()
        else {
            panic!("closed confirmation watch")
        };
        assert_eq!(hash, close.hash());
        assert_eq!(tag, "closed");
    }
    for handoff in handoffs {
        handoff.session.shutdown().await;
    }
}
async fn force(
    handle: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    channel: [u8; 32],
    a: service::Running,
    b: service::Running,
    a_client: &mut Receiver,
    b_client: &mut Receiver,
) {
    let fixture: serde_json::Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../ae-execution/tests/fixtures/erlang_channel_session_state.json"
    )))
    .unwrap();
    let row = fixture["vms"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["protocol"] == 8)
        .unwrap();
    let decode = |step: usize| {
        Update::decode(&hex::decode(row["steps"][step]["updates"][0].as_str().unwrap()).unwrap())
            .unwrap()
    };
    let mut create = decode(0);
    let Update::CreateContract { owner, .. } = &mut create else {
        panic!("create fixture")
    };
    *owner = payer().public_key();
    let signed = cosign(
        network,
        &a.handle,
        &b.handle,
        a_client,
        b_client,
        vec![create].into(),
        2,
    )
    .await;
    let a = take(a).await;
    let b = take(b).await;
    let state = a.session.state();
    let old_a = a.session.cache().fetch(deadline()).await.unwrap().state;
    let old_b = b.session.cache().fetch(deadline()).await.unwrap().state;
    let a = start(handle, a);
    let b = start(handle, b);
    let mut call = decode(1);
    let Update::CallContract {
        caller,
        contract,
        gas_price,
        ..
    } = &mut call
    else {
        panic!("call fixture")
    };
    *caller = payer().public_key();
    *contract = ae_state::contracts::contract_id(
        payer().public_key(),
        ae_state::contracts::Nonce::Number(&2.into()),
    )
    .0;
    *gas_price = 1_000_000_000u64.into();
    a.handle
        .update(
            vec![call.clone()].into(),
            Block::Hash(Hash256::ZERO),
            deadline(),
        )
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let request = signing(a_client, Tag::Update).await;
    let TransactionLeaf::Channel(tx) = request.signed().transaction().leaf() else {
        panic!("offchain")
    };
    let Operation::Offchain { state_hash, .. } = tx.operation() else {
        panic!("offchain")
    };
    let forced = onchain(
        network,
        2,
        Operation::ForceProgress {
            channel,
            from: payer().public_key(),
            payload: signed.encode(),
            round: 3.into(),
            update: call,
            state_hash: state_hash.clone(),
            trees: OffchainTrees::decode(
                &state
                    .trees()
                    .serialize_to_binary(Default::default())
                    .unwrap(),
                Default::default(),
            )
            .unwrap(),
        },
        false,
    );
    admit(handle, forced.clone()).await;
    mine(handle, Kind::Micro).await;
    report(a_client, "consumed_forced_progress", &forced).await;
    report(b_client, "consumed_forced_progress", &forced).await;
    open(&a.handle, 3).await;
    open(&b.handle, 3).await;
    let a = take(a).await;
    let b = take(b).await;
    for (handoff, old) in [(&a, &old_a), (&b, &old_b)] {
        let live = handoff.session.state();
        assert_eq!(live.latest_signed().unwrap().0, 3.into());
        assert_eq!(live.latest_signed().unwrap().1.hash(), forced.hash());
        let cached = handoff.session.cache().fetch(deadline()).await.unwrap();
        assert!(Arc::ptr_eq(&cached.state, old));
        assert_eq!(cached.state.latest_signed().unwrap().0, 2.into());
    }
    assert_eq!(a.session.state().hash(), b.session.state().hash());
    let a = start(handle, a);
    let b = start(handle, b);
    // No round-three update report was emitted. A regular co-signed update
    // persists against the old cache snapshot while advancing the live state.
    cosign(
        network,
        &a.handle,
        &b.handle,
        a_client,
        b_client,
        transfer(),
        4,
    )
    .await;
    finish(a, b, 4).await;
}
