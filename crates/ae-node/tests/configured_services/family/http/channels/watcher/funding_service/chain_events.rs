use super::update_service::{finish, open, transfer, update};
use super::*;
use ae_execution::channels::state::{Signed, State};
use ae_node::channels::{
    funding_service::Established,
    update_service as service,
    update_session::{Phase, Stop},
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
    let message = client
        .recv(deadline())
        .await
        .unwrap_or_else(|error| panic!("expected on_chain_tx {info}: {error:?}"));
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
    let handoff = running
        .finish(deadline())
        .await
        .unwrap()
        .into_handoff()
        .unwrap();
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
#[allow(clippy::too_many_arguments)]
pub(super) async fn run(
    case: Case,
    database: &Arc<ae_storage::Database>,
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
        Case::UnilateralPreparation => {
            preparation(handle, database, network, channel, initial).await;
            take(a).await.session.shutdown().await;
            take(b).await.session.shutdown().await;
        }
        Case::ChainEvents => {
            snapshot_close(
                handle,
                network,
                database.view().unwrap().identity().genesis.0,
                channel,
                a,
                b,
                &mut a_client,
                &mut b_client,
            )
            .await
        }
        Case::ForceProgress => {
            force(handle, network, channel, a, b, &mut a_client, &mut b_client).await
        }
        Case::Closed | Case::ClosedZombie => {
            closed(
                handle,
                network,
                channel,
                initial,
                a,
                b,
                &mut a_client,
                &mut b_client,
                database,
                matches!(case, Case::ClosedZombie),
            )
            .await
        }
        _ => unreachable!(),
    }
}
async fn preparation(
    handle: &node::Handle,
    database: &ae_storage::Database,
    network: &ae_protocol::NetworkProfile,
    channel: [u8; 32],
    state: Arc<State>,
) {
    use ae_node::channels::{
        inputs,
        unilateral::{self, Input, Options, Ttl},
    };
    let view = database.view().unwrap();
    let genesis = view.identity().genesis.0;
    let pinned = view.canonical_key(1).unwrap().unwrap();
    let height = view
        .require_header(view.status().tip.unwrap())
        .unwrap()
        .common()
        .height;
    drop(view);
    let input = Input {
        kind: unilateral::Kind::CloseSolo,
        channel,
        account: payer().public_key(),
        participants: [payer().public_key(), responder().public_key()],
        state,
        options: Options {
            ttl: Ttl::Undefined,
            ..Default::default()
        },
        block: Block::Hash(pinned),
    };
    assert!(matches!(
        handle
            .prepare_channel_unilateral([0xff; 32], input.clone(), Default::default(), deadline())
            .await,
        Err(unilateral::Error::Inputs(inputs::Error::Genesis))
    ));
    let held = handle
        .importer()
        .unwrap()
        .service_work_wait(128 << 20)
        .await
        .unwrap();
    assert!(matches!(
        handle
            .prepare_channel_unilateral(
                genesis,
                input.clone(),
                Default::default(),
                Instant::now() + Duration::from_millis(10)
            )
            .await,
        Err(unilateral::Error::Inputs(inputs::Error::Timeout))
    ));
    drop(held);
    let request = handle
        .prepare_channel_unilateral(genesis, input.clone(), Default::default(), deadline())
        .await
        .unwrap();
    assert_eq!(*request.block_hash(), pinned.0);
    assert_eq!(request.signed().transaction().view().nonce(), 2.into());
    assert_eq!(
        request.signed().transaction().view().ttl(),
        Some(&(height + 100).into())
    );
    assert!(
        matches!(request.signed().transaction().leaf(), TransactionLeaf::Channel(tx) if matches!(tx.operation(), Operation::CloseSolo {payload,..} if payload.is_empty()))
    );
    use ae_chain::channel::authentication::ClientSigners;
    use ae_node::channels::authentication::{Error as AuthError, Limits as AuthLimits};
    let signed = Arc::new(sign(&request, network, false));
    let keys = ClientSigners::One(payer().public_key());
    assert!(matches!(
        handle
            .verify_channel_client_transaction(
                [0xff; 32],
                channel,
                signed.clone(),
                keys,
                true,
                Default::default(),
                deadline()
            )
            .await,
        Err(AuthError::Genesis)
    ));
    assert!(matches!(
        handle
            .verify_channel_client_transaction(
                genesis,
                channel,
                signed.clone(),
                keys,
                true,
                AuthLimits {
                    transaction_bytes: 1,
                    ..Default::default()
                },
                deadline()
            )
            .await,
        Err(AuthError::Capacity)
    ));
    let held = handle
        .importer()
        .unwrap()
        .service_work_wait(128 << 20)
        .await
        .unwrap();
    assert!(matches!(
        handle
            .verify_channel_client_transaction(
                genesis,
                channel,
                signed.clone(),
                keys,
                true,
                Default::default(),
                Instant::now() + Duration::from_millis(10)
            )
            .await,
        Err(AuthError::Timeout)
    ));
    drop(held);
    let verified = handle
        .verify_channel_client_transaction(
            genesis,
            [0xff; 32],
            signed.clone(),
            keys,
            true,
            Default::default(),
            deadline(),
        )
        .await
        .unwrap();
    assert_eq!(verified.height, height);
    assert!(matches!(
        handle
            .verify_channel_client_transaction(
                genesis,
                channel,
                request.signed().clone(),
                keys,
                true,
                Default::default(),
                deadline()
            )
            .await,
        Err(AuthError::Verification(
            ae_chain::channel::authentication::Error::Rejected(_)
        ))
    ));
    admit(handle, signed).await;
    let next = handle
        .prepare_channel_unilateral(genesis, input.clone(), Default::default(), deadline())
        .await
        .unwrap();
    assert_eq!(next.signed().transaction().view().nonce(), 3.into());
    let mut invalid = input.clone();
    invalid.block = Block::Hash(Hash256([0xff; 32]));
    assert!(matches!(
        handle
            .prepare_channel_unilateral(genesis, invalid, Default::default(), deadline())
            .await,
        Err(unilateral::Error::Inputs(inputs::Error::Read(_)))
    ));
    let mut oversized = input;
    oversized.options.pricing.nonce =
        Some(ae_types::Unsigned::from_field_bytes(&vec![1; 4097]).unwrap());
    assert!(matches!(
        handle
            .prepare_channel_unilateral(genesis, oversized, Default::default(), deadline())
            .await,
        Err(unilateral::Error::Capacity)
    ));
}
async fn prepared_unilateral(
    handle: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    genesis: [u8; 32],
    channel: [u8; 32],
    state: Arc<State>,
    kind: ae_node::channels::unilateral::Kind,
    nonce: u64,
) -> Arc<Signed> {
    use ae_node::channels::unilateral::{Input, Options};
    let request = handle
        .prepare_channel_unilateral(
            genesis,
            Input {
                kind,
                channel,
                account: payer().public_key(),
                participants: [payer().public_key(), responder().public_key()],
                state,
                options: Options {
                    pricing: ae_channels::funding::Options {
                        fee: Some(100_000_000_000_000u64.into()),
                        ..Default::default()
                    },
                    ..Default::default()
                },
                block: Block::Hash(Hash256::ZERO),
            },
            Default::default(),
            deadline(),
        )
        .await
        .unwrap();
    assert_eq!(request.tag, kind.tag());
    assert_eq!(request.block_hash(), &[0; 32]);
    assert_eq!(request.signed().transaction().view().nonce(), nonce.into());
    assert!(request.updates().is_empty());
    let signed = Arc::new(sign(&request, network, false));
    for onchain in [false, true] {
        handle
            .verify_channel_client_transaction(
                genesis,
                channel,
                signed.clone(),
                ae_chain::channel::authentication::ClientSigners::One(payer().public_key()),
                onchain,
                Default::default(),
                deadline(),
            )
            .await
            .unwrap();
    }
    signed
}
#[allow(clippy::too_many_arguments)]
async fn snapshot_close(
    handle: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    genesis: [u8; 32],
    channel: [u8; 32],
    a: service::Running,
    b: service::Running,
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
    let a = start(handle, handoff);
    a.handle
        .update(transfer(), Block::Hash(Hash256::ZERO), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let request = signing(a_client, Tag::Update).await;
    let snapshot = prepared_unilateral(
        handle,
        network,
        genesis,
        channel,
        state.clone(),
        ae_node::channels::unilateral::Kind::SnapshotSolo,
        2,
    )
    .await;
    assert!(
        matches!(snapshot.transaction().leaf(), TransactionLeaf::Channel(tx)
        if matches!(tx.operation(), Operation::SnapshotSolo { payload, .. } if payload == &signed.encode()))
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
    let close = prepared_unilateral(
        handle,
        network,
        genesis,
        channel,
        state.clone(),
        ae_node::channels::unilateral::Kind::CloseSolo,
        3,
    )
    .await;
    admit(handle, close.clone()).await;
    mine(handle, Kind::Micro).await;
    for client in [&mut *a_client, &mut *b_client] {
        report(client, "can_slash", &latest).await;
        assert_eq!(
            client.recv(deadline()).await.unwrap().message.info,
            Payload::Info("closing".into())
        );
    }
    phase(&a.handle, Phase::Closing).await;
    phase(&b.handle, Phase::Closing).await;
    assert!(matches!(
        a.handle
            .update(transfer(), Block::Hash(Hash256::ZERO), deadline())
            .unwrap()
            .wait(deadline())
            .await,
        Err(service::CommandError::UnknownRequest)
    ));
    let a = take(a).await;
    let b = take(b).await;
    let state = a.session.state();
    assert_eq!(state.hash(), b.session.state().hash());
    for handoff in [&a, &b] {
        assert_eq!(handoff.session.phase(), Phase::Closing);
        let cached = handoff.session.cache().fetch(deadline()).await.unwrap();
        assert_eq!(cached.state.latest_signed().unwrap().0, 3.into());
        assert_eq!(
            cached.options["last_channel_change"],
            [vec![1], snapshot.hash().0.to_vec()].concat()
        );
    }
    let mut a = handle
        .resume_channel_updates(a, Default::default())
        .unwrap();
    let mut b = handle
        .resume_channel_updates(b, Default::default())
        .unwrap();
    a.stop();
    assert!(matches!(
        a.finish(deadline()).await,
        Err(service::Error::Stopped)
    ));
    // Native watcher history orders equal-height microblocks by block hash.
    // A new generation makes the slash the unambiguous latest transaction.
    mine(handle, Kind::Key).await;
    let slash = prepared_unilateral(
        handle,
        network,
        genesis,
        channel,
        state.clone(),
        ae_node::channels::unilateral::Kind::Slash,
        4,
    )
    .await;
    admit(handle, slash.clone()).await;
    mine(handle, Kind::Micro).await;
    report(b_client, "solo_closing", &slash).await;
    // No repeated closing entry report; a disconnected peer cannot interrupt
    // the remaining participant's on-chain closing sequence.
    for _ in 0..3 {
        mine(handle, Kind::Key).await;
    }
    let settle = prepared_unilateral(
        handle,
        network,
        genesis,
        channel,
        state.clone(),
        ae_node::channels::unilateral::Kind::Settle,
        5,
    )
    .await;
    admit(handle, settle.clone()).await;
    mine(handle, Kind::Micro).await;
    report(b_client, "channel_closed", &settle).await;
    phase(&b.handle, Phase::Closed).await;
    mine(handle, Kind::Key).await;
    assert_eq!(
        b_client.recv(deadline()).await.unwrap().message.info,
        Payload::Info("closed_confirmed".into())
    );
    let service::Outcome::Stopped(stopped) = b.finish(deadline()).await.unwrap() else {
        panic!("settled")
    };
    assert_eq!(stopped.reason, Stop::ClosedConfirmed);
    assert_eq!(stopped.round, 3.into());
    assert_eq!(stopped.state_hash, state.hash());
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
    database: &Arc<ae_storage::Database>,
    zombie: bool,
) {
    let created = database
        .view()
        .unwrap()
        .location(state.latest_signed().unwrap().1.hash())
        .unwrap()
        .unwrap();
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
    phase(&a.handle, Phase::Closed).await;
    phase(&b.handle, Phase::Closed).await;
    assert!(matches!(
        a.finish(Instant::now() + Duration::from_millis(10)).await,
        Err(service::Error::Timeout)
    ));
    a.handle
        .message(
            None,
            Arc::from(responder().public_key().0),
            Arc::from(b"closed connection".as_slice()),
            deadline(),
        )
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    assert!(
        matches!(&b_client.recv(deadline()).await.unwrap().message.info,Payload::Message{info,..}if info.as_ref()==b"closed connection")
    );
    let reason = if zombie {
        database
            .rollback(
                ae_chain::repository::rollback::Target::Micro(created),
                Default::default(),
            )
            .unwrap();
        Stop::ZombieChannel
    } else {
        mine(handle, Kind::Key).await;
        Stop::ClosedConfirmed
    };
    for client in [a_client, b_client] {
        assert_eq!(
            client.recv(deadline()).await.unwrap().message.info,
            Payload::Info(reason.report().into())
        );
        assert!(matches!(
            client.recv(deadline()).await,
            Err(ae_node::channels::client::Error::Closed)
        ));
    }
    for outcome in [
        a.finish(deadline()).await.unwrap(),
        b.finish(deadline()).await.unwrap(),
    ] {
        let service::Outcome::Stopped(stopped) = outcome else {
            panic!("owned termination")
        };
        assert_eq!(stopped.reason, reason);
        assert_eq!(stopped.round, 1.into());
        assert_eq!(stopped.state_hash, state.hash());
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

async fn phase(handle: &service::Handle, expected: Phase) {
    within(async {
        while handle.status().phase != expected {
            tokio::task::yield_now().await;
        }
    })
    .await;
}
