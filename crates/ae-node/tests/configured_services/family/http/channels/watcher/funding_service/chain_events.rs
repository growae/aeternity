use super::update_service::{finish, open, transfer, update};
use super::*;
use ae_channels::unilateral::Kind as Solo;
use ae_execution::channels::state::{Signed, State};
use ae_node::channels::{
    funding_service::Established,
    update_service as service,
    update_session::{Phase, Stop},
    updates::Block,
};
use ae_tx::channels::Update;
#[cfg(feature = "test-support")]
#[path = "chain_events/terminal.rs"]
mod terminal;

async fn command_request(
    handle: &service::Handle,
    client: &mut Receiver,
    kind: Solo,
) -> Arc<ae_channels::signing::Request> {
    command_request_with_nonce(handle, client, kind, None).await
}
async fn command_request_with_nonce(
    handle: &service::Handle,
    client: &mut Receiver,
    kind: Solo,
    nonce: Option<u64>,
) -> Arc<ae_channels::signing::Request> {
    let reply = handle
        .unilateral(
            kind,
            ae_channels::unilateral::Options {
                pricing: ae_channels::funding::Options {
                    nonce: nonce.map(Into::into),
                    fee: Some(100_000_000_000_000u64.into()),
                    ..Default::default()
                },
                ..Default::default()
            },
            Block::Hash(Hash256::ZERO),
            deadline(),
        )
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let service::Reply::Prepared(prepared) = reply else {
        panic!("prepared command");
    };
    let request = signing(client, kind.tag()).await;
    assert_eq!(request.signed(), prepared.request.signed());
    request
}
async fn command_signature(handle: &service::Handle, kind: Solo, signed: &Signed) {
    let mut ticket = handle
        .submit_signature(kind.tag(), signed.clone(), deadline())
        .unwrap();
    // The node executor may finish before the first poll. A timed-out wait
    // retains the same receipt; a ready result is already consumed.
    match ticket.wait(Instant::now()).await {
        Ok(service::Reply::Done) => (),
        Err(service::CommandError::Timeout) => {
            assert!(matches!(
                ticket.wait(deadline()).await.unwrap(),
                service::Reply::Done
            ));
        }
        other => panic!("unexpected signature result: {other:?}"),
    }
}
pub(super) async fn owned_unilateral(
    handle: &service::Handle,
    client: &mut Receiver,
    network: &ae_protocol::NetworkProfile,
    kind: Solo,
    respondent: bool,
    nonce: u64,
) -> Arc<Signed> {
    let request = command_request(handle, client, kind).await;
    assert_eq!(request.signed().transaction().view().nonce(), nonce.into());
    let tx = request.signed().transaction().clone();
    let mut bytes = network.signing_prefix(false);
    bytes.extend(tx.encode());
    let signed = Arc::new(Signed::new(
        tx,
        vec![if respondent {
            responder().sign(&bytes)
        } else {
            payer().sign(&bytes)
        }],
    ));
    command_signature(handle, kind, &signed).await;
    signed
}
pub(super) async fn pooled(handle: &node::Handle, hash: Hash256) -> bool {
    handle
        .pow()
        .unwrap()
        .workers()
        .unwrap()
        .bindings()
        .admission
        .current()
        .unwrap()
        .client
        .peek(20, None, None)
        .unwrap()
        .await
        .unwrap()
        .iter()
        .any(|signed| signed.hash() == hash)
}

pub(super) fn onchain(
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
pub(super) async fn report(client: &mut Receiver, info: &str, signed: &Signed) {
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
pub(super) async fn take(mut running: service::Running) -> service::Handoff {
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
    assert_eq!(handoff.session.pending_inputs(), 0);
    handoff
}
async fn shutdown_pair(a: service::Running, b: service::Running) {
    // Closing either transport can make its peer exit before the requested
    // handoff. Keep both sessions alive until both owners have handed off.
    let a = take(a).await;
    let b = take(b).await;
    a.session.shutdown().await;
    b.session.shutdown().await;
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
    #[cfg(feature = "test-support")] gate: Option<&Budget>,
) {
    let channel = a.channel.id();
    let initial = a.channel.negotiation().ledger_snapshot();
    let a = handle.start_channel_updates(a, Default::default()).unwrap();
    let b = handle.start_channel_updates(b, Default::default()).unwrap();
    match case {
        Case::SoloRejections => {
            boxed_case(|| {
                solo_rejections(handle, network, channel, a, b, &mut a_client, &mut b_client)
            })
            .await;
        }
        Case::UnilateralPreparation => {
            boxed_case(|| preparation(handle, database, network, channel, initial)).await;
            shutdown_pair(a, b).await;
        }
        Case::ChainEvents
        | Case::WatcherHistory { .. }
        | Case::ImmediateSettlement
        | Case::CancelledSettlement
        | Case::UnlockHistory
        | Case::RejectedUnlock => {
            boxed_case(|| {
                snapshot_close(
                    handle,
                    network,
                    database,
                    channel,
                    a,
                    b,
                    &mut a_client,
                    &mut b_client,
                    case,
                )
            })
            .await
        }
        Case::ForceProgress | Case::ForceProgressClosing => {
            boxed_case(|| {
                force(
                    handle,
                    network,
                    database.view().unwrap().identity().genesis,
                    a,
                    b,
                    &mut a_client,
                    &mut b_client,
                    matches!(case, Case::ForceProgressClosing),
                )
            })
            .await
        }
        Case::Closed
        | Case::ClosedAdjustmentDepth { .. }
        | Case::ClosedZombie
        | Case::MissingAtSignature { .. } => {
            boxed_case(|| {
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
                    case,
                    #[cfg(feature = "test-support")]
                    gate,
                )
            })
            .await
        }
        _ => unreachable!(),
    }
}
async fn mutual_preparation(
    handle: &node::Handle,
    database: &ae_storage::Database,
    network: &ae_protocol::NetworkProfile,
    channel: [u8; 32],
    state: Arc<State>,
) {
    use ae_chain::channel::authentication::ClientSigners;
    use ae_channels::{funding, mutual as core};
    use ae_node::channels::{
        inputs,
        mutual::{self, Error, Input},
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
    let before = state.serialize(Default::default()).unwrap();
    let participants = [payer().public_key(), responder().public_key()];
    let input = Input {
        channel,
        account: participants[0],
        participants,
        state: state.clone(),
        options: mutual::RawOptions {
            default_ttl: core::RawTtl::Undefined,
            ..Default::default()
        },
        block: Block::Hash(pinned),
    };
    assert!(matches!(
        handle
            .prepare_channel_mutual_close_raw(
                [0xff; 32],
                input.clone(),
                Default::default(),
                deadline()
            )
            .await,
        Err(Error::Inputs(inputs::Error::Genesis))
    ));
    let held = handle
        .importer()
        .unwrap()
        .service_work_wait(128 << 20)
        .await
        .unwrap();
    assert!(matches!(
        handle
            .prepare_channel_mutual_close_raw(
                genesis,
                input.clone(),
                Default::default(),
                Instant::now() + Duration::from_millis(10)
            )
            .await,
        Err(Error::Inputs(inputs::Error::Timeout))
    ));
    drop(held);
    let request = handle
        .prepare_channel_mutual_close_raw(genesis, input.clone(), Default::default(), deadline())
        .await
        .unwrap();
    assert_eq!(request.tag, Tag::Shutdown);
    assert_eq!(request.block_hash(), &pinned.0);
    assert!(request.updates().is_empty());
    assert_eq!(request.signed().transaction().view().nonce(), 2.into());
    assert_eq!(
        request.signed().transaction().view().ttl(),
        Some(&(height + 100).into())
    );
    let TransactionLeaf::Channel(tx) = request.signed().transaction().leaf() else {
        panic!("channel close")
    };
    let Operation::CloseMutual {
        channel: actual,
        from,
        initiator_amount,
        responder_amount,
    } = tx.operation()
    else {
        panic!("mutual close")
    };
    assert_eq!(actual, &channel);
    assert_eq!(from.value, participants[0].0);
    let total = state
        .balance(participants[0])
        .unwrap()
        .unwrap()
        .add(&state.balance(participants[1]).unwrap().unwrap());
    assert_eq!(initiator_amount.add(responder_amount).add(tx.fee()), total);
    handle
        .verify_channel_client_transaction(
            genesis,
            channel,
            Arc::new(sign(&request, network, true)),
            ClientSigners::Both(participants),
            true,
            Default::default(),
            deadline(),
        )
        .await
        .unwrap();
    let mut oversized = input.clone();
    oversized.options.pricing.fee = Some(num_bigint::BigInt::from_bytes_be(
        num_bigint::Sign::Plus,
        &vec![1; 4097],
    ));
    assert!(matches!(
        handle
            .prepare_channel_mutual_close_raw(genesis, oversized, Default::default(), deadline())
            .await,
        Err(Error::Capacity)
    ));
    let limits = inputs::Limits {
        create: funding::Limits {
            transaction_bytes: 1,
            ..Default::default()
        },
        ..Default::default()
    };
    assert!(matches!(
        handle
            .prepare_channel_mutual_close_raw(genesis, input.clone(), limits, deadline())
            .await,
        Err(Error::Prepare(core::Error::Funding(
            funding::Error::Capacity
        )))
    ));
    let mut unavailable = input;
    unavailable.participants[1] = ae_types::AccountPublicKey([0xff; 32]);
    assert!(matches!(
        handle
            .prepare_channel_mutual_close_raw(genesis, unavailable, Default::default(), deadline())
            .await,
        Err(Error::Prepare(core::Error::AccountUnavailable))
    ));
    assert_eq!(state.serialize(Default::default()).unwrap(), before);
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
    mutual_preparation(handle, database, network, channel, state.clone()).await;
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
async fn conflict(client: &mut Receiver, code: u16, round: u64) {
    assert!(
        matches!(&client.recv(deadline()).await.unwrap().message.info, Payload::Conflict { code: actual, round: actual_round, .. } if *actual == code && actual_round == &round.into())
    );
}
async fn solo_history(
    owner: &service::Handle,
    n: i64,
    operations: &[&str],
    tags: &[&str],
) -> ae_node::channels::client::HistorySnapshot {
    let strings = |items: &[&str]| Some(items.iter().map(|s| (*s).to_owned()).collect());
    let query = ae_node::channels::client::HistoryQuery::new(n, strings(operations), strings(tags))
        .unwrap();
    read_history(owner, query).await
}
async fn read_history(
    owner: &service::Handle,
    query: ae_node::channels::client::HistoryQuery,
) -> ae_node::channels::client::HistorySnapshot {
    let service::Reply::History(log) = owner
        .history(query, deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap()
    else {
        panic!("expected channel history")
    };
    log
}

async fn signed_history(owner: &service::Handle, tag: Tag, signed: &Signed, expected: bool) {
    use ae_codec::api::{ApiType, encode};
    use ae_node::channels::client::HistoryValue;
    let log = solo_history(owner, 10, &["rcv"], &["signed"]).await;
    let raw = signed.encode();
    let matching = log
        .entries()
        .iter()
        .filter(|row| {
            matches!(row.entry.value.as_ref(), HistoryValue::Signature { tag: t, transaction }
            if *t == tag && transaction.as_ref() == raw.as_slice())
        })
        .count();
    assert_eq!(matching, usize::from(expected), "reply count for {tag:?}");
    if expected {
        // The original history formatter applies encode_info twice.
        let json: serde_json::Value = serde_json::from_slice(&log.json(1 << 20).unwrap()).unwrap();
        let tx = encode(ApiType::Transaction, &raw);
        assert_eq!(json[0]["type"], "receive");
        assert_eq!(json[0]["tag"], "signed");
        assert_eq!(json[0]["info"]["tx_type"], tag.name());
        assert_eq!(
            json[0]["info"]["tx"],
            encode(ApiType::Transaction, tx.as_bytes())
        );
    }
}

async fn rejected_history(owner: &service::Handle, tag: Tag, signed: &Signed, error: &'static str) {
    use ae_node::channels::client::{Event, HistoryFormatError, HistoryValue};
    let reply = tag != Tag::Slash;
    let mut expected = vec![("snd", "update_error"), ("rpt", "conflict"), ("rcv", error)];
    if reply {
        expected.push(("rcv", "signed"));
    }
    let log = solo_history(
        owner,
        expected.len() as i64,
        &["snd", "rpt", "rcv"],
        &["signed", error, "conflict", "update_error"],
    )
    .await;
    let rows = log.entries();
    assert_eq!(
        rows.iter()
            .map(|r| (r.entry.operation.as_str(), r.entry.tag.as_str()))
            .collect::<Vec<_>>(),
        expected
    );
    assert_eq!(
        rows[2].entry.value.as_ref(),
        &HistoryValue::Event(Event::PoolRejected(error))
    );
    assert!(matches!(
        log.json(1 << 20),
        Err(HistoryFormatError::NativeCase)
    ));
    drop(log);
    // Solo recovery records an outgoing map even without a peer response.
    let sent = solo_history(owner, 1, &["snd"], &["update_error"]).await;
    let json: serde_json::Value = serde_json::from_slice(&sent.json(4096).unwrap()).unwrap();
    assert_eq!(json[0]["info"]["error_code"], 5);
    drop(sent);
    signed_history(owner, tag, signed, reply).await;
}

// An ordinary client-supplied nonce of zero reaches the local pool with
// the expected operation and participant. A fresh request can then proceed.
async fn submit_zero_nonce(
    owner: &service::Handle,
    client: &mut Receiver,
    network: &ae_protocol::NetworkProfile,
    kind: Solo,
) -> Arc<Signed> {
    let request = command_request_with_nonce(owner, client, kind, Some(0)).await;
    assert_eq!(request.signed().transaction().view().nonce(), 0.into());
    let tx = request.signed().transaction().clone();
    let mut bytes = network.signing_prefix(false);
    bytes.extend(tx.encode());
    let closing = matches!(kind, Solo::Slash | Solo::Settle);
    let signature = if closing {
        responder().sign(&bytes)
    } else {
        payer().sign(&bytes)
    };
    let signed = Signed::new(tx, vec![signature]);
    command_signature(owner, kind, &signed).await;
    Arc::new(signed)
}

async fn reject_nonce(
    owner: &service::Handle,
    client: &mut Receiver,
    network: &ae_protocol::NetworkProfile,
    kind: Solo,
    round: u64,
) {
    let signed = submit_zero_nonce(owner, client, network, kind).await;
    let closing = matches!(kind, Solo::Slash | Solo::Settle);
    conflict(client, 5, round).await;
    phase(owner, if closing { Phase::Closing } else { Phase::Open }).await;
    rejected_history(
        owner,
        kind.tag(),
        &signed,
        if closing { "error" } else { "snapshot_error" },
    )
    .await;
}

#[allow(clippy::too_many_arguments)]
async fn solo_rejections(
    handle: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    channel: [u8; 32],
    a: service::Running,
    b: service::Running,
    a_client: &mut Receiver,
    b_client: &mut Receiver,
) {
    for kind in [Solo::Slash, Solo::Settle] {
        assert!(
            matches!(a.handle.unilateral(kind, Default::default(), Block::Hash(Hash256::ZERO), deadline()).unwrap().wait(deadline()).await, Err(service::CommandError::Round(e)) if matches!(e.as_ref(), ae_node::channels::update_session::Error::UnilateralState(_)))
        );
    }
    cosign(
        network,
        &a.handle,
        &b.handle,
        a_client,
        b_client,
        transfer(),
        2,
    )
    .await;
    let snapshot = command_request(&a.handle, a_client, Solo::SnapshotSolo).await;
    command_signature(&a.handle, Solo::SnapshotSolo, snapshot.signed()).await;
    open(&a.handle, 2).await;
    assert!(matches!(
        a_client
            .recv(Instant::now() + Duration::from_millis(10))
            .await,
        Err(ae_node::channels::client::Error::Timeout)
    ));
    reject_nonce(&a.handle, a_client, network, Solo::SnapshotSolo, 2).await;
    let close = command_request(&a.handle, a_client, Solo::CloseSolo).await;
    command_signature(&a.handle, Solo::CloseSolo, close.signed()).await;
    conflict(a_client, 5, 2).await;
    open(&a.handle, 2).await;
    let close = command_request(&a.handle, a_client, Solo::CloseSolo).await;
    let TransactionLeaf::Channel(tx) = close.signed().transaction().leaf() else {
        panic!()
    };
    let bad_nonce = onchain(network, 0, tx.operation().clone(), false);
    command_signature(&a.handle, Solo::CloseSolo, &bad_nonce).await;
    conflict(a_client, 5, 2).await;
    open(&a.handle, 2).await;
    assert!(!pooled(handle, bad_nonce.hash()).await);
    rejected_history(&a.handle, Tag::CloseSolo, &bad_nonce, "close_solo_error").await;
    let _close = command_request(&a.handle, a_client, Solo::CloseSolo).await;
    let mut postponed = a
        .handle
        .update(transfer(), Block::Hash(Hash256::ZERO), deadline())
        .unwrap();
    assert!(matches!(
        postponed.wait(Instant::now()).await,
        Err(service::CommandError::Timeout)
    ));
    a.handle
        .reject_signature(Tag::CloseSolo, 42, deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    conflict(a_client, 42, 2).await;
    assert!(matches!(
        postponed.wait(deadline()).await.unwrap(),
        service::Reply::Prepared(_)
    ));
    let request = signing(a_client, Tag::Update).await;
    complete(
        network, &a.handle, &b.handle, a_client, b_client, &request, 3,
    )
    .await;
    let close = owned_unilateral(&a.handle, a_client, network, Solo::CloseSolo, false, 2).await;
    let late = command_request(&a.handle, a_client, Solo::CloseSolo).await;
    mine(handle, Kind::Micro).await;
    for client in [&mut *a_client, &mut *b_client] {
        report(client, "solo_closing", &close).await;
        assert_eq!(
            client.recv(deadline()).await.unwrap().message.info,
            Payload::Info("closing".into())
        );
    }
    phase(&a.handle, Phase::Closing).await;
    let late = sign(&late, network, false);
    command_signature(&a.handle, Solo::CloseSolo, &late).await;
    assert!(!pooled(handle, late.hash()).await);
    assert!(
        matches!(a.handle.unilateral(Solo::CloseSolo, Default::default(), Block::Hash(Hash256::ZERO), deadline()).unwrap().wait(deadline()).await, Err(service::CommandError::Round(e)) if matches!(e.as_ref(), ae_node::channels::update_session::Error::UnilateralState(_)))
    );
    let settle = command_request(&a.handle, a_client, Solo::Settle).await;
    let TransactionLeaf::Channel(tx) = settle.signed().transaction().leaf() else {
        panic!()
    };
    let mut op = tx.operation().clone();
    let Operation::Settle { channel: wrong, .. } = &mut op else {
        panic!()
    };
    *wrong = [0xff; 32];
    let wrong = onchain(network, 3, op, false);
    assert!(
        matches!(a.handle.submit_signature(Tag::Settle, wrong.as_ref().clone(), deadline()).unwrap().wait(deadline()).await, Err(service::CommandError::Round(e)) if matches!(e.as_ref(), ae_node::channels::update_session::Error::Validation(ae_channels::updates::Error::ChannelId)))
    );
    let error = a_client.recv(deadline()).await.unwrap();
    assert_eq!(error.message.tag, "error");
    assert_eq!(
        error.message.info,
        Payload::Info("different_channel_id".into())
    );
    conflict(a_client, 1, 3).await;
    assert_eq!(
        a_client.recv(deadline()).await.unwrap().message.info,
        Payload::Info("open".into())
    );
    open(&a.handle, 3).await;
    assert_eq!(a.handle.status().round, 3.into());
    assert!(!pooled(handle, wrong.hash()).await);
    assert_ne!(channel, [0xff; 32]);
    shutdown_pair(a, b).await;
}
async fn pressured_change(
    handle: &node::Handle,
    owner: service::Running,
    receiver: &mut Receiver,
    change: &Signed,
    slash: Option<&Signed>,
) -> service::Running {
    use ae_node::channels::client::{HistoryQuery, HistoryValue};
    let mut handoff = take(owner).await;
    // Fill the snapshot history completely. For the stale close leave room
    // for the receipt (including this fixture's channel), but no report.
    let room = if slash.is_some() {
        512 + change.encode().len() + 256
    } else {
        0
    };
    let prior = super::leave::terminal_history(handoff.session.reports(), receiver, room).await;
    let mut owner = handle
        .resume_channel_updates(handoff, Default::default())
        .unwrap();
    mine(handle, Kind::Micro).await;
    let (tag, info, signed) = match slash {
        None => ("channel_changed", "channel_changed", change),
        Some(latest) => ("channel_closing", "can_slash", latest),
    };
    tokio::select! {
        _ = async {
            report(receiver, info, signed).await;
            if slash.is_some() {
                assert_eq!(receiver.recv(deadline()).await.unwrap().message.info, Payload::Info("closing".into()));
            }
        } => (),
        result = owner.finish(deadline()) => {
            if let Ok(service::Outcome::Handoff(h)) = result
                && let service::Reason::Operational { error, .. } = h.reason
            {
                panic!("{tag} handed off before reporting: {error:?}");
            }
            panic!("{tag} owner stopped before reporting");
        }
    }
    let history = read_history(&owner.handle, HistoryQuery::new(64, None, None).unwrap()).await;
    let rows = history.entries();
    let i = usize::from(slash.is_some());
    if i == 1 {
        assert_eq!(
            rows[0].entry.value.as_report().unwrap().info,
            Payload::Info("closing".into())
        );
    }
    assert_eq!(rows[i].entry.tag, "on_chain_tx");
    assert!(matches!(&rows[i].entry.value.as_report().unwrap().info,
        Payload::OnChain { transaction, info: action, .. } if transaction.as_ref() == signed.encode() && action == info));
    let received = &rows[i + 1].entry;
    assert_eq!(received.operation, "rcv");
    assert_eq!(received.tag, tag);
    let HistoryValue::ChannelChanged {
        transaction,
        channel,
        ..
    } = received.value.as_ref()
    else {
        panic!("missing watcher receipt")
    };
    assert_eq!(transaction.as_ref(), change.encode());
    if slash.is_some() {
        assert!(512 + transaction.len() + channel.len() <= room);
    }
    assert!(&rows[i + 2..] == prior.as_slice());
    owner
}
#[allow(clippy::too_many_arguments)]
async fn snapshot_close(
    handle: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    database: &ae_storage::Database,
    channel: [u8; 32],
    a: service::Running,
    b: service::Running,
    a_client: &mut Receiver,
    b_client: &mut Receiver,
    case: Case,
) {
    let genesis = database.view().unwrap().identity().genesis.0;
    let immediate = matches!(case, Case::ImmediateSettlement | Case::CancelledSettlement);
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
    let snapshot =
        owned_unilateral(&a.handle, a_client, network, Solo::SnapshotSolo, false, 2).await;
    open(&a.handle, 2).await;
    signed_history(&a.handle, Tag::SnapshotSolo, &snapshot, true).await;
    a.handle
        .update(transfer(), Block::Hash(Hash256::ZERO), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let request = signing(a_client, Tag::Update).await;
    assert!(
        matches!(snapshot.transaction().leaf(), TransactionLeaf::Channel(tx)
        if matches!(tx.operation(), Operation::SnapshotSolo { payload, .. } if payload == &signed.encode()))
    );
    if matches!(case, Case::WatcherHistory { closing: false }) {
        a = pressured_change(handle, a, a_client, &snapshot, None).await;
    } else {
        mine(handle, Kind::Micro).await;
        report(a_client, "channel_changed", &snapshot).await;
    }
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
    let requested = command_request(&a.handle, a_client, Solo::CloseSolo).await;
    assert_ne!(requested.signed().transaction(), close.transaction());
    // Native close_solo accepts a different signed template. Keep the stale
    // state to exercise the peer's actual slash path through its own command.
    command_signature(&a.handle, Solo::CloseSolo, &close).await;
    signed_history(&a.handle, Tag::CloseSolo, &close, true).await;
    if matches!(case, Case::WatcherHistory { closing: true }) {
        a = pressured_change(handle, a, a_client, &close, Some(&latest)).await;
    } else {
        mine(handle, Kind::Micro).await;
        report(a_client, "can_slash", &latest).await;
        assert_eq!(
            a_client.recv(deadline()).await.unwrap().message.info,
            Payload::Info("closing".into())
        );
    }
    report(b_client, "can_slash", &latest).await;
    assert_eq!(
        b_client.recv(deadline()).await.unwrap().message.info,
        Payload::Info("closing".into())
    );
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
    async fn stop_closing(owner: &mut service::Running) {
        owner.stop();
        assert!(matches!(
            owner.finish(deadline()).await,
            Err(service::Error::Stopped)
        ));
    }
    // RejectedUnlock mines one extra key. A close watch started here could
    // remember the pre-slash lock and legitimately purge both cache entries
    // at the final key. Start that watch after the slash extends the lock.
    let wait_for_slash = matches!(case, Case::RejectedUnlock);
    if !wait_for_slash {
        stop_closing(&mut a).await;
    }
    // Native watcher history orders equal-height microblocks by block hash.
    // A new generation makes the slash the unambiguous latest transaction.
    mine(handle, Kind::Key).await;
    if matches!(case, Case::ImmediateSettlement) {
        reject_nonce(&b.handle, b_client, network, Solo::Slash, 3).await;
    }
    let slash = owned_unilateral(&b.handle, b_client, network, Solo::Slash, true, 1).await;
    signed_history(&b.handle, Tag::Slash, &slash, true).await;
    mine(handle, Kind::Micro).await;
    report(b_client, "solo_closing", &slash).await;
    if wait_for_slash {
        report(a_client, "solo_closing", &slash).await;
        stop_closing(&mut a).await;
        // Keep the independent cache watcher active throughout settlement.
        within(async {
            loop {
                let status = handle
                    .channel_cache_status(channel, deadline())
                    .await
                    .unwrap();
                assert!(status.last_failure.is_none(), "{status:?}");
                if status.close_watch_registered {
                    assert_eq!(status.state.in_ram.len(), 1);
                    assert_eq!(status.state.on_disk.len(), 1);
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await;
    }
    let slash_block = database.view().unwrap().status().tip.unwrap();
    // No repeated closing entry report; a disconnected peer cannot interrupt
    // the remaining participant's on-chain closing sequence.
    if immediate {
        for _ in 0..3 {
            mine(handle, Kind::Key).await;
        }
    }
    if matches!(case, Case::ImmediateSettlement) {
        reject_nonce(&b.handle, b_client, network, Solo::Settle, 3).await;
    }
    // Observe only this owner's settlement window. A missing pool entry
    // alone cannot distinguish rejection from a missing unlock callback.
    let pressure = matches!(case, Case::UnlockHistory);
    let observed = (pressure || matches!(case, Case::RejectedUnlock)).then(|| {
        let pushes = Arc::new(SettlementPushes::default());
        let binding = database.instrumentation().bind(pushes.clone()).unwrap();
        (pushes, binding)
    });
    let mut prior = None;
    let mut settle = if pressure {
        let request = command_request(&b.handle, b_client, Solo::Settle).await;
        let tx = request.signed().transaction().clone();
        assert_eq!(tx.view().nonce(), 2.into());
        let mut bytes = network.signing_prefix(false);
        bytes.extend(tx.encode());
        let signed = Arc::new(Signed::new(tx, vec![responder().sign(&bytes)]));
        let mut handoff = take(b).await;
        // Reserve exactly one signature receipt. The waiting owner will
        // have no history space when the watcher completes the request.
        prior = Some(
            super::leave::terminal_history(
                handoff.session.reports(),
                b_client,
                signed.encode().len() + 256,
            )
            .await,
        );
        b = handle
            .resume_channel_updates(handoff, Default::default())
            .unwrap();
        command_signature(&b.handle, Solo::Settle, &signed).await;
        signed
    } else if observed.is_some() {
        submit_zero_nonce(&b.handle, b_client, network, Solo::Settle).await
    } else if matches!(case, Case::CancelledSettlement) {
        let (resumed, signed) = cancelled_settlement(handle, network, b, b_client).await;
        b = resumed;
        signed
    } else {
        owned_unilateral(&b.handle, b_client, network, Solo::Settle, true, 2).await
    };
    phase(&b.handle, Phase::Closing).await;
    assert_eq!(pooled(handle, settle.hash()).await, immediate);
    signed_history(&b.handle, Tag::Settle, &settle, true).await;
    assert_no_unlock(&b.handle).await;
    if !immediate {
        // A handoff while waiting retains the exact signed settlement and its
        // installed unlock request, including after the caller's timed-out wait.
        let handoff = take(b).await;
        b = handle
            .resume_channel_updates(handoff, Default::default())
            .unwrap();
        // A two-block lock is still in force at equality.
        for _ in 0..2 {
            mine(handle, Kind::Key).await;
        }
        assert!(!pooled(handle, settle.hash()).await);
        assert_no_unlock(&b.handle).await;
        if let Some((pushes, _)) = &observed {
            assert_eq!(pushes.counts(), [0, 0, 0], "still locked at equality");
        }
        mine(handle, Kind::Key).await;
        let pushed = tokio::time::timeout_at(deadline(), async {
            if let Some((pushes, _)) = &observed {
                while pushes.counts() == [0, 0, 0] {
                    tokio::task::yield_now().await;
                }
            } else {
                while !pooled(handle, settle.hash()).await {
                    tokio::task::yield_now().await;
                }
            }
        });
        tokio::select! {
            result = pushed => result.unwrap(),
            result = b.finish(deadline()), if pressure => {
                let handoff = result.unwrap().into_handoff().expect("early unlock stop");
                let pushes = &observed.as_ref().unwrap().0;
                unexpected_unlock_handoff(handle, handoff, pushes).await;
            }
        }
        signed_history(&b.handle, Tag::Settle, &settle, true).await;
        let log = solo_history(&b.handle, 10, &["rcv"], &["signed", "channel_unlocked"]).await;
        assert_unlock_history(&log, database, channel, slash_block, &slash);
        drop(log);
        if let Some(prior) = prior {
            use ae_node::channels::client::HistoryQuery;
            assert_eq!(observed.as_ref().unwrap().0.counts(), [1, 0, 0]);
            assert!(pooled(handle, settle.hash()).await);
            let log = read_history(&b.handle, HistoryQuery::new(64, None, None).unwrap()).await;
            assert!(&log.entries()[2..] == prior.as_slice());
        } else if let Some((pushes, _)) = &observed {
            let rejected = settle.hash();
            assert_rejected_unlock(&b.handle, b_client, database, pushes, rejected).await;
            // A further key must not cause another push or emit a conflict.
            mine(handle, Kind::Key).await;
            assert_rejected_unlock(&b.handle, b_client, database, pushes, rejected).await;
            settle = owned_unilateral(&b.handle, b_client, network, Solo::Settle, true, 2).await;
            assert_ne!(settle.hash(), rejected);
            assert!(pooled(handle, settle.hash()).await);
            signed_history(&b.handle, Tag::Settle, &settle, true).await;
            assert_eq!(
                pushes.counts(),
                [1, 0, 1],
                "only the fresh request succeeds"
            );
        }
    }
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
    if let Some((pushes, _)) = observed {
        assert_eq!(
            pushes.counts(),
            [1, 0, u64::from(!pressure)],
            "no replay before confirmation"
        );
    }
}

async fn unexpected_unlock_handoff(
    handle: &node::Handle,
    handoff: service::Handoff,
    pushes: &SettlementPushes,
) -> ! {
    use ae_node::channels::{client, funding, update_session, watcher};
    fn blocked(handoff: &service::Handoff) -> Hash256 {
        let service::Reason::Operational {
            error: update_session::Error::Client(error),
            event: Some(funding::Event::Chain(watcher::Notification::Unlocked(unlock))),
        } = &handoff.reason
        else {
            panic!("unexpected unlock handoff")
        };
        assert!(matches!(error.as_ref(), client::Error::Capacity));
        unlock.block
    }
    // A retained notification alone is insufficient. Verify that a plain
    // owner resume cannot clear this failure on the unmodified service.
    let block = blocked(&handoff);
    assert_eq!(pushes.counts(), [0, 0, 0]);
    let mut retry = handle
        .resume_channel_updates(handoff, Default::default())
        .unwrap();
    let again = retry
        .finish(deadline())
        .await
        .unwrap()
        .into_handoff()
        .unwrap();
    assert_eq!(blocked(&again), block);
    assert_eq!(pushes.counts(), [0, 0, 0]);
    panic!("full history blocked the same unlock before settlement on initial delivery and resume");
}

// Pool admission observations exclude reads, worker maintenance and
// chain updates. Count submissions, ignores and policy errors separately.
#[derive(Default)]
struct SettlementPushes([std::sync::atomic::AtomicU64; 3]);

impl SettlementPushes {
    fn counts(&self) -> [u64; 3] {
        self.0
            .each_ref()
            .map(|n| n.load(std::sync::atomic::Ordering::SeqCst))
    }
}

impl ae_chain::instrumentation::Sink for SettlementPushes {
    fn event(&self, event: ae_chain::instrumentation::Event) {
        use ae_chain::instrumentation::{Counter, Event};
        let Event::Counter(counter, value) = event else {
            return;
        };
        let index = match counter {
            Counter::PoolPush => 0,
            Counter::PoolPushIgnore => 1,
            Counter::PoolPushError => 2,
            _ => return,
        };
        self.0[index].fetch_add(value, std::sync::atomic::Ordering::SeqCst);
    }
    fn start(
        &self,
        _: ae_chain::instrumentation::Stage,
    ) -> Option<Box<dyn ae_chain::instrumentation::Span>> {
        None
    }
}

async fn assert_rejected_unlock(
    owner: &service::Handle,
    client: &mut Receiver,
    database: &ae_storage::Database,
    pushes: &SettlementPushes,
    rejected: Hash256,
) {
    // Serialize this read through the owner after the pool receipt. The
    // original direct unlock push ignores rejection without entering recovery.
    let log = solo_history(
        owner,
        10,
        &["rcv", "rpt", "snd"],
        &[
            "channel_unlocked",
            "signed",
            "error",
            "conflict",
            "update_error",
        ],
    )
    .await;
    let rows = log.entries();
    assert_eq!(
        rows.iter()
            .filter(|r| r.entry.tag == "channel_unlocked")
            .count(),
        1
    );
    assert_eq!(rows[0].entry.tag, "channel_unlocked");
    assert_eq!(rows[1].entry.tag, "signed");
    assert_eq!(pushes.counts(), [0, 0, 1]);
    assert_eq!(
        database
            .pool_view()
            .unwrap()
            .client_location(rejected)
            .unwrap(),
        ae_mempool::pool::Location::Unknown
    );
    let status = owner.status();
    assert_eq!(status.phase, Phase::Closing);
    assert_eq!(status.round, 3.into());
    assert!(status.connected);
    assert!(matches!(
        client.recv(Instant::now()).await,
        Err(ae_node::channels::client::Error::Timeout)
    ));
}

async fn assert_no_unlock(owner: &service::Handle) {
    let log = solo_history(owner, 1, &["rcv"], &["channel_unlocked"]).await;
    assert!(log.entries().is_empty());
}

fn assert_unlock_history(
    log: &ae_node::channels::client::HistorySnapshot,
    database: &ae_storage::Database,
    channel: [u8; 32],
    slash_block: Hash256,
    slash: &Signed,
) {
    use ae_node::channels::client::HistoryValue;
    let rows = log.entries();
    assert_eq!(
        rows.iter()
            .filter(|row| row.entry.tag == "channel_unlocked")
            .count(),
        1,
        "one receipt per completed unlock watch"
    );
    let [unlock, signed, ..] = rows else {
        panic!("missing settlement history")
    };
    assert_eq!(unlock.entry.tag, "channel_unlocked");
    assert!(matches!(
        signed.entry.value.as_ref(),
        HistoryValue::Signature {
            tag: Tag::Settle,
            ..
        }
    ));
    let HistoryValue::ChannelUnlocked {
        channel_id,
        channel: raw,
        block,
        changed,
        latest,
    } = unlock.entry.value.as_ref()
    else {
        panic!("missing unlock status");
    };
    let view = database.view().unwrap();
    let top = view.status().tip.unwrap();
    let height = view.require_header(top).unwrap().common().height;
    let state = ae_chain::channel::Reader::new(&view, Default::default())
        .unwrap()
        .query_at(channel, top)
        .unwrap();
    assert_eq!(*channel_id, channel);
    assert_eq!(*block, top);
    assert_eq!(state.locked_until, (height - 1).into());
    assert_eq!(raw.as_ref(), state.serialize().unwrap());
    assert!(*changed);
    let (latest_block, transaction) = latest.as_ref().expect("latest slash");
    assert_eq!(*latest_block, slash_block);
    assert_ne!(*latest_block, top);
    assert_eq!(transaction.as_ref(), slash.encode());
    // The native formatter cannot render the nested watcher status map.
    let json: serde_json::Value = serde_json::from_slice(&log.json(1 << 20).unwrap()).unwrap();
    assert_eq!(json[0]["type"], "receive");
    assert_eq!(json[0]["tag"], "channel_unlocked");
    assert_eq!(json[0]["info"], "encode_error");
    assert_eq!(json[1]["info"]["tx_type"], "settle_tx");
}

async fn cancelled_settlement(
    handle: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    running: service::Running,
    client: &mut Receiver,
) -> (service::Running, Arc<Signed>) {
    use std::{future::Future, task::Poll};
    let mut handoff = take(running).await;
    let session = &mut handoff.session;
    let prepared = session
        .prepare_unilateral(
            Solo::Settle,
            ae_channels::unilateral::Options {
                pricing: ae_channels::funding::Options {
                    fee: Some(100_000_000_000_000u64.into()),
                    ..Default::default()
                },
                ..Default::default()
            },
            Block::Hash(Hash256::ZERO),
            deadline(),
        )
        .await
        .unwrap();
    session.deliver_signature_request(deadline()).await.unwrap();
    let request = signing(client, Tag::Settle).await;
    assert_eq!(request.signed(), prepared.request.signed());
    assert_eq!(request.signed().transaction().view().nonce(), 2.into());
    let transaction = request.signed().transaction().clone();
    let mut bytes = network.signing_prefix(false);
    bytes.extend(transaction.encode());
    let signed = Arc::new(Signed::new(transaction, vec![responder().sign(&bytes)]));
    let pool = handle
        .pow()
        .unwrap()
        .workers()
        .unwrap()
        .bindings()
        .admission
        .current()
        .unwrap()
        .client;
    let before = pool.info().submitted;
    {
        let mut submit = std::pin::pin!(session.submit_signature(
            Tag::Settle,
            signed.as_ref().clone(),
            deadline()
        ));
        // Cancel after the real pool accepted the push, while either that
        // receipt or the following watcher receipt is still being awaited.
        let result = tokio::time::timeout_at(
            deadline(),
            std::future::poll_fn(|cx| match submit.as_mut().poll(cx) {
                Poll::Ready(result) => Poll::Ready(Some(result)),
                Poll::Pending if pool.info().submitted > before => Poll::Ready(None),
                Poll::Pending => Poll::Pending,
            }),
        )
        .await
        .unwrap();
        assert!(result.is_none(), "cancel an accepted, unfinished operation");
    }
    assert_eq!(session.phase(), Phase::Submitting);
    assert!(matches!(
        session
            .prepare_unilateral(
                Solo::Settle,
                Default::default(),
                Block::Hash(Hash256::ZERO),
                deadline()
            )
            .await,
        Err(ae_node::channels::update_session::Error::Phase)
    ));
    assert!(matches!(
        session
            .submit_signature(Tag::Settle, request.signed().as_ref().clone(), deadline())
            .await,
        Err(ae_node::channels::update_session::Error::AlreadyAccepted)
    ));
    session.resume_solo(deadline()).await.unwrap();
    assert_eq!(session.phase(), Phase::Closing);
    assert_eq!(
        pool.info().submitted,
        before + 1,
        "never resubmit an accepted pool push"
    );
    assert!(matches!(
        session.resume_solo(deadline()).await,
        Err(ae_node::channels::update_session::Error::Phase)
    ));
    (
        handle
            .resume_channel_updates(handoff, Default::default())
            .unwrap(),
        signed,
    )
}
async fn missing_at_signature(
    handle: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    a: service::Running,
    b: service::Running,
    client: &mut Receiver,
    close: Arc<Signed>,
    report_error: bool,
) {
    use ae_node::channels::client::{Event, HistoryValue};

    let request = command_request(&a.handle, client, Solo::CloseSolo).await;
    let signed = sign(&request, network, false);
    // Hold the owners across inclusion so the signature is handled before
    // the queued watcher cast, while the channel is already gone on chain.
    let mut a = take(a).await.session;
    let b = take(b).await.session;
    assert_eq!(a.phase(), Phase::AwaitingSignature);
    admit(handle, close).await;
    mine(handle, Kind::Micro).await;
    a.submit_signature(Tag::CloseSolo, signed.clone(), deadline())
        .await
        .unwrap();
    assert_eq!(a.phase(), Phase::Stopped);
    assert!(!pooled(handle, signed.hash()).await);
    let expected = [("rpt", "error"), ("evt", "close"), ("rcv", "signed")];
    let offset = usize::from(!report_error);
    let rows = a
        .reports()
        .history((expected.len() - offset) as i64, None, None);
    assert_eq!(
        rows.iter()
            .map(|r| (r.entry.operation.as_str(), r.entry.tag.as_str()))
            .collect::<Vec<_>>(),
        &expected[offset..]
    );
    if report_error {
        let error = client.recv(deadline()).await.unwrap().message;
        assert_eq!(error.tag, "error");
        assert_eq!(error.info, Payload::Info("not_found".into()));
        assert_eq!(rows[0].entry.value.as_report(), Some(&error));
    } else {
        assert!(matches!(
            client
                .recv(Instant::now() + Duration::from_millis(10))
                .await,
            Err(ae_node::channels::client::Error::Timeout)
        ));
    }
    assert_eq!(
        rows[1 - offset].entry.value.as_ref(),
        &HistoryValue::Event(Event::CloseError("not_found".into()))
    );
    assert!(matches!(
        rows[2-offset].entry.value.as_ref(),
        HistoryValue::Signature { tag: Tag::CloseSolo, transaction }
            if transaction.as_ref() == signed.encode().as_slice()
    ));
    a.shutdown().await;
    b.shutdown().await;
}

async fn retained_history(owner: &service::Handle) -> ae_node::channels::client::HistorySnapshot {
    let query = ae_node::channels::client::HistoryQuery::new(128, None, None).unwrap();
    read_history(owner, query).await
}

async fn late_adjustment_depths(
    handle: &node::Handle,
    mut running: service::Running,
    channel: [u8; 32],
    sequence: &[LateDepth],
) -> service::Running {
    use ae_node::channels::{
        client::{HistoryQuery, HistoryValue},
        funding::Event,
        watcher::Notification,
    };
    // Compare the entire retained prefix after each callback, including
    // the empty control. No late callback may consume the real close watch.
    let prior = retained_history(&running.handle).await;
    for count in 0..=sequence.len() {
        if count > 0 {
            let (tag, transaction) = sequence[count - 1];
            let mut handoff = take(running).await;
            handoff.reason = service::Reason::Event(Event::Chain(Notification::MinimumDepth {
                channel,
                transaction: Some(transaction),
                tag: tag.into(),
            }));
            running = handle
                .resume_channel_updates(handoff, Default::default())
                .unwrap();
        }
        let query = HistoryQuery::new(
            3,
            Some(vec!["drop".into()]),
            Some(vec!["minimum_depth_achieved".into()]),
        )
        .unwrap();
        let history = read_history(&running.handle, query).await;
        assert_eq!(running.handle.status().phase, Phase::Closed);
        assert_eq!(history.entries().len(), count);
        for (row, &(tag, transaction)) in
            history.entries().iter().zip(sequence[..count].iter().rev())
        {
            assert_eq!(
                row.entry.value.as_ref(),
                &HistoryValue::DroppedDepth {
                    channel_id: channel,
                    transaction: Some(transaction),
                    tag: tag.into(),
                }
            );
        }
        assert_eq!(history.json(4096).unwrap(), b"[]");
        if count > 0 {
            let current = retained_history(&running.handle).await;
            let (drops, rest) = current.entries().split_at(count);
            assert_eq!(drops, history.entries());
            assert_eq!(rest, prior.entries());
        }
    }
    running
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
    case: Case,
    #[cfg(feature = "test-support")] gate: Option<&Budget>,
) {
    let zombie = matches!(case, Case::ClosedZombie);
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
    if let Case::MissingAtSignature {
        report_error,
        cancel,
    } = case
    {
        #[cfg(feature = "test-support")]
        if let Some(gate) = gate {
            boxed_case(|| {
                terminal::missing(
                    handle,
                    network,
                    (a, b),
                    a_client,
                    (channel, close),
                    (report_error, cancel),
                    gate,
                )
            })
            .await;
            return;
        }

        assert!(!cancel);
        boxed_case(|| missing_at_signature(handle, network, a, b, a_client, close, report_error))
            .await;
        return;
    }
    admit(handle, close.clone()).await;
    mine(handle, Kind::Micro).await;
    report(a_client, "channel_closed", &close).await;
    report(b_client, "channel_closed", &close).await;
    phase(&a.handle, Phase::Closed).await;
    phase(&b.handle, Phase::Closed).await;
    let (report_info, report_debug) = if let Case::ClosedAdjustmentDepth {
        sequences: [initiator, responder],
        info,
        debug,
    } = case
    {
        a = late_adjustment_depths(handle, a, channel, initiator).await;
        b = late_adjustment_depths(handle, b, channel, responder).await;
        (info, debug)
    } else {
        (true, true)
    };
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
    let earlier = if report_debug && matches!(case, Case::ClosedAdjustmentDepth { .. }) {
        [
            Some(retained_history(&a.handle).await),
            Some(retained_history(&b.handle).await),
        ]
    } else {
        [None, None]
    };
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
    for (client, earlier) in [a_client, b_client].into_iter().zip(earlier) {
        use ae_node::channels::client::{Event, HistoryValue};
        let info = if report_info {
            let info = client.recv(deadline()).await.unwrap().message;
            assert_eq!(info.channel, Some(channel));
            assert_eq!(info.tag, "info");
            assert_eq!(info.info, Payload::Info(reason.report().into()));
            let died = client.recv(deadline()).await.unwrap().message;
            assert_eq!(died.channel, Some(channel));
            assert_eq!(died.tag, "info");
            assert_eq!(
                died.info,
                Payload::Died(ae_node::channels::client::ExitReason::Atom(
                    if zombie { "zombie_channel" } else { "normal" }.into()
                ))
            );
            Some(info)
        } else {
            None
        };
        if !report_debug {
            assert!(matches!(
                client.recv(deadline()).await,
                Err(ae_node::channels::client::Error::Closed)
            ));
            continue;
        }
        let debug = client.recv(deadline()).await.unwrap().message;
        assert_eq!(debug.tag, "debug");
        assert_eq!(debug.channel, Some(channel));
        let Payload::Log(entries) = &debug.info else {
            panic!("missing terminal debug history")
        };
        let rows: Vec<_> = entries.iter().map(|row| &row.entry).collect();
        let expected: &[(&str, &str)] = if zombie {
            &[
                ("evt", "close"),
                ("rcv", "channel_changed"),
                ("rpt", "info"),
            ]
        } else if report_info {
            &[("rpt", "info"), ("evt", "close")]
        } else {
            &[("evt", "close")]
        };
        assert_eq!(
            rows.iter()
                .take(expected.len())
                .map(|row| (row.operation.as_str(), row.tag.as_str()))
                .collect::<Vec<_>>(),
            expected
        );
        let close_index = usize::from(!zombie && report_info);
        assert_eq!(
            rows[close_index].value.as_ref(),
            &HistoryValue::Event(Event::CloseAtom(reason.report().into()))
        );
        if let Some(info) = info {
            assert_eq!(
                rows[if zombie { 2 } else { 0 }].value.as_report(),
                Some(&info)
            );
        }
        assert_eq!(rows.iter().filter(|row| row.tag == "close").count(), 1);
        if let Some(earlier) = earlier {
            // The debug snapshot predates the death report. It retains every
            // earlier entry, including any dropped depths, newest first.
            assert_eq!(&entries[expected.len()..], earlier.entries());
        }
        // A rollback to the creation microblock delivers the original
        // watcher change again. Both histories retain the funding receipt.
        let changes: Vec<_> = rows
            .iter()
            .enumerate()
            .filter_map(|(i, row)| (row.tag == "channel_changed").then_some(i))
            .collect();
        assert_eq!(changes.len(), 1 + usize::from(zombie));
        let funding = *changes.last().unwrap();
        assert!(funding >= expected.len());
        assert!(
            rows[..funding]
                .iter()
                .any(|row| row.tag == "funding_locked" && row.operation == "rcv")
        );
        if zombie {
            assert_eq!(changes[0], 1);
        }
        for index in changes {
            assert_eq!(rows[index].operation, "rcv");
            let HistoryValue::ChannelChanged {
                channel_id,
                channel: raw,
                block,
                transaction_hash,
                transaction,
            } = rows[index].value.as_ref()
            else {
                panic!("missing channel change payload")
            };
            let prior = state.latest_signed().unwrap().1;
            assert_eq!(*channel_id, channel);
            assert_eq!(*block, created);
            assert_eq!(*transaction_hash, prior.hash());
            assert_eq!(transaction.as_ref(), prior.encode());
            let view = database.view().unwrap();
            let restored = ae_chain::channel::Reader::new(&view, Default::default())
                .unwrap()
                .query_at(channel, created)
                .unwrap();
            assert_eq!(raw.as_ref(), restored.serialize().unwrap());
        }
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
pub(super) fn force_updates() -> (Update, Update) {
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
    (create, call)
}

// Construct the external party's round-one ledger independently. The
// funding owner still has an unsigned ledger until it accepts the peer lock.
async fn initial_input(
    handle: &node::Handle,
    peer: &opening::Accepted,
    channel: [u8; 32],
    create: &Signed,
) -> ae_node::channels::updates::Input {
    use ae_node::channels::updates::{Action, Input, Outcome};
    let genesis = *peer.negotiation().chain_hash();
    let mut input = Input {
        state: peer.negotiation().ledger_snapshot(),
        updates: Arc::from([]),
        channel,
        reserve: peer.negotiation().parameters().channel_reserve.clone(),
        block: Block::Hash(Hash256::ZERO),
    };
    let execute = |input, action| {
        handle.execute_channel_update(genesis, input, action, Default::default(), deadline())
    };
    let Outcome::Applied(initial) = execute(input.clone(), Action::Apply(Arc::new(create.clone())))
        .await
        .unwrap()
        .outcome
    else {
        panic!("apply create")
    };
    input.state = Arc::from(initial);
    input
}

pub(super) async fn initial_close(
    handle: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    peer: &opening::Accepted,
    channel: [u8; 32],
    create: &Signed,
) -> Arc<Signed> {
    let input = initial_input(handle, peer, channel, create).await;
    prepared_unilateral(
        handle,
        network,
        *peer.negotiation().chain_hash(),
        channel,
        input.state,
        Solo::CloseSolo,
        2,
    )
    .await
}

// Build a valid round-three force from a separate copy of the channel.
// The funding owner has only the pending create and has never seen round two.
pub(super) async fn initial_force(
    handle: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    peer: &opening::Accepted,
    channel: [u8; 32],
    create: &Signed,
) -> Arc<Signed> {
    use ae_node::channels::{
        force_progress as force,
        updates::{Action, Outcome},
    };
    let (contract, call) = force_updates();
    let genesis = *peer.negotiation().chain_hash();
    let mut input = initial_input(handle, peer, channel, create).await;
    let execute = |input, action| {
        handle.execute_channel_update(genesis, input, action, Default::default(), deadline())
    };
    input.updates = vec![contract].into();
    let Outcome::Prepared { signed, .. } = execute(input.clone(), Action::Prepare)
        .await
        .unwrap()
        .outcome
    else {
        panic!("prepare contract")
    };
    let mut bytes = network.signing_prefix(false);
    bytes.extend(signed.transaction().encode());
    let offchain = Arc::new(SignedTransaction::new(
        signed.transaction().clone(),
        vec![payer().sign(&bytes), responder().sign(&bytes)],
    ));
    let Outcome::Applied(state) = execute(input.clone(), Action::Apply(offchain.clone()))
        .await
        .unwrap()
        .outcome
    else {
        panic!("apply contract")
    };
    let request = handle
        .prepare_channel_force_progress(
            genesis,
            force::Input {
                channel,
                account: payer().public_key(),
                state: Arc::from(state),
                reserve: input.reserve,
                update: call,
                options: force::Options {
                    fee: Some(1_000_000_000_000_000u64.into()),
                    ..Default::default()
                },
                block: input.block,
            },
            Default::default(),
            deadline(),
        )
        .await
        .unwrap();
    let forced = Arc::new(sign(&request, network, false));
    assert!(
        matches!(forced.transaction().leaf(),TransactionLeaf::Channel(tx)
        if matches!(tx.operation(),Operation::ForceProgress {payload,round,..} if *payload == offchain.encode() && *round == 3.into()))
    );
    forced
}

#[allow(clippy::too_many_arguments)]
async fn force(
    handle: &node::Handle,
    network: &ae_protocol::NetworkProfile,
    pin: Hash256,
    a: service::Running,
    b: service::Running,
    a_client: &mut Receiver,
    b_client: &mut Receiver,
    closing: bool,
) {
    let (create, call) = force_updates();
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
    let old_a = a.session.cache().fetch(deadline()).await.unwrap().state;
    let old_b = b.session.cache().fetch(deadline()).await.unwrap().state;
    let a = start(handle, a);
    let b = start(handle, b);
    if closing {
        let close = owned_unilateral(&a.handle, a_client, network, Solo::CloseSolo, false, 2).await;
        mine(handle, Kind::Micro).await;
        for client in [&mut *a_client, &mut *b_client] {
            report(client, "solo_closing", &close).await;
            assert_eq!(
                client.recv(deadline()).await.unwrap().message.info,
                Payload::Info("closing".into())
            );
        }
        phase(&a.handle, Phase::Closing).await;
        phase(&b.handle, Phase::Closing).await;
        mine(handle, Kind::Key).await;
    }
    let mut wrong = call.clone();
    let Update::CallContract { caller, .. } = &mut wrong else {
        panic!()
    };
    *caller = responder().public_key();
    assert!(
        matches!(a.handle.force_progress(wrong,Default::default(),Block::Hash(Hash256::ZERO),deadline()).unwrap().wait(deadline()).await,Err(service::CommandError::Round(e)) if matches!(e.as_ref(),ae_node::channels::update_session::Error::ForceProgress(e) if matches!(e.as_ref(),ae_node::channels::force_progress::Error::Prepare(ae_channels::force_progress::Error::ConflictingAccounts))))
    );
    // The historical signing pin is retained, while the actual contract call
    // executes at the current top, where this channel and contract exist.
    let pool = handle
        .pow()
        .unwrap()
        .workers()
        .unwrap()
        .bindings()
        .admission
        .current()
        .unwrap()
        .client;
    let before = pool.info().submitted;
    let request = force_request(&a.handle, a_client, call.clone(), pin).await;
    assert_eq!(
        pool.info().submitted,
        before + 4,
        "one nonce lookup and three price reads, even with a preset fee"
    );
    assert_eq!(request.block_hash(), &pin.0);
    a.handle
        .submit_signature(
            Tag::ForceProgress,
            request.signed().as_ref().clone(),
            deadline(),
        )
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    open(&a.handle, 2).await;
    if closing {
        assert_eq!(
            a_client.recv(deadline()).await.unwrap().message.info,
            Payload::Info("open".into())
        );
    }
    assert!(matches!(
        a_client
            .recv(Instant::now() + Duration::from_millis(10))
            .await,
        Err(ae_node::channels::client::Error::Timeout)
    ));
    let request = force_request(&a.handle, a_client, call.clone(), pin).await;
    let TransactionLeaf::Channel(tx) = request.signed().transaction().leaf() else {
        panic!()
    };
    let rejected = onchain(network, 0, tx.operation().clone(), false);
    a.handle
        .submit_signature(Tag::ForceProgress, rejected.as_ref().clone(), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    conflict(a_client, 5, 2).await;
    open(&a.handle, 2).await;
    rejected_history(
        &a.handle,
        Tag::ForceProgress,
        &rejected,
        "force_progress_error",
    )
    .await;
    let request = force_request(&a.handle, a_client, call.clone(), pin).await;
    let forced = Arc::new(sign(&request, network, false));
    assert!(
        matches!(forced.transaction().leaf(),TransactionLeaf::Channel(tx) if matches!(tx.operation(),Operation::ForceProgress {payload,..} if if closing {payload.is_empty()} else {*payload == signed.encode()}))
    );
    a.handle
        .submit_signature(Tag::ForceProgress, forced.as_ref().clone(), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    signed_history(&a.handle, Tag::ForceProgress, &forced, true).await;
    let mut postponed = None;
    if closing {
        phase(&a.handle, Phase::Closing).await;
        assert_eq!(
            a_client.recv(deadline()).await.unwrap().message.info,
            Payload::Info("closing".into())
        );
    } else {
        open(&a.handle, 2).await;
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
        let _interrupted = signing(a_client, Tag::Update).await;
        let mut wrong = call.clone();
        let Update::CallContract { caller, .. } = &mut wrong else {
            panic!()
        };
        *caller = responder().public_key();
        let mut ticket = a
            .handle
            .force_progress(
                wrong,
                Default::default(),
                Block::Hash(Hash256::ZERO),
                deadline(),
            )
            .unwrap();
        assert!(matches!(
            ticket
                .wait(Instant::now() + Duration::from_millis(10))
                .await,
            Err(service::CommandError::Timeout)
        ));
        postponed = Some(ticket);
    }
    mine(handle, Kind::Micro).await;
    report(a_client, "consumed_forced_progress", &forced).await;
    report(b_client, "consumed_forced_progress", &forced).await;
    if let Some(mut ticket) = postponed {
        assert!(
            matches!(ticket.wait(deadline()).await, Err(service::CommandError::Round(e)) if matches!(e.as_ref(), ae_node::channels::update_session::Error::ForceProgress(e) if matches!(e.as_ref(), ae_node::channels::force_progress::Error::Prepare(ae_channels::force_progress::Error::ConflictingAccounts))))
        );
    }

    if closing {
        phase(&a.handle, Phase::Closing).await;
        phase(&b.handle, Phase::Closing).await;
    } else {
        open(&a.handle, 3).await;
        open(&b.handle, 3).await;
    }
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
    if closing {
        boxed_case(|| super::recovery::forced(handle, a.session, b.session)).await;
        return;
    }
    let a = start(handle, a);
    let b = start(handle, b);
    mine(handle, Kind::Key).await;
    let request = force_request(&a.handle, a_client, call, Hash256::ZERO).await;
    let second = Arc::new(sign(&request, network, false));
    assert!(
        matches!(second.transaction().leaf(),TransactionLeaf::Channel(tx) if matches!(tx.operation(),Operation::ForceProgress {payload,round,..} if payload.is_empty() && *round==4.into()))
    );
    a.handle
        .submit_signature(Tag::ForceProgress, second.as_ref().clone(), deadline())
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    mine(handle, Kind::Micro).await;
    report(a_client, "consumed_forced_progress", &second).await;
    report(b_client, "consumed_forced_progress", &second).await;
    open(&a.handle, 4).await;
    open(&b.handle, 4).await;
    // A subsequent ordinary co-signed update persists the new live ledger.
    cosign(
        network,
        &a.handle,
        &b.handle,
        a_client,
        b_client,
        transfer(),
        5,
    )
    .await;
    finish(a, b, 5).await;
}
async fn force_request(
    handle: &service::Handle,
    client: &mut Receiver,
    update: Update,
    pin: Hash256,
) -> Arc<ae_channels::signing::Request> {
    let reply = handle
        .force_progress(
            update,
            ae_node::channels::force_progress::Options {
                fee: Some(1_000_000_000_000_000u64.into()),
                ttl: ae_channels::unilateral::Ttl::Absolute(1.into()),
                ..Default::default()
            },
            Block::Hash(pin),
            deadline(),
        )
        .unwrap()
        .wait(deadline())
        .await
        .unwrap();
    let service::Reply::Prepared(prepared) = reply else {
        panic!("force preparation")
    };
    let request = signing(client, Tag::ForceProgress).await;
    assert_eq!(request.signed(), prepared.request.signed());
    assert_eq!(request.updates().len(), 1);
    request
}

pub(super) async fn phase(handle: &service::Handle, expected: Phase) {
    within(async {
        while handle.status().phase != expected {
            tokio::task::yield_now().await;
        }
    })
    .await;
}
