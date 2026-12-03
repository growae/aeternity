use super::*;
#[path = "funding/inputs.rs"]
mod inputs;
use ae_channels::{
    admission::Admission,
    codec,
    funding::{
        self,
        exchange::{Decode, Exchange, Phase, SignTag},
    },
    listener::{Intake, manager::Manager},
    noise::session::Budget,
    opening::{self, Preference, Setup, Strategy, Terms},
    routing::{Initiator, Router},
};
use ae_node::channels::execution::Error as ExecutionError;
use ae_node::channels::funding::{Error as FundingError, Event, Funding};

fn sign(
    transaction: &Transaction,
    network: &ae_protocol::NetworkProfile,
    both: bool,
) -> SignedTransaction<Transaction> {
    let mut bytes = network.signing_prefix(false);
    bytes.extend(transaction.encode());
    let mut signatures = vec![payer().sign(&bytes)];
    if both {
        signatures.push(responder().sign(&bytes));
    }
    SignedTransaction::new(transaction.clone(), signatures)
}

async fn chain_change(funding: &mut Funding, transaction: Hash256) {
    let Event::Chain(Notification::Change(change)) = funding.next(deadline()).await.unwrap() else {
        panic!("channel creation callback");
    };
    assert_eq!(change.transaction_hash(), transaction);
}

async fn own_locked(funding: &mut Funding, transaction: Hash256, channel: [u8; 32]) {
    let Event::OwnLocked {
        transaction: actual,
        channel: id,
    } = funding.next(deadline()).await.unwrap()
    else {
        panic!("local funding confirmation");
    };
    assert_eq!((actual, id), (transaction, channel));
    assert_eq!(funding.exchange().phase(), Phase::Signed);
}

#[tokio::test]
async fn funding_owns_real_admission_watcher_depth_and_postponed_peer_lock() {
    run(false, false, None).await;
}
#[tokio::test]
async fn rejected_funding_stays_unbroadcast_and_does_not_install_initiator_watch() {
    run(true, false, None).await;
}
#[tokio::test]
async fn funding_event_timeout_is_distinct_from_caller_deadline_and_cannot_restart() {
    run(false, true, None).await;
}
async fn run(reject: bool, expire: bool, input_case: Option<bool>) {
    let lab = Lab::new();
    lab.write("alloc.json", serde_json::to_vec(&json!({
        api::encode(ApiType::AccountPubkey,payer().public_key().as_ref()):1_000_000_000_000_000_000u64,
        api::encode(ApiType::AccountPubkey,responder().public_key().as_ref()):1_000_000_000_000_000_000u64
    })).unwrap());
    let prepared = prepare(lab.services("on_demand", json!({"dev_mode":true}), Default::default()));
    let db = prepared.configured().chain().database().clone();
    let network = prepared.configured().chain().settings().profile().clone();
    let genesis = prepared.configured().chain().identity().genesis;
    let running = prepared
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut handle = running.handle();
    ready(&mut handle).await;
    mine(&handle, Kind::Key).await;
    let pinned = db.view().unwrap().canonical_key(1).unwrap().unwrap();
    let mut setup = Setup {
        chain_hash: genesis.0,
        minimum_depth: Preference {
            strategy: Some(Strategy::TxFee),
            value: Some(10.into()),
        },
        terms: Terms {
            initiator: payer().public_key().0,
            responder: responder().public_key().0,
            initiator_amount: 1_000_000_000_000_000u64.into(),
            responder_amount: 2_000_000_000_000_000u64.into(),
            push_amount: 0.into(),
            channel_reserve: 10.into(),
            lock_period: 2.into(),
        },
    };
    if input_case == Some(true) {
        setup.terms.initiator = [201; 32];
    }
    let admission = Admission::new(4, 4);
    let router = Router::new(Default::default()).unwrap();
    let budget = Budget::new(8 << 20, 8 << 20).unwrap();
    let prologue = b"channel-cache-recovery".to_vec();
    let manager = Manager::new(
        router.clone(),
        budget.clone(),
        Intake::new(4).unwrap(),
        ae_channels::listener::Config {
            prologue: prologue.clone(),
            ..Default::default()
        },
        Default::default(),
    )
    .unwrap();
    let responder = opening::Responder::listen(
        "127.0.0.1:0".parse().unwrap(),
        Initiator::Exact(setup.terms.initiator),
        setup.clone(),
        &admission,
        &manager.handle(),
        &router,
        Default::default(),
    )
    .unwrap();
    let (initiator, responder) = tokio::join!(
        opening::connect(
            responder.local_addr(),
            [9; 32],
            setup,
            &admission,
            budget,
            opening::Config {
                prologue,
                ..Default::default()
            },
            deadline()
        ),
        responder.wait(
            |_| async {
                panic!("exact account");
            },
            deadline()
        )
    );
    let initiator = initiator.unwrap();
    let responder = responder.unwrap();
    if let Some(missing) = input_case {
        inputs::run(&handle, &initiator, missing).await;
        tokio::join!(initiator.shutdown(), responder.shutdown());
        manager.shutdown().await;
        assert!(running.shutdown().await.unwrap().status().joined);
        return;
    }
    // A responder's opening config has an empty prologue; its shared listener
    // owns the effective Noise setting that must survive cached recovery.
    assert_eq!(
        initiator.connection_options().noise,
        responder.connection_options().noise
    );
    let options = funding::Options {
        fee: Some(100_000_000_000_000u64.into()),
        ..Default::default()
    };
    let policy = funding::pin::Policy::default();
    use ae_node::channels::inputs::{Error as InputError, Limits as InputLimits};
    assert!(matches!(
        handle
            .prepare_channel_create(
                &initiator,
                &options,
                &policy,
                Default::default(),
                Instant::now()
            )
            .await,
        Err(InputError::Timeout)
    ));
    assert!(matches!(
        handle
            .prepare_channel_create(
                &responder,
                &options,
                &policy,
                Default::default(),
                deadline()
            )
            .await,
        Err(InputError::Create(funding::Error::WrongRole))
    ));
    let request = handle
        .prepare_channel_create(
            &initiator,
            &options,
            &policy,
            Default::default(),
            deadline(),
        )
        .await
        .unwrap();
    assert_eq!(request.transaction().transaction().view().nonce(), 1.into());
    assert_eq!(request.block_hash(), &pinned.0);
    let older = funding::pin::Policy {
        not_newer_than: 1.into(),
        ..Default::default()
    };
    let historic = handle
        .prepare_channel_create(&initiator, &options, &older, Default::default(), deadline())
        .await
        .unwrap();
    assert_eq!(historic.block_hash(), &genesis.0);
    assert_eq!(
        historic.transaction().transaction().encode(),
        request.transaction().transaction().encode()
    );
    let future = funding::pin::Policy {
        pick: (-5).into(),
        ..Default::default()
    };
    assert!(matches!(
        handle
            .prepare_channel_create(
                &initiator,
                &options,
                &future,
                Default::default(),
                deadline()
            )
            .await,
        Err(InputError::Read(
            ae_chain::channel::preparation::Error::MissingHeight(6)
        ))
    ));
    let mut limited = InputLimits::default();
    limited.reads.reads = 0;
    assert!(matches!(
        handle
            .prepare_channel_create(&initiator, &options, &policy, limited, deadline())
            .await,
        Err(InputError::Read(
            ae_chain::channel::preparation::Error::Repository(
                ae_chain::repository::Error::ResourceLimit
            )
        ))
    ));
    let zero = funding::Options {
        nonce: Some(1.into()),
        fee: Some(0.into()),
        ..Default::default()
    };
    assert!(matches!(
        handle
            .prepare_channel_create(&initiator, &zero, &policy, Default::default(), deadline())
            .await,
        Err(InputError::Create(funding::Error::TooLowFee))
    ));
    let mut explicit = options.clone();
    explicit.nonce = Some(2.into());
    let pending = handle
        .prepare_channel_create(
            &initiator,
            &explicit,
            &policy,
            Default::default(),
            deadline(),
        )
        .await
        .unwrap();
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
    pool.push(
        Arc::new(sign(pending.transaction().transaction(), &network, true)),
        ae_mempool::pool::Event::Created,
        false,
    )
    .unwrap()
    .await
    .unwrap();
    let automatic = handle
        .prepare_channel_create(
            &initiator,
            &options,
            &policy,
            Default::default(),
            deadline(),
        )
        .await
        .unwrap();
    assert_eq!(
        automatic.transaction().transaction().view().nonce(),
        3.into()
    );
    explicit.nonce = Some(1.into());
    let request = handle
        .prepare_channel_create(
            &initiator,
            &explicit,
            &policy,
            Default::default(),
            deadline(),
        )
        .await
        .unwrap();
    assert_eq!(request.transaction().transaction().view().nonce(), 1.into());
    let transaction = request.transaction().transaction().clone();
    let mut initiator = Exchange::initiator(initiator, request).unwrap();
    let mut responder = Exchange::responder(responder).unwrap();
    use ae_channels::{
        client::Kind as ClientKind,
        signing::{Action, Mode, Tag},
    };
    use ae_node::channels::client::{Payload, Session};
    let token = ae_channels::cache::Token::from_bytes([5; 32]);
    let (mut initiator_reports, mut initiator_client) =
        Session::new(Default::default(), Some(token.clone())).unwrap();
    let (mut responder_reports, mut responder_client) =
        Session::new(Default::default(), Some(token.clone())).unwrap();
    for (reports, client) in [
        (&mut initiator_reports, &mut initiator_client),
        (&mut responder_reports, &mut responder_client),
    ] {
        reports.up(token.clone(), None, deadline()).await.unwrap();
        let up = client.recv(deadline()).await.unwrap();
        assert!(matches!(up.message.info, Payload::FsmUp(_)));
        assert!(up.message.channel.is_none());
    }
    assert_eq!(
        initiator_reports
            .request_funding_signature(&handle, &initiator, Mode::Defer, deadline())
            .await
            .unwrap(),
        Action::Deliver
    );
    assert!(matches!(
        initiator_client
            .recv(Instant::now() + Duration::from_millis(5))
            .await,
        Err(ae_node::channels::client::Error::Timeout)
    ));
    assert!(
        initiator_reports
            .deliver_signature_request(deadline())
            .await
            .unwrap()
    );
    let message = initiator_client.recv(deadline()).await.unwrap();
    let Payload::Sign(request) = &message.message.info else {
        panic!("create signing request")
    };
    assert_eq!(message.message.kind, ClientKind::Sign);
    assert!(message.message.fsm_id.is_none());
    assert_eq!(request.tag, Tag::Create);
    assert_eq!(
        request.signed().as_ref(),
        initiator.sign_request().unwrap().1.signed()
    );
    assert_eq!(
        request.updates(),
        initiator.sign_request().unwrap().1.updates()
    );
    assert_eq!(
        request.block_hash(),
        initiator.sign_request().unwrap().1.block_hash()
    );
    assert!(
        initiator_reports
            .accept_funding_signature(
                &handle,
                &mut initiator,
                SignTag::Create,
                SignedTransaction::new(transaction.clone(), vec![]),
                Default::default(),
                deadline()
            )
            .await
            .is_err()
    );
    assert!(initiator_reports.signing_request().is_some());
    let signed_presence = Arc::new(sign(&transaction, &network, false));
    assert!(
        handle
            .channel_signature_present(
                genesis.0,
                payer().public_key(),
                signed_presence.clone(),
                deadline()
            )
            .await
            .unwrap()
    );
    assert!(
        !handle
            .channel_signature_present(
                genesis.0,
                self::responder().public_key(),
                signed_presence.clone(),
                deadline()
            )
            .await
            .unwrap()
    );
    assert!(matches!(
        handle
            .channel_signature_present(
                [99; 32],
                payer().public_key(),
                signed_presence.clone(),
                deadline()
            )
            .await,
        Err(ae_node::channels::signing::Error::Genesis)
    ));
    assert!(matches!(
        handle
            .channel_signature_present(
                genesis.0,
                payer().public_key(),
                signed_presence.clone(),
                Instant::now()
            )
            .await,
        Err(ae_node::channels::signing::Error::Timeout)
    ));
    use ae_channels::funding::exchange::AsyncError;
    use ae_execution::channels::authentication::CreateSigners;
    use ae_node::channels::authentication::{Error as AuthError, Limits as AuthLimits};
    assert!(matches!(
        handle
            .submit_channel_signature(
                &mut initiator,
                SignTag::Create,
                sign(&transaction, &network, false),
                Default::default(),
                Instant::now()
            )
            .await,
        Err(AsyncError::Authentication(AuthError::Timeout))
    ));
    let mut limits = AuthLimits::default();
    limits.execution.reads.reads = 0;
    assert!(matches!(
        handle
            .submit_channel_signature(
                &mut initiator,
                SignTag::Create,
                sign(&transaction, &network, false),
                limits,
                deadline()
            )
            .await,
        Err(AsyncError::Authentication(AuthError::Verification(_)))
    ));
    assert_eq!(initiator.phase(), Phase::AwaitingSignature(SignTag::Create));
    assert!(
        handle
            .submit_channel_signature(
                &mut initiator,
                SignTag::Create,
                SignedTransaction::new(transaction.clone(), vec![]),
                Default::default(),
                deadline()
            )
            .await
            .is_err()
    );
    assert_eq!(initiator.phase(), Phase::AwaitingSignature(SignTag::Create));
    let verified = handle
        .verify_channel_create(
            initiator.opening(),
            Arc::new(sign(&transaction, &network, false)),
            CreateSigners::Initiator,
            Default::default(),
            deadline(),
        )
        .await
        .unwrap();
    assert_eq!(verified.top, pinned);
    // Admission pressure is awaited without capturing a DB snapshot. Dropping
    // this future leaves no peer message or signature-phase mutation.
    let importer = handle.importer().unwrap();
    let held = importer.service_work_wait(128 << 20).await.unwrap();
    assert!(
        tokio::time::timeout(
            Duration::from_millis(10),
            handle.submit_channel_signature(
                &mut initiator,
                SignTag::Create,
                sign(&transaction, &network, false),
                Default::default(),
                deadline()
            )
        )
        .await
        .is_err()
    );
    assert_eq!(initiator.phase(), Phase::AwaitingSignature(SignTag::Create));
    assert!(
        tokio::time::timeout(Duration::from_millis(10), responder.receive())
            .await
            .is_err()
    );
    assert!(
        tokio::time::timeout(
            Duration::from_millis(10),
            handle.channel_signature_present(
                genesis.0,
                payer().public_key(),
                signed_presence.clone(),
                deadline()
            )
        )
        .await
        .is_err()
    );
    drop(held);
    initiator_reports
        .accept_funding_signature(
            &handle,
            &mut initiator,
            SignTag::Create,
            sign(&transaction, &network, false),
            Default::default(),
            deadline(),
        )
        .await
        .unwrap();
    assert!(initiator_reports.signing_request().is_none());
    let created = responder.receive().await.unwrap();
    let codec::Message::FundingCreated(created) = created.message().unwrap() else {
        panic!("funding_created");
    };
    use ae_chain::channel::{authentication::Error as ChainAuthError, pin::Error as PinError};
    let mut invalid_pin = created.clone();
    invalid_pin.block_hash = &[99; 32];
    assert!(matches!(
        handle
            .receive_channel_funding_created(
                &mut responder,
                &invalid_pin,
                &policy,
                Decode::default(),
                Default::default(),
                deadline()
            )
            .await,
        Err(AsyncError::Validation(AuthError::Verification(
            ChainAuthError::Pin(PinError::UnknownHash)
        )))
    ));
    let unsigned = SignedTransaction::new(transaction.clone(), vec![]).encode();
    let unauthenticated = codec::Created {
        tx: &unsigned,
        ..invalid_pin.clone()
    };
    assert!(matches!(
        handle
            .receive_channel_funding_created(
                &mut responder,
                &unauthenticated,
                &policy,
                Decode::default(),
                Default::default(),
                deadline()
            )
            .await,
        Err(AsyncError::Validation(AuthError::Verification(
            ChainAuthError::Rejected(_)
        )))
    ));
    invalid_pin.block_hash = &[1];
    assert!(matches!(
        handle
            .receive_channel_funding_created(
                &mut responder,
                &invalid_pin,
                &policy,
                Decode::default(),
                Default::default(),
                deadline()
            )
            .await,
        Err(AsyncError::Validation(AuthError::Verification(
            ChainAuthError::Pin(PinError::MalformedHash)
        )))
    ));
    assert_eq!(responder.phase(), Phase::AwaitingCreated);
    assert!(responder.pending().is_none() && responder.channel().is_none());
    let held = importer.service_work_wait(128 << 20).await.unwrap();
    assert!(
        tokio::time::timeout(
            Duration::from_millis(10),
            handle.receive_channel_funding_created(
                &mut responder,
                &created,
                &policy,
                Decode::default(),
                Default::default(),
                deadline()
            )
        )
        .await
        .is_err()
    );
    assert_eq!(responder.phase(), Phase::AwaitingCreated);
    assert!(responder.pending().is_none());
    drop(held);
    handle
        .receive_channel_funding_created(
            &mut responder,
            &created,
            &policy,
            Decode::default(),
            Default::default(),
            deadline(),
        )
        .await
        .unwrap();
    assert_eq!(
        responder_reports
            .request_funding_signature(&handle, &responder, Mode::Send, deadline())
            .await
            .unwrap(),
        Action::Deliver
    );
    let message = responder_client.recv(deadline()).await.unwrap();
    let Payload::Sign(request) = &message.message.info else {
        panic!("responder signing request")
    };
    assert_eq!(message.message.kind, ClientKind::Sign);
    assert_eq!(request.tag, Tag::FundingCreated);
    assert_eq!(
        request.signed().as_ref(),
        responder.sign_request().unwrap().1.signed()
    );
    assert_eq!(
        request.updates(),
        responder.sign_request().unwrap().1.updates()
    );
    assert_eq!(
        request.block_hash(),
        responder.sign_request().unwrap().1.block_hash()
    );
    responder_reports
        .accept_funding_signature(
            &handle,
            &mut responder,
            SignTag::FundingCreated,
            sign(&transaction, &network, true),
            Default::default(),
            deadline(),
        )
        .await
        .unwrap();
    assert!(responder_reports.signing_request().is_none());
    let signed = sign(&transaction, &network, true);
    let hash = signed.hash();
    let channel = initiator.channel().unwrap();
    assert_eq!(handle.channel_watch_count(), 0);
    let mut responder = handle.fund_channel(responder).unwrap();
    responder.advance(deadline()).await.unwrap();
    assert_eq!(responder.minimum_depth(), Some(&4.into()));
    assert!(responder.submission().is_none());
    assert_eq!(handle.channel_watch_count(), 1);
    let ack = initiator.receive().await.unwrap();
    let codec::Message::FundingSigned(ack) = ack.message().unwrap() else {
        panic!("funding_signed");
    };
    handle
        .receive_channel_funding_signed(
            &mut initiator,
            &ack,
            Decode::default(),
            Default::default(),
            deadline(),
        )
        .await
        .unwrap();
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
    pool.set_minimum_miner_gas_price(if reject {
        1_000_000_000_000_000_000u64.into()
    } else {
        1_000_000u64.into()
    })
    .unwrap()
    .await
    .unwrap();
    let policy = ae_channels::timers::Policy::normalize(if expire {
        [(
            "awaiting_locked".into(),
            ae_channels::timers::Value::Milliseconds(0.into()),
        )]
        .into_iter()
        .collect()
    } else {
        Default::default()
    })
    .unwrap();
    let mut initiator = handle
        .fund_channel_with_timeouts(initiator, policy)
        .unwrap();
    assert!(matches!(
        initiator.advance(Instant::now()).await,
        Err(FundingError::Timeout)
    ));
    assert_eq!(initiator.exchange().phase(), Phase::AwaitingBroadcast);
    if reject {
        let first = initiator.advance(deadline()).await.unwrap_err();
        let FundingError::Pool(first) = first else {
            panic!("real pool rejection");
        };
        assert!(
            matches!(initiator.advance(deadline()).await, Err(FundingError::Pool(second)) if first == second)
        );
        assert_eq!(initiator.exchange().phase(), Phase::AwaitingBroadcast);
        assert!(initiator.submission().is_none());
        assert_eq!(handle.channel_watch_count(), 1);
        assert!(db.view().unwrap().location(hash).unwrap().is_none());
        tokio::join!(initiator.shutdown(), responder.shutdown());
        manager.shutdown().await;
        assert_eq!(admission.admitted().unwrap(), 0);
        assert_eq!(handle.channel_watch_count(), 0);
        handle.request_shutdown();
        let stopped = running.wait().await.unwrap().status();
        assert!(stopped.joined && stopped.failure.is_none(), "{stopped:?}");
        return;
    }
    // Poll the real backend once and drop the future. Whether the worker has
    // completed or is pending, the retained ticket prevents a second enqueue.
    {
        let mut advance = Box::pin(initiator.advance(deadline()));
        std::future::poll_fn(|cx| {
            if let std::task::Poll::Ready(result) = advance.as_mut().poll(cx) {
                result.unwrap();
            }
            std::task::Poll::Ready(())
        })
        .await;
    }
    initiator.advance(deadline()).await.unwrap();
    let revision = initiator.submission().unwrap().revision;
    initiator.advance(deadline()).await.unwrap();
    assert_eq!(initiator.submission().unwrap().revision, revision);
    assert_eq!(initiator.minimum_depth(), Some(&7.into()));
    assert_eq!(handle.channel_watch_count(), 2);
    if expire {
        assert!(initiator.event_deadline().unwrap() <= Instant::now());
        for _ in 0..2 {
            assert!(matches!(initiator.next(deadline()).await,
                Err(FundingError::EventTimeout { state }) if state == "awaiting_locked"));
        }
        assert!(matches!(initiator.advance(deadline()).await,
            Err(FundingError::EventTimeout { state }) if state == "awaiting_locked"));
        assert_eq!(initiator.submission().unwrap().revision, revision);
        assert_eq!(initiator.exchange().phase(), Phase::AwaitingLocked);
        tokio::join!(initiator.shutdown(), responder.shutdown());
        manager.shutdown().await;
        assert_eq!(admission.admitted().unwrap(), 0);
        assert_eq!(handle.channel_watch_count(), 0);
        handle.request_shutdown();
        let stopped = running.wait().await.unwrap().status();
        assert!(stopped.joined && stopped.failure.is_none(), "{stopped:?}");
        return;
    }
    mine(&handle, Kind::Micro).await;
    chain_change(&mut initiator, hash).await;
    chain_change(&mut responder, hash).await;
    assert!(db.view().unwrap().location(hash).unwrap().is_some());
    for _ in 0..4 {
        mine(&handle, Kind::Key).await;
    }
    own_locked(&mut responder, hash, channel).await;
    assert!(matches!(
        initiator
            .next(Instant::now() + Duration::from_millis(30))
            .await,
        Err(FundingError::Watcher(Error::Timeout))
    ));
    assert_eq!(initiator.exchange().phase(), Phase::AwaitingLocked);
    let retained_deadline = initiator.event_deadline();
    assert!(retained_deadline.unwrap() > Instant::now());
    assert!(matches!(
        initiator
            .next(Instant::now() + Duration::from_millis(5))
            .await,
        Err(FundingError::Watcher(Error::Timeout))
    ));
    assert_eq!(initiator.event_deadline(), retained_deadline);
    assert!(
        initiator
            .exchange()
            .opening()
            .negotiation()
            .ledger()
            .latest_signed()
            .is_err()
    );
    for _ in 0..3 {
        mine(&handle, Kind::Key).await;
    }
    own_locked(&mut initiator, hash, channel).await;
    for (funding, reports, client) in [
        (
            &mut initiator,
            &mut initiator_reports,
            &mut initiator_client,
        ),
        (
            &mut responder,
            &mut responder_reports,
            &mut responder_client,
        ),
    ] {
        let Event::Peer(frame) = funding.next(deadline()).await.unwrap() else {
            panic!("peer funding_locked");
        };
        let codec::Message::FundingLocked {
            temporary_channel_id,
            channel_id,
        } = frame.message().unwrap()
        else {
            panic!("funding_locked");
        };
        let before = funding.exchange().opening().negotiation().ledger_snapshot();
        assert!(matches!(
            handle
                .receive_channel_funding_locked(
                    funding.exchange_mut(),
                    &[255; 32],
                    channel_id,
                    Default::default(),
                    Instant::now()
                )
                .await,
            Err(AsyncError::Protocol(
                ae_channels::funding::exchange::Failure::TemporaryId
            ))
        ));
        assert!(matches!(
            handle
                .receive_channel_funding_locked(
                    funding.exchange_mut(),
                    temporary_channel_id,
                    channel_id,
                    Default::default(),
                    Instant::now()
                )
                .await,
            Err(AsyncError::Execution(ExecutionError::Timeout))
        ));
        let mut limited = ae_node::channels::execution::Limits::default();
        limited.state.max_input_bytes = 0;
        assert!(matches!(
            handle
                .receive_channel_funding_locked(
                    funding.exchange_mut(),
                    temporary_channel_id,
                    channel_id,
                    limited,
                    deadline()
                )
                .await,
            Err(AsyncError::Execution(ExecutionError::Execution(_)))
        ));
        let held = importer.service_work_wait(128 << 20).await.unwrap();
        assert!(
            tokio::time::timeout(
                Duration::from_millis(10),
                handle.receive_channel_funding_locked(
                    funding.exchange_mut(),
                    temporary_channel_id,
                    channel_id,
                    Default::default(),
                    deadline()
                )
            )
            .await
            .is_err()
        );
        assert_eq!(funding.exchange().phase(), Phase::Signed);
        assert!(std::sync::Arc::ptr_eq(
            &before,
            &funding.exchange().opening().negotiation().ledger_snapshot()
        ));
        drop(held);
        use ae_node::channels::{cache, funding::CompletionError};
        assert!(matches!(
            funding
                .complete_locked(
                    temporary_channel_id,
                    channel_id,
                    cache::Token::from_bytes([5; 32]),
                    cache::Options::from([("oversize".into(), vec![0; 65536])]),
                    Default::default(),
                    deadline(),
                )
                .await,
            Err(AsyncError::Execution(CompletionError::Cache(
                cache::Error::Capacity
            )))
        ));
        assert_eq!(funding.exchange().phase(), Phase::Signed);
        assert!(funding.cache().is_none());
        assert!(std::sync::Arc::ptr_eq(
            &before,
            &funding.exchange().opening().negotiation().ledger_snapshot()
        ));
        reports
            .complete_funding(
                funding,
                temporary_channel_id,
                channel_id,
                cache::Options::new(),
                Default::default(),
                deadline(),
            )
            .await
            .unwrap();
        let open = client.recv(deadline()).await.unwrap();
        assert_eq!(open.message.info, Payload::Info("open".into()));
        assert_eq!(open.message.channel, Some(channel_id.try_into().unwrap()));
        assert!(open.message.fsm_id.is_none());
        let update = client.recv(deadline()).await.unwrap();
        let Payload::Signed(raw) = &update.message.info else {
            panic!("signed update")
        };
        assert_eq!(
            raw.as_ref(),
            funding
                .exchange()
                .opening()
                .negotiation()
                .ledger()
                .latest_signed()
                .unwrap()
                .1
                .encode()
        );
        reports
            .complete_funding(
                funding,
                temporary_channel_id,
                channel_id,
                cache::Options::new(),
                Default::default(),
                deadline(),
            )
            .await
            .unwrap();
        assert!(matches!(
            client.recv(Instant::now() + Duration::from_millis(5)).await,
            Err(ae_node::channels::client::Error::Timeout)
        ));
        let saved_options = funding
            .cache()
            .unwrap()
            .fetch(deadline())
            .await
            .unwrap()
            .options;
        assert_eq!(saved_options["last_channel_change"], vec![0]);
        assert_eq!(
            ae_channels::client::Policy::from_cache(
                &saved_options,
                funding.exchange().opening().role()
            )
            .unwrap(),
            *reports.policy()
        );
        let cached = funding.cache().unwrap().fetch(deadline()).await.unwrap();
        assert_eq!(
            ae_channels::timers::Policy::from_cache(&cached.options).unwrap(),
            ae_channels::timers::Policy::default()
        );
        let restored_options = ae_channels::options::Cached::from_cache(&cached.options).unwrap();
        assert_eq!(restored_options.role, funding.exchange().opening().role());
        assert_eq!(
            restored_options.connection,
            *funding.exchange().opening().connection_options()
        );
        assert_eq!(
            restored_options.lock_period,
            funding
                .exchange()
                .opening()
                .negotiation()
                .parameters()
                .lock_period
        );
        assert!(!cached.options.contains_key("minimum_depth_strategy"));
        assert!(std::sync::Arc::ptr_eq(
            &cached.state,
            &funding.exchange().opening().negotiation().ledger_snapshot()
        ));
        assert_eq!(funding.exchange().phase(), Phase::Open);
        let (round, latest) = funding
            .exchange()
            .opening()
            .negotiation()
            .ledger()
            .latest_signed()
            .unwrap();
        assert_eq!((round, latest.hash()), (1.into(), hash));
    }
    assert_eq!(
        initiator.exchange().opening().negotiation().ledger().hash(),
        responder.exchange().opening().negotiation().ledger().hash()
    );
    tokio::join!(initiator.shutdown(), responder.shutdown());
    manager.shutdown().await;
    assert_eq!(admission.admitted().unwrap(), 0);
    assert_eq!(handle.channel_watch_count(), 0);
    use ae_node::channels::{cache, client, restore};
    let mut recovered = vec![];
    for (index, (account, role)) in [
        (payer().public_key(), ae_channels::noise::Role::Initiator),
        (
            self::responder().public_key(),
            ae_channels::noise::Role::Responder,
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let id = cache::Id { channel, account };
        assert!(matches!(
            handle
                .restore_channel_session(id, cache::Token::from_bytes([99; 32]), deadline())
                .await,
            Err(restore::Error::Cache(_))
        ));
        let (mut restored, mut receiver) = handle
            .restore_channel_session(id, cache::Token::from_bytes([5; 32]), deadline())
            .await
            .unwrap();
        assert_eq!(restored.options.account().unwrap(), account);
        assert_eq!(restored.handler.role, role);
        assert_eq!(restored.state.latest_signed().unwrap().1.hash(), hash);
        assert_eq!(
            restored.options.restored_depth().unwrap().strategy,
            Strategy::TxFee
        );
        assert!(matches!(
            receiver
                .recv(Instant::now() + Duration::from_millis(5))
                .await,
            Err(client::Error::Timeout)
        ));
        let token = cache::Token::from_bytes([20 + index as u8; 32]);
        restored
            .reports
            .up(token.clone(), Some(&restored.owner), deadline())
            .await
            .unwrap();
        let message = receiver.recv(deadline()).await.unwrap();
        let client::Payload::FsmUp(actual) = &message.message.info else {
            panic!("restored FSM token");
        };
        assert!(actual.matches(&token));
        assert_eq!(message.message.channel, Some(channel));
        assert!(
            restored
                .owner
                .authenticate(token.clone(), deadline())
                .await
                .unwrap()
        );
        assert!(
            !restored
                .owner
                .authenticate(cache::Token::from_bytes([5; 32]), deadline())
                .await
                .unwrap()
        );
        restored
            .reports
            .report_update(&restored.owner, deadline())
            .await
            .unwrap();
        let message = receiver.recv(deadline()).await.unwrap();
        let client::Payload::Signed(actual) = &message.message.info else {
            panic!("restored signed state");
        };
        assert_eq!(
            actual.as_ref(),
            restored.state.latest_signed().unwrap().1.encode()
        );
        recovered.push((restored, receiver, token));
    }
    let revision = db.view().unwrap().status().revision;
    handle.request_shutdown();
    let stopped = running.wait().await.unwrap().status();
    assert!(stopped.joined && stopped.failure.is_none(), "{stopped:?}");
    assert!(
        handle
            .channel_signature_present(genesis.0, payer().public_key(), signed_presence, deadline())
            .await
            .is_err()
    );
    for (restored, _, _) in &mut recovered {
        assert!(restored.owner.fetch(deadline()).await.is_err());
        assert!(matches!(
            restored
                .reports
                .report(
                    "info",
                    client::Payload::Info("retired".into()),
                    None,
                    deadline()
                )
                .await,
            Err(client::Error::Cache(_))
        ));
    }
    let writer = ae_storage::channel_cache::Writer::start(db.clone(), Default::default()).unwrap();
    let mut disk = ae_channels::cache::Cache::new(writer, Default::default());
    for (restored, _, token) in recovered {
        let saved = disk.reestablish(restored.owner.id(), token).unwrap();
        assert_eq!(
            ae_channels::options::Cached::from_cache(&saved.options).unwrap(),
            restored.options
        );
        assert_eq!(saved.state.latest_signed().unwrap().1.hash(), hash);
    }
    assert_eq!(db.view().unwrap().status().revision, revision);
}
