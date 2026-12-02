use super::*;
use ae_channels::{
    admission::Admission,
    codec,
    funding::{
        self,
        exchange::{Block, Decode, Exchange, Phase, PinPolicy, SignTag, Verification},
    },
    listener::{Intake, manager::Manager},
    noise::session::Budget,
    opening::{self, Preference, Setup, Strategy, Terms},
    routing::{Initiator, Router},
};
use ae_execution::{channels::state::Execution, transactions};
use ae_node::channels::funding::{Error as FundingError, Event, Funding};
use ae_protocol::Protocol;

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
    run(false).await;
}
#[tokio::test]
async fn rejected_funding_stays_unbroadcast_and_does_not_install_initiator_watch() {
    run(true).await;
}
async fn run(reject: bool) {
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
    let view = db.view().unwrap();
    let trees = view.trees(pinned, Default::default()).unwrap();
    let encoded = trees.serialize_to_binary(Default::default()).unwrap();
    let memory: Trees = Trees::deserialize_from_binary(
        &encoded,
        Default::default(),
        Default::default(),
        Default::default(),
    )
    .unwrap();
    let context = ae_execution::Context::transaction(1, Protocol::Iris);
    let config = transactions::Config::primitives(&network);
    let verification = Verification {
        trees: &trees,
        current: &context,
        config: &config,
    };
    let setup = Setup {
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
    let admission = Admission::new(4, 4);
    let router = Router::new(Default::default()).unwrap();
    let budget = Budget::new(8 << 20, 8 << 20).unwrap();
    let manager = Manager::new(
        router.clone(),
        budget.clone(),
        Intake::new(4).unwrap(),
        Default::default(),
        Default::default(),
    )
    .unwrap();
    let responder = opening::Responder::listen(
        "127.0.0.1:0".parse().unwrap(),
        Initiator::Exact(payer().public_key().0),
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
            Default::default(),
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
    let request = initiator
        .create_request(
            &funding::Options {
                fee: Some(100_000_000_000_000u64.into()),
                ..Default::default()
            },
            &funding::Context {
                current_height: 1.into(),
                current_protocol: Protocol::Iris,
                pinned_height: 1.into(),
                pinned_protocol: Protocol::Iris,
                block_hash: pinned.0,
                minimum_miner_gas_price: 1_000_000_000u64.into(),
            },
            |_| Ok(funding::NextNonce::Basic(1.into())),
            Default::default(),
        )
        .unwrap();
    let transaction = request.transaction().transaction().clone();
    let mut initiator = Exchange::initiator(initiator, request).unwrap();
    let mut responder = Exchange::responder(responder.unwrap()).unwrap();
    initiator
        .submit_signature(
            SignTag::Create,
            sign(&transaction, &network, false),
            &verification,
            deadline(),
        )
        .unwrap();
    let created = responder.receive().await.unwrap();
    let codec::Message::FundingCreated(created) = created.message().unwrap() else {
        panic!("funding_created");
    };
    responder
        .receive_created(
            &created,
            &verification,
            &PinPolicy {
                current_height: 1.into(),
                not_newer_than: 0.into(),
                not_older_than: 10.into(),
            },
            |hash| {
                assert_eq!(hash, &pinned.0);
                Some(Block {
                    height: 1.into(),
                    in_main_chain: true,
                })
            },
            Decode::default(),
        )
        .unwrap();
    responder
        .submit_signature(
            SignTag::FundingCreated,
            sign(&transaction, &network, true),
            &verification,
            deadline(),
        )
        .unwrap();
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
    initiator
        .receive_signed(&ack, &verification, Decode::default())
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
    let mut initiator = handle.fund_channel(initiator).unwrap();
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
    let execution = Execution {
        onchain: &memory,
        context: &context,
        reserve: &10.into(),
        config: &config,
    };
    for funding in [&mut initiator, &mut responder] {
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
        funding
            .exchange_mut()
            .receive_locked(temporary_channel_id, channel_id, &execution)
            .unwrap();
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
    handle.request_shutdown();
    assert!(matches!(
        initiator.next(deadline()).await,
        Err(FundingError::Node(_)) | Err(FundingError::Watcher(_))
    ));
    tokio::join!(initiator.shutdown(), responder.shutdown());
    manager.shutdown().await;
    assert_eq!(admission.admitted().unwrap(), 0);
    assert_eq!(handle.channel_watch_count(), 0);
    let stopped = running.wait().await.unwrap().status();
    assert!(stopped.joined && stopped.failure.is_none(), "{stopped:?}");
}
