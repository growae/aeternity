use super::*;
use ae_execution::channels::state::{Initial, ProofKey, State};
use ae_node::channels::watcher::Request;

fn allocate(lab: &Lab) {
    lab.write("alloc.json",serde_json::to_vec(&json!({
        api::encode(ApiType::AccountPubkey,payer().public_key().as_ref()):1_000_000_000_000_000_000u64,
        api::encode(ApiType::AccountPubkey,responder().public_key().as_ref()):1_000_000_000_000_000_000u64
    })).unwrap());
}
fn create(
    open: &configured::Open,
    nonce: u64,
    state_hash: [u8; 32],
) -> Arc<SignedTransaction<Transaction>> {
    signed(
        open,
        nonce,
        Operation::Create {
            initiator: payer().public_key(),
            initiator_amount: 1_000_000_000_000_000u64.into(),
            responder: responder().public_key(),
            responder_amount: 2_000_000_000_000_000u64.into(),
            reserve: 10.into(),
            lock_period: 2.into(),
            delegates: CreateDelegates::Separate {
                initiator: vec![],
                responder: vec![],
            },
            state_hash,
        },
    )
}
async fn minimum(client: &mut Client, channel: [u8; 32], transaction: Option<Hash256>, tag: &str) {
    let Notification::MinimumDepth {
        channel: actual,
        transaction: got,
        tag: name,
    } = client.recv(deadline()).await.unwrap()
    else {
        panic!("minimum-depth callback")
    };
    assert_eq!(actual, channel);
    assert_eq!(got, transaction);
    assert_eq!(name, tag);
}

#[tokio::test]
async fn watcher_waits_for_shared_read_capacity_without_losing_committed_events() {
    let lab = Lab::new();
    allocate(&lab);
    let prepared = prepare(lab.services("on_demand", json!({"dev_mode":true}), Default::default()));
    let db = prepared.configured().chain().database().clone();
    let create = create(prepared.configured(), 1, [8; 32]);
    let channel = channel_id(
        payer().public_key(),
        Nonce::Number(&1.into()),
        responder().public_key(),
    )
    .0;
    let running = prepared
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    mine(&h, Kind::Key).await;
    admit(&h, create.clone()).await;
    mine(&h, Kind::Micro).await;
    let created = db.view().unwrap().location(create.hash()).unwrap().unwrap();
    mine(&h, Kind::Key).await;
    let mut client = h.watch_channels(deadline()).await.unwrap();
    client
        .register_requests(
            channel,
            vec![Request::Transaction {
                transaction: create.hash(),
                minimum_depth: 0.into(),
                tag: "funding".into(),
            }],
            deadline(),
        )
        .await
        .unwrap();
    let importer = h.importer().unwrap();
    // Exhaust the configured executor's byte budget without starting a job.
    // Rollback commits directly to the database, independently of that pool.
    let held = importer.service_work_wait(128 << 20).await.unwrap();
    db.rollback(
        ae_chain::repository::rollback::Target::Micro(created),
        Default::default(),
    )
    .unwrap();
    assert!(matches!(
        client
            .barrier(Instant::now() + Duration::from_millis(20))
            .await,
        Err(Error::Timeout)
    ));
    assert!(matches!(
        client
            .recv(Instant::now() + Duration::from_millis(20))
            .await,
        Err(Error::Timeout)
    ));
    // Cancelling a separate waiter must release its reserved queue position.
    assert!(
        tokio::time::timeout(Duration::from_millis(10), importer.service_work_wait(1))
            .await
            .is_err()
    );
    drop(held);
    client.barrier(deadline()).await.unwrap();
    mine(&h, Kind::Key).await;
    minimum(&mut client, channel, Some(create.hash()), "funding").await;
    let exit = running.shutdown().await.unwrap();
    assert!(exit.status().joined);
    assert_eq!(h.channel_watch_count(), 0);
}

#[tokio::test]
async fn combined_funding_close_unlock_and_replacement_follow_native_deadlines() {
    let lab = Lab::new();
    allocate(&lab);
    let prepared = prepare(lab.services("on_demand", json!({"dev_mode":true}), Default::default()));
    let db = prepared.configured().chain().database().clone();
    let initiator = payer().public_key();
    let responder = responder().public_key();
    let channel = channel_id(initiator, Nonce::Number(&1.into()), responder).0;
    let state = State::new(&Initial {
        initiator,
        responder,
        initiator_amount: 1_000_000_000_000_000u64.into(),
        responder_amount: 2_000_000_000_000_000u64.into(),
        push_amount: 0.into(),
    })
    .unwrap();
    let create = create(prepared.configured(), 1, state.hash().0);
    let solo = ChannelTransaction::new(
        Operation::CloseSolo {
            channel,
            from: initiator,
            payload: vec![],
            proof: state
                .proof(
                    &[ProofKey::Account(initiator), ProofKey::Account(responder)],
                    Default::default(),
                )
                .unwrap(),
        },
        2.into(),
        100_000_000_000_000u64.into(),
        0.into(),
        Default::default(),
    )
    .unwrap();
    let mut message = prepared
        .configured()
        .chain()
        .settings()
        .profile()
        .signing_prefix(false);
    message.extend(solo.encode());
    let solo = Arc::new(SignedTransaction::new(
        Transaction::new(TransactionLeaf::Channel(Box::new(solo))),
        vec![payer().sign(&message)],
    ));
    let running = prepared
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    let capacity = h.importer().unwrap().available();
    let mut client = h.watch_channels(deadline()).await.unwrap();
    client
        .register_requests(
            channel,
            vec![
                Request::Watch,
                Request::Transaction {
                    transaction: create.hash(),
                    minimum_depth: 1.into(),
                    tag: "funding".into(),
                },
            ],
            deadline(),
        )
        .await
        .unwrap();
    silence(&mut client).await;
    mine(&h, Kind::Key).await;
    admit(&h, create.clone()).await;
    mine(&h, Kind::Micro).await;
    changed(&mut client, create.hash(), 1).await;
    let created = db.view().unwrap().location(create.hash()).unwrap().unwrap();
    silence(&mut client).await;
    mine(&h, Kind::Key).await;
    minimum(&mut client, channel, Some(create.hash()), "funding").await;
    client
        .request(
            channel,
            Request::Close {
                minimum_depth: 2.into(),
            },
            deadline(),
        )
        .await
        .unwrap();
    mine(&h, Kind::Key).await; // Active close request becomes unscheduled.
    silence(&mut client).await;
    client
        .request(channel, Request::Unlock, deadline())
        .await
        .unwrap();
    admit(&h, solo.clone()).await;
    mine(&h, Kind::Micro).await;
    let Notification::Change(change) = client.recv(deadline()).await.unwrap() else {
        panic!("closing callback")
    };
    assert_eq!(change.kind, ae_chain::channel::report::ChangeKind::Closing);
    assert_eq!(change.transaction_hash(), solo.hash());
    assert_eq!(change.channel.locked_until, 5.into());
    mine(&h, Kind::Key).await;
    mine(&h, Kind::Key).await;
    silence(&mut client).await; // Equality with locked_until does not unlock.
    mine(&h, Kind::Key).await;
    let Notification::Unlocked(unlocked) = client.recv(deadline()).await.unwrap() else {
        panic!("unlocked callback")
    };
    assert_eq!(unlocked.channel_id, channel);
    assert_eq!(unlocked.block, db.view().unwrap().status().tip.unwrap());
    assert_eq!(unlocked.status.channel.locked_until, 5.into());
    assert!(unlocked.status.changed);
    assert_eq!(
        unlocked.status.latest.unwrap().transaction.hash(),
        solo.hash()
    );
    silence(&mut client).await;
    // Fork-to-audit preserves the close request's cached height/deadline even
    // though the channel is restored to its active creation state.
    db.rollback(
        ae_chain::repository::rollback::Target::Micro(created),
        Default::default(),
    )
    .unwrap();
    changed(&mut client, create.hash(), 1).await;
    for _ in 0..5 {
        mine(&h, Kind::Key).await;
    }
    silence(&mut client).await;
    mine(&h, Kind::Key).await;
    minimum(&mut client, channel, None, "close").await;
    let observed = h
        .channel_closing_observation(channel, Default::default(), deadline())
        .await
        .unwrap();
    assert_eq!(
        observed.status(),
        ae_chain::channel::closing::Status::Active
    );
    // Replacing an already scheduled hash leaves the native old height row.
    // At height 9 both rows select the replacement snapshot and callback twice.
    client
        .request(
            channel,
            Request::Transaction {
                transaction: create.hash(),
                minimum_depth: 8.into(),
                tag: "old".into(),
            },
            deadline(),
        )
        .await
        .unwrap();
    mine(&h, Kind::Key).await;
    silence(&mut client).await;
    client
        .request(
            channel,
            Request::Transaction {
                transaction: create.hash(),
                minimum_depth: 0.into(),
                tag: "new".into(),
            },
            deadline(),
        )
        .await
        .unwrap();
    mine(&h, Kind::Key).await;
    for _ in 0..2 {
        minimum(&mut client, channel, Some(create.hash()), "new").await;
    }
    silence(&mut client).await;
    assert!(matches!(
        client.request([99; 32], Request::Watch, deadline()).await,
        Err(Error::UnknownChannel)
    ));
    let huge = ae_types::Unsigned::from_field_bytes(&vec![1; 4097]).unwrap();
    assert!(matches!(
        client
            .request(
                channel,
                Request::Close {
                    minimum_depth: huge
                },
                deadline()
            )
            .await,
        Err(Error::Configuration)
    ));
    assert_eq!(h.channel_watch_count(), 1);
    assert_eq!(h.importer().unwrap().available(), capacity);
    assert!(running.shutdown().await.unwrap().status().joined);
    assert_eq!(h.channel_watch_count(), 0);
}

#[tokio::test]
async fn unrelated_channel_events_defer_due_depth_and_active_unlock_recovers_clients() {
    let lab = Lab::new();
    allocate(&lab);
    let prepared = prepare(lab.services("on_demand", json!({"dev_mode":true}), Default::default()));
    let a = create(prepared.configured(), 1, [1; 32]);
    let b = create(prepared.configured(), 2, [2; 32]);
    let aid = channel_id(
        payer().public_key(),
        Nonce::Number(&1.into()),
        responder().public_key(),
    )
    .0;
    let bid = channel_id(
        payer().public_key(),
        Nonce::Number(&2.into()),
        responder().public_key(),
    )
    .0;
    let running = prepared
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    mine(&h, Kind::Key).await;
    admit(&h, a.clone()).await;
    mine(&h, Kind::Micro).await;
    let mut first = h.watch_channels(deadline()).await.unwrap();
    first
        .register_requests(
            aid,
            vec![Request::Transaction {
                transaction: a.hash(),
                minimum_depth: 0.into(),
                tag: "late".into(),
            }],
            deadline(),
        )
        .await
        .unwrap();
    let mut second = h.watch_channels(deadline()).await.unwrap();
    second.register(bid, deadline()).await.unwrap();
    admit(&h, b.clone()).await;
    mine(&h, Kind::Micro).await;
    changed(&mut second, b.hash(), 1).await;
    silence(&mut first).await; // B's has_tx pass does not select A's due row.
    mine(&h, Kind::Key).await;
    minimum(&mut first, aid, Some(a.hash()), "late").await;
    first
        .request(aid, Request::Unlock, deadline())
        .await
        .unwrap();
    mine(&h, Kind::Key).await;
    let progress = first.progress(deadline()).await.unwrap();
    let interruption = progress.interruption.unwrap();
    assert_eq!(interruption.failures, 1);
    assert!(matches!(
        interruption.error,
        ae_chain::channel::closing::Error::InvalidUnlockStatus(
            ae_chain::channel::closing::Status::Active
        )
    ));
    assert!(matches!(
        first.barrier(deadline()).await,
        Err(Error::Interrupted(_))
    ));
    for client in [&mut first, &mut second] {
        assert!(matches!(
            client
                .recv(Instant::now() + Duration::from_millis(10))
                .await,
            Err(Error::Timeout)
        ));
    }
    let mut fresh = h.watch_channels(deadline()).await.unwrap();
    fresh.register(bid, deadline()).await.unwrap();
    assert!(
        fresh
            .progress(deadline())
            .await
            .unwrap()
            .interruption
            .is_none()
    );
    mine(&h, Kind::Key).await;
    assert_eq!(
        first
            .progress(deadline())
            .await
            .unwrap()
            .interruption
            .unwrap()
            .failures,
        1
    );
    assert!(h.status().ready);
    assert!(running.shutdown().await.unwrap().status().joined);
    assert_eq!(h.channel_watch_count(), 0);
}
