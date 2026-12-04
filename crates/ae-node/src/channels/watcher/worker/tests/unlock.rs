use super::*;
use ae_chain::channel::closing;
use ae_types::Unsigned;

fn reference() -> serde_json::Value {
    serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/erlang_watcher_unlock_restart.json"
    )))
    .unwrap()
}
async fn setup(active: bool) -> (Node, [u8; 32], u64) {
    if !active {
        return (Node::start().await, [128; 32], 1);
    }
    use ae_codec::api::{self, ApiType};
    use ae_crypto::Ed25519SecretKey;
    use ae_state::channels::{Nonce, channel_id};
    use ae_tx::{
        CanonicalTransaction, ChannelTransaction, SignedTransaction, Transaction, TransactionLeaf,
        channels::{CreateDelegates, Operation},
    };
    let payer = Ed25519SecretKey::from_seed(&[71; 32]);
    let responder = Ed25519SecretKey::from_seed(&[72; 32]);
    let node=Node::with_allocations(serde_json::json!({
        api::encode(ApiType::AccountPubkey,payer.public_key().as_ref()):1_000_000_000_000_000_000u64,
        api::encode(ApiType::AccountPubkey,responder.public_key().as_ref()):1_000_000_000_000_000_000u64,
    })).await;
    let parent = &node.handle;
    mine(parent).await;
    let channel = channel_id(
        payer.public_key(),
        Nonce::Number(&1.into()),
        responder.public_key(),
    )
    .0;
    let tx = ChannelTransaction::new(
        Operation::Create {
            initiator: payer.public_key(),
            responder: responder.public_key(),
            initiator_amount: 1_000_000_000_000_000u64.into(),
            responder_amount: 2_000_000_000_000_000u64.into(),
            reserve: 10.into(),
            lock_period: 2.into(),
            delegates: CreateDelegates::Separate {
                initiator: vec![],
                responder: vec![],
            },
            state_hash: [1; 32],
        },
        1.into(),
        100_000_000_000_000u64.into(),
        0.into(),
        Default::default(),
    )
    .unwrap();
    let mut bytes = parent.information.network.signing_prefix(false);
    bytes.extend(tx.encode());
    let tx = Arc::new(SignedTransaction::new(
        Transaction::new(TransactionLeaf::Channel(Box::new(tx))),
        vec![payer.sign(&bytes), responder.sign(&bytes)],
    ));
    parent
        .worker_bindings()
        .unwrap()
        .admission
        .current()
        .unwrap()
        .client
        .push(tx, ae_mempool::pool::Event::Created, false)
        .unwrap()
        .await
        .unwrap();
    mine_kind(parent, ae_sync::chain::on_demand::control::Kind::Micro).await;
    (node, channel, 2)
}
async fn cached_close(parent: &runtime::Handle, channel: [u8; 32], height: u64) {
    inspect(parent, move |worker| {
        let (key, pending) = worker
            .requests
            .entries()
            .find(|(k, _)| k.channel == channel)
            .map(|(k, p)| (*k, (**p).clone()))
            .unwrap();
        let mut pending = pending;
        assert!(matches!(
            pending
                .close_check(
                    &height.into(),
                    &closing::Status::Locked {
                        until: height.into()
                    }
                )
                .unwrap(),
            closing::Progress::Waiting { .. }
        ));
        // The independent native probe seeds a cached close height but an
        // immediately due row, making callbacks on either side observable.
        pending.check_at = Some(0.into());
        worker.requests.write(key, pending).unwrap();
    })
    .await;
}
async fn quiet(client: &mut Client) {
    assert!(matches!(
        client
            .recv(Instant::now() + Duration::from_millis(10))
            .await,
        Err(Error::Timeout)
    ));
}
fn closing_checkpoint(checkpoint: &Checkpoint) -> Status {
    Status {
        revision: checkpoint.revision(),
        tip: Some(checkpoint.tip()),
    }
}

#[tokio::test]
async fn native_unlock_exceptions_keep_clients_and_defer_remaining_callbacks_to_the_next_top() {
    for expected in reference()["rows"].as_array().unwrap() {
        let label = expected["status"].as_str().unwrap();
        let active = label.starts_with("active");
        let prefix = expected["prefix_callback_count"].as_u64().unwrap() == 1;
        let (node, channel, height) = setup(active).await;
        assert!([0; 32] < channel && channel < [255; 32]);
        let parent = &node.handle;
        let mut client = parent.watch_channels(deadline()).await.unwrap();
        let checkpoint = client
            .register_checkpoint(channel, vec![Request::Unlock], deadline())
            .await
            .unwrap();
        let mut idle = parent.watch_channels(deadline()).await.unwrap();
        client
            .register_requests(
                [255; 32],
                vec![Request::Close {
                    minimum_depth: 0.into(),
                }],
                deadline(),
            )
            .await
            .unwrap();
        cached_close(parent, [255; 32], height).await;
        if prefix {
            client
                .register_requests(
                    [0; 32],
                    vec![Request::Close {
                        minimum_depth: 0.into(),
                    }],
                    deadline(),
                )
                .await
                .unwrap();
            cached_close(parent, [0; 32], height).await;
        }
        mine(parent).await;
        let first = client.progress(deadline()).await.unwrap();
        let gap = first.interruption.unwrap();
        assert_eq!(gap.failures, 1);
        assert_eq!(gap.first_revision, first.observed.revision);
        assert_eq!(gap.last_revision, first.observed.revision);
        assert_eq!(gap.channel, channel);
        assert_eq!(
            gap.error,
            closing::Error::InvalidUnlockStatus(if active {
                closing::Status::Active
            } else {
                closing::Status::Absent
            })
        );
        assert!(matches!(
            client.barrier(deadline()).await,
            Err(Error::Interrupted(_))
        ));
        assert!(matches!(checkpoint.check(), Err(Error::Interrupted(_))));
        assert!(matches!(
            client
                .history_since(
                    &checkpoint,
                    closing_checkpoint(&checkpoint),
                    Default::default(),
                    deadline()
                )
                .await,
            Err(crate::channels::history::Error::Watcher(
                Error::Interrupted(_)
            ))
        ));
        assert!(matches!(
            client.register(channel, deadline()).await,
            Err(Error::AlreadyRegistered)
        ));
        assert!(
            idle.progress(deadline())
                .await
                .unwrap()
                .interruption
                .is_none()
        );
        inspect(parent, move |worker| {
            assert!(worker.requests.entries().any(|(k, _)| k.channel == channel));
            assert!(!worker.requests.rows().any(|(_, k)| k.channel == channel));
            assert!(
                worker
                    .requests
                    .rows()
                    .any(|(at, k)| k.channel == [255; 32] && at == &Unsigned::from(0u64))
            );
            assert!(!worker.requests.entries().any(|(k, _)| k.channel == [0; 32]));
        })
        .await;
        let mut count = 0;
        if prefix {
            minimum(&mut client, [0; 32]).await;
            count += 1;
        }
        quiet(&mut client).await;
        let newer = client
            .register_checkpoint([254; 32], vec![Request::Watch], deadline())
            .await
            .unwrap();
        assert!(newer.check().is_ok());
        idle.register([253; 32], deadline()).await.unwrap();
        let mut fresh = parent.watch_channels(deadline()).await.unwrap();
        fresh.register([252; 32], deadline()).await.unwrap();
        assert!(
            fresh
                .progress(deadline())
                .await
                .unwrap()
                .interruption
                .is_none()
        );
        mine(parent).await;
        minimum(&mut client, [255; 32]).await;
        count += 1;
        quiet(&mut client).await;
        mine(parent).await;
        let later = client.progress(deadline()).await.unwrap();
        assert!(later.observed.revision > first.observed.revision);
        assert_eq!(later.interruption.unwrap(), gap);
        assert!(matches!(
            client.barrier(deadline()).await,
            Err(Error::Interrupted(_))
        ));
        assert!(newer.check().is_ok());
        assert_eq!(count, expected["callback_count"].as_u64().unwrap());
        quiet(&mut client).await;
        assert!(parent.status().ready);
        drop((client, idle, fresh));
        node.stop().await;
    }
}

#[tokio::test]
async fn interruption_ranges_keep_old_checkpoints_invalid_and_do_not_taint_later_clients() {
    let node = Node::start().await;
    let parent = &node.handle;
    let channel = [128; 32];
    let mut client = parent.watch_channels(deadline()).await.unwrap();
    let old = client
        .register_checkpoint(channel, vec![Request::Unlock], deadline())
        .await
        .unwrap();
    mine(parent).await;
    let first = client
        .progress(deadline())
        .await
        .unwrap()
        .interruption
        .unwrap();
    let new = client
        .register_checkpoint([129; 32], vec![Request::Watch], deadline())
        .await
        .unwrap();
    let mut later = parent.watch_channels(deadline()).await.unwrap();
    later.register([130; 32], deadline()).await.unwrap();
    assert!(new.check().is_ok());
    assert!(
        later
            .progress(deadline())
            .await
            .unwrap()
            .interruption
            .is_none()
    );
    client
        .request(channel, Request::Unlock, deadline())
        .await
        .unwrap();
    mine(parent).await;
    let second = client
        .progress(deadline())
        .await
        .unwrap()
        .interruption
        .unwrap();
    assert_eq!(second.first_revision, first.first_revision);
    assert!(second.last_revision > first.last_revision);
    assert_eq!(second.failures, 2);
    let seen = later
        .progress(deadline())
        .await
        .unwrap()
        .interruption
        .unwrap();
    assert_eq!(seen.failures, 1);
    assert_eq!(seen.first_revision, second.last_revision);
    assert!(matches!(old.check(), Err(Error::Interrupted(_))));
    assert!(matches!(new.check(), Err(Error::Interrupted(_))));
    quiet(&mut client).await;
    quiet(&mut later).await;
    assert!(parent.status().ready);
    drop((client, later));
    node.stop().await;
}

#[tokio::test]
async fn a_panic_after_recording_native_failure_does_not_replay_it_and_all_faults_share_the_budget()
{
    use crate::channels::cache;
    let mut node = Node::start().await;
    let parent = node.handle.clone();
    let mut client = parent.watch_channels(deadline()).await.unwrap();
    client
        .register_requests([128; 32], vec![Request::Unlock], deadline())
        .await
        .unwrap();
    let state = Arc::new(
        ae_execution::channels::state::State::new(&ae_execution::channels::state::Initial {
            initiator: ae_types::AccountPublicKey([1; 32]),
            responder: ae_types::AccountPublicKey([2; 32]),
            initiator_amount: 100.into(),
            responder_amount: 50.into(),
            push_amount: 0.into(),
        })
        .unwrap(),
    );
    let id = cache::Id {
        channel: [128; 32],
        account: ae_types::AccountPublicKey([1; 32]),
    };
    let token = cache::Token::from_bytes([13; 32]);
    let lease = parent
        .cache_channel(
            id,
            state.clone(),
            Default::default(),
            token.clone(),
            deadline(),
        )
        .await
        .unwrap();
    let db = parent
        .information
        .channel_watches
        .database
        .upgrade()
        .unwrap();
    let before = client.barrier(deadline()).await.unwrap();
    let (entered, release) = parent
        .information
        .channel_watches
        .hub
        .probes
        .arm(Point::BeforeCommit);
    mine(&parent).await;
    let snapshot = tokio::time::timeout_at(deadline(), entered)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(snapshot.revision, before);
    assert_eq!(client.interruptions.borrow().as_ref().unwrap().failures, 1);
    assert!(matches!(
        client
            .progress(Instant::now() + Duration::from_millis(10))
            .await,
        Err(Error::Timeout)
    ));
    release.send(()).unwrap();
    let after = client.progress(deadline()).await.unwrap();
    assert!(after.observed.revision > before);
    assert_eq!(after.interruption.unwrap().failures, 1);
    for _ in 0..3 {
        cache::fault(&parent).await;
        assert!(Arc::ptr_eq(
            &lease.fetch(deadline()).await.unwrap().state,
            &state
        ));
        assert_eq!(
            client
                .progress(deadline())
                .await
                .unwrap()
                .interruption
                .unwrap()
                .failures,
            1
        );
        assert!(parent.status().ready);
    }
    cache::fault(&parent).await;
    let exit = tokio::time::timeout_at(deadline(), node.running.take().unwrap().wait())
        .await
        .unwrap()
        .unwrap();
    assert!(exit.status().joined);
    assert!(matches!(
        exit.status().failure,
        Some(runtime::Error::Channels(
            crate::channels::application::Error::RestartIntensity
        ))
    ));
    assert!(client.recv(deadline()).await.is_err());
    assert!(lease.fetch(deadline()).await.is_err());
    assert_eq!(parent.channel_watch_count(), 0);
    let writer = ae_storage::channel_cache::Writer::start(db, Default::default()).unwrap();
    let mut stored = ae_channels::cache::Cache::new(writer, Default::default());
    assert_eq!(
        stored
            .reestablish(id, token)
            .unwrap()
            .state
            .serialize(Default::default())
            .unwrap(),
        state.serialize(Default::default()).unwrap()
    );
}
