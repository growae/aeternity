use super::*;
use ae_channels::cache::{self as core, Store};
use ae_execution::channels::state::{Initial, State};
use ae_node::channels::cache::{Error as CacheError, Id as CacheId, Options, Token};

fn state() -> Arc<State> {
    Arc::new(
        State::new(&Initial {
            initiator: payer().public_key(),
            responder: responder().public_key(),
            initiator_amount: 1_000_000_000_000_000u64.into(),
            responder_amount: 2_000_000_000_000_000u64.into(),
            push_amount: 0.into(),
        })
        .unwrap(),
    )
}
#[tokio::test]
async fn cache_owns_fsm_exit_restore_close_depth_and_shutdown_persistence() {
    let lab = Lab::new();
    let initiator = payer().public_key();
    let responder = responder().public_key();
    lab.write(
        "alloc.json",
        serde_json::to_vec(&json!({
            api::encode(ApiType::AccountPubkey,initiator.as_ref()):1_000_000_000_000_000_000u64,
            api::encode(ApiType::AccountPubkey,responder.as_ref()):1_000_000_000_000_000_000u64
        }))
        .unwrap(),
    );
    let prepared = prepare(lab.services("on_demand", json!({"dev_mode":true}), Default::default()));
    let db = prepared.configured().chain().database().clone();
    let channel = channel_id(initiator, Nonce::Number(&1.into()), responder).0;
    let state = state();
    let create = signed(
        prepared.configured(),
        1,
        Operation::Create {
            initiator,
            responder,
            initiator_amount: 1_000_000_000_000_000u64.into(),
            responder_amount: 2_000_000_000_000_000u64.into(),
            reserve: 10.into(),
            lock_period: 2.into(),
            delegates: CreateDelegates::Separate {
                initiator: vec![],
                responder: vec![],
            },
            state_hash: state.hash().0,
        },
    );
    let close = signed(
        prepared.configured(),
        2,
        Operation::CloseMutual {
            channel,
            from: Id::new(IdTag::Account, initiator.0),
            initiator_amount: 1_000_000_000_000_000u64.into(),
            responder_amount: 1_900_000_000_000_000u64.into(),
        },
    );
    let running = prepared
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    mine(&h, Kind::Key).await;
    admit(&h, create).await;
    mine(&h, Kind::Micro).await;
    let revision = db.view().unwrap().status().revision;
    let a = CacheId {
        channel,
        account: initiator,
    };
    let b = CacheId {
        channel,
        account: responder,
    };
    let token = Token::from_bytes([7; 32]);
    let options = Options::from([("role".into(), b"initiator".to_vec())]);
    let first = h
        .cache_channel(a, state.clone(), options.clone(), token.clone(), deadline())
        .await
        .unwrap();
    let second = h
        .cache_channel(b, state.clone(), Options::new(), token.clone(), deadline())
        .await
        .unwrap();
    assert!(Arc::ptr_eq(
        &first.fetch(deadline()).await.unwrap().state,
        &state
    ));
    assert!(first.authenticate(token.clone(), deadline()).await.unwrap());
    assert!(
        !first
            .authenticate(Token::from_bytes([8; 32]), deadline())
            .await
            .unwrap()
    );
    assert!(matches!(
        h.restore_channel(a, token.clone(), deadline()).await,
        Err(CacheError::AlreadyOwned)
    ));
    let large = Options::from([("large".into(), vec![0; 65536])]);
    assert!(matches!(
        first.update(state.clone(), large, deadline()).await,
        Err(CacheError::Capacity)
    ));
    first
        .update(
            state.clone(),
            Options::from([("dynamic".into(), vec![1])]),
            deadline(),
        )
        .await
        .unwrap();
    first
        .update(
            state.clone(),
            Options::from([("current".into(), vec![2])]),
            deadline(),
        )
        .await
        .unwrap();
    drop(first);
    let status = h.channel_cache_status(channel, deadline()).await.unwrap();
    assert_eq!(status.state.on_disk, vec![initiator]);
    assert_eq!(status.state.in_ram, vec![responder]);
    assert!(status.close_watch_pending);
    assert!(
        matches!(h.restore_channel(a, Token::from_bytes([8;32]), deadline()).await, Err(CacheError::Cache(e)) if matches!(*e, core::Error::InvalidFsmId))
    );
    let (first, fetched) = h
        .restore_channel(a, token.clone(), deadline())
        .await
        .unwrap();
    assert_eq!(fetched.state.hash(), state.hash());
    assert_eq!(fetched.options.get("role"), options.get("role"));
    assert!(!fetched.options.contains_key("dynamic"));
    assert_eq!(fetched.options["current"], vec![2]);
    assert!(
        !h.channel_cache_status(channel, deadline())
            .await
            .unwrap()
            .close_watch_pending
    );
    first
        .change_token(Token::from_bytes([9; 32]), deadline())
        .await
        .unwrap();
    assert!(!first.authenticate(token.clone(), deadline()).await.unwrap());
    drop(first);
    drop(second);
    within(async {
        loop {
            let status = h.channel_cache_status(channel, deadline()).await.unwrap();
            assert!(status.last_failure.is_none(), "{status:?}");
            if status.close_watch_registered {
                assert_eq!(status.state.on_disk.len(), 2);
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    assert_eq!(db.view().unwrap().status().revision, revision);
    admit(&h, close).await;
    mine(&h, Kind::Micro).await;
    for _ in 0..3 {
        mine(&h, Kind::Key).await;
    }
    assert_eq!(
        h.channel_cache_status(channel, deadline())
            .await
            .unwrap()
            .state
            .on_disk
            .len(),
        2
    );
    mine(&h, Kind::Key).await;
    within(async {
        loop {
            let status = h.channel_cache_status(channel, deadline()).await.unwrap();
            if status.state.on_disk.is_empty() {
                assert!(!status.close_watch_pending);
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    let saved = CacheId {
        channel: [77; 32],
        account: initiator,
    };
    let live = h
        .cache_channel(
            saved,
            state.clone(),
            Options::new(),
            token.clone(),
            deadline(),
        )
        .await
        .unwrap();
    h.request_shutdown();
    running.wait().await.unwrap();
    assert!(live.fetch(deadline()).await.is_err());
    let writer = ae_storage::channel_cache::Writer::start(db.clone(), Default::default()).unwrap();
    assert!(writer.load(saved, Default::default()).unwrap().is_some());
    let mut recovered = core::Cache::new(writer, Default::default());
    let restored = recovered.reestablish(saved, token).unwrap();
    assert_eq!(
        restored.state.serialize(Default::default()).unwrap(),
        state.serialize(Default::default()).unwrap()
    );
}
