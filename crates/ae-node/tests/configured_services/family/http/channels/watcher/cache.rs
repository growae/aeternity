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

fn recovered_states() -> (Arc<State>, Arc<State>, CacheId) {
    let native: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../../../../ae-execution/tests/fixtures/erlang_channel_recovery.json"
    ))
    .unwrap();
    let row = &native["vms"][0];
    let decode = |value: &serde_json::Value| {
        Arc::new(
            State::deserialize(
                &hex::decode(value.as_str().unwrap()).unwrap(),
                Default::default(),
                Default::default(),
            )
            .unwrap(),
        )
    };
    let saved = decode(&row["before"]);
    let live = decode(&row["result"]["state"]);
    assert_ne!(
        saved.latest_signed().unwrap().0,
        live.latest_signed().unwrap().0
    );
    let channel = ae_execution::channels::channel_key(live.latest_signed().unwrap().1).unwrap();
    (
        saved,
        live,
        CacheId {
            channel,
            account: payer().public_key(),
        },
    )
}

#[tokio::test]
async fn recovered_live_update_reports_before_cache_publication_and_retains_exact_retry() {
    use ae_node::channels::client::{Error as ClientError, Payload, Session};
    let lab = Lab::new();
    let prepared = prepare(lab.services("on_demand", json!({"dev_mode":true}), Default::default()));
    let running = prepared
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    let (saved, live, id) = recovered_states();
    let token = Token::from_bytes([61; 32]);
    let owner = h
        .cache_channel(id, saved.clone(), Options::new(), token.clone(), deadline())
        .await
        .unwrap();
    let (mut reports, mut receiver) = Session::new(Default::default(), None).unwrap();
    reports.up(token, Some(&owner), deadline()).await.unwrap();
    drop(receiver.recv(deadline()).await.unwrap());
    reports.last_change(Some([17; 32]));
    for n in 0..32 {
        reports
            .report("info", Payload::Info(n.to_string()), None, deadline())
            .await
            .unwrap();
    }
    assert!(
        tokio::time::timeout(
            Duration::from_millis(5),
            reports.report_live_update(&owner, saved.clone(), live.clone(), deadline())
        )
        .await
        .is_err()
    );
    assert!(matches!(
        reports
            .report_live_update(
                &owner,
                saved.clone(),
                live.clone(),
                Instant::now() + Duration::from_millis(5)
            )
            .await,
        Err(ClientError::Timeout)
    ));
    assert!(Arc::ptr_eq(
        &owner.fetch(deadline()).await.unwrap().state,
        &saved
    ));
    assert!(matches!(
        reports
            .report_live_update(&owner, saved.clone(), Arc::new((*live).clone()), deadline())
            .await,
        Err(ClientError::Pending)
    ));
    assert!(matches!(
        reports.report_update(&owner, deadline()).await,
        Err(ClientError::Pending)
    ));
    drop(receiver.recv(deadline()).await.unwrap());
    reports
        .report_live_update(&owner, saved.clone(), live.clone(), deadline())
        .await
        .unwrap();
    for n in 1..32 {
        assert_eq!(
            receiver.recv(deadline()).await.unwrap().message.info,
            Payload::Info(n.to_string())
        );
    }
    let report = receiver.recv(deadline()).await.unwrap();
    assert_eq!(report.message.tag, "update");
    assert_eq!(
        report.message.info,
        Payload::Signed(live.latest_signed().unwrap().1.encode().into())
    );
    let fetched = owner.fetch(deadline()).await.unwrap();
    assert!(Arc::ptr_eq(&fetched.state, &live));
    assert_eq!(
        fetched.options["last_channel_change"],
        [vec![1], vec![17; 32]].concat()
    );
    reports
        .report_live_update(&owner, saved, live, deadline())
        .await
        .unwrap();
    assert!(matches!(
        receiver
            .recv(Instant::now() + Duration::from_millis(5))
            .await,
        Err(ClientError::Timeout)
    ));
    h.request_shutdown();
    running.wait().await.unwrap();
}

#[tokio::test]
async fn recovered_live_update_honors_disabled_reports_disconnects_and_cache_conflicts() {
    use ae_node::channels::client::{Error as ClientError, Session};
    let lab = Lab::new();
    let prepared = prepare(lab.services("on_demand", json!({"dev_mode":true}), Default::default()));
    let running = prepared
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    for mode in 0..3 {
        let (saved, live, mut id) = recovered_states();
        id.account = AccountPublicKey([70 + mode; 32]);
        let token = Token::from_bytes([71; 32]);
        let owner = h
            .cache_channel(id, saved.clone(), Options::new(), token.clone(), deadline())
            .await
            .unwrap();
        let mut policy = ae_channels::client::Policy::default();
        policy.flags.set("info", false).unwrap();
        policy.flags.set("update", mode != 0).unwrap();
        let (mut reports, mut receiver) = Session::new(policy, None).unwrap();
        assert!(matches!(
            reports
                .report_live_update(&owner, saved.clone(), live.clone(), deadline())
                .await,
            Err(ClientError::Binding)
        ));
        reports.up(token, Some(&owner), deadline()).await.unwrap();
        reports.last_change(Some([18; 32]));
        if mode == 1 {
            reports.disconnect();
        }
        let concurrent = Arc::new((*saved).clone());
        if mode == 2 {
            owner
                .update(concurrent.clone(), Options::new(), deadline())
                .await
                .unwrap();
        }
        let result = reports
            .report_live_update(&owner, saved.clone(), live.clone(), deadline())
            .await;
        if mode == 2 {
            assert!(matches!(
                result,
                Err(ClientError::Cache(CacheError::StateChanged))
            ));
            assert_eq!(
                receiver.recv(deadline()).await.unwrap().message.tag,
                "update"
            );
            assert!(Arc::ptr_eq(
                &owner.fetch(deadline()).await.unwrap().state,
                &concurrent
            ));
            // An already delivered update is never duplicated after a conflict.
            reports
                .report_live_update(&owner, saved, live, deadline())
                .await
                .unwrap();
        } else {
            result.unwrap();
            let fetched = owner.fetch(deadline()).await.unwrap();
            assert!(Arc::ptr_eq(&fetched.state, &live));
            assert_eq!(
                fetched.options["last_channel_change"],
                [vec![1], vec![18; 32]].concat()
            );
        }
        assert!(matches!(
            receiver
                .recv(Instant::now() + Duration::from_millis(5))
                .await,
            Err(ClientError::Timeout)
        ));
    }
    h.request_shutdown();
    running.wait().await.unwrap();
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
    let options = ae_channels::options::Cached {
        role: ae_channels::noise::Role::Initiator,
        initiator: ae_channels::routing::Initiator::Exact(initiator.0),
        responder: responder.0,
        connection: ae_channels::options::Connection::for_socket(
            "127.0.0.1:3014".parse().unwrap(),
            ae_channels::noise::Role::Initiator,
            b"cached",
        ),
        minimum_depth: Some(3.into()),
        lock_period: 2.into(),
        timeouts: Default::default(),
        report: Default::default(),
    }
    .encode()
    .unwrap();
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
    assert!(matches!(
        h.restore_channel_session(a, token.clone(), deadline())
            .await,
        Err(ae_node::channels::restore::Error::MissingSignedState)
    ));
    // Handler preparation failed after disk recovery. Dropping its owner must
    // persist the original record again, so low-level recovery still succeeds.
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
    use ae_node::channels::client::{Error as ClientError, Payload, Session};
    let (mut reports, mut receiver) = Session::new(Default::default(), None).unwrap();
    for _ in 0..32 {
        reports
            .report("info", Payload::Info("queued".into()), None, deadline())
            .await
            .unwrap();
    }
    let rotated = Token::from_bytes([11; 32]);
    assert!(matches!(
        reports
            .up(
                rotated.clone(),
                Some(&live),
                Instant::now() + Duration::from_millis(5)
            )
            .await,
        Err(ClientError::Timeout)
    ));
    assert!(live.authenticate(token.clone(), deadline()).await.unwrap());
    assert!(
        !live
            .authenticate(rotated.clone(), deadline())
            .await
            .unwrap()
    );
    assert!(matches!(
        reports
            .up(Token::from_bytes([12; 32]), Some(&live), deadline())
            .await,
        Err(ClientError::Pending)
    ));
    drop(receiver.recv(deadline()).await.unwrap());
    reports
        .up(rotated.clone(), Some(&live), deadline())
        .await
        .unwrap();
    for _ in 0..31 {
        drop(receiver.recv(deadline()).await.unwrap());
    }
    let up = receiver.recv(deadline()).await.unwrap();
    let Payload::FsmUp(got) = &up.message.info else {
        panic!("FSM token")
    };
    assert!(got.matches(&rotated));
    assert_eq!(up.message.channel, Some(saved.channel));
    assert!(!live.authenticate(token.clone(), deadline()).await.unwrap());
    assert!(matches!(
        reports.reconnect(&live, token.clone(), deadline()).await,
        Err(ClientError::Authentication)
    ));
    assert!(
        matches!(reports.reconnect(&live,rotated.clone(),deadline()).await,Err(ClientError::ExistingClient(id)) if id==receiver.id())
    );
    reports.disconnect();
    assert!(matches!(
        reports.reconnect(&live, token.clone(), deadline()).await,
        Err(ClientError::Authentication)
    ));
    let mut reconnected = reports
        .reconnect(&live, rotated.clone(), deadline())
        .await
        .unwrap();
    let up = reconnected.recv(deadline()).await.unwrap();
    assert!(matches!(&up.message.info,Payload::FsmUp(token) if token.matches(&rotated)));
    assert_eq!(up.message.channel, Some(saved.channel));

    reports
        .report(
            "info",
            Payload::Info("reconnected".into()),
            None,
            deadline(),
        )
        .await
        .unwrap();
    assert_eq!(
        reconnected.recv(deadline()).await.unwrap().message.info,
        Payload::Info("reconnected".into())
    );
    let replacement = Arc::new((*state).clone());
    live.update(replacement.clone(), Options::new(), deadline())
        .await
        .unwrap();
    assert!(matches!(
        live.update_options_if_current(state.clone(), Options::new(), deadline())
            .await,
        Err(CacheError::StateChanged)
    ));
    assert!(Arc::ptr_eq(
        &live.fetch(deadline()).await.unwrap().state,
        &replacement
    ));
    drop(reports);
    drop(receiver);
    drop(reconnected);
    let mut quiet_policy = ae_channels::client::Policy::default();
    quiet_policy.flags.set("info", false).unwrap();
    let (mut quiet, mut no_report) = Session::new(quiet_policy, None).unwrap();
    let quiet_token = Token::from_bytes([13; 32]);
    quiet
        .up(quiet_token.clone(), Some(&live), deadline())
        .await
        .unwrap();
    assert!(
        live.authenticate(quiet_token.clone(), deadline())
            .await
            .unwrap()
    );
    assert!(matches!(
        no_report
            .recv(Instant::now() + Duration::from_millis(5))
            .await,
        Err(ClientError::Timeout)
    ));
    assert!(quiet.history(10, None, None).is_empty());
    h.request_shutdown();
    running.wait().await.unwrap();
    assert!(live.fetch(deadline()).await.is_err());
    assert!(matches!(
        quiet
            .report("info", Payload::Info("retired".into()), None, deadline())
            .await,
        Err(ClientError::Cache(_))
    ));
    let writer = ae_storage::channel_cache::Writer::start(db.clone(), Default::default()).unwrap();
    assert!(writer.load(saved, Default::default()).unwrap().is_some());
    let mut recovered = core::Cache::new(writer, Default::default());
    assert!(recovered.reestablish(saved, token).is_err());
    assert!(recovered.reestablish(saved, rotated).is_err());
    let restored = recovered.reestablish(saved, quiet_token).unwrap();
    assert_eq!(
        restored.state.serialize(Default::default()).unwrap(),
        state.serialize(Default::default()).unwrap()
    );
}
