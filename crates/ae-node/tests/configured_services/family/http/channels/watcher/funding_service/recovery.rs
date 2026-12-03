use super::*;
use ae_node::channels::{
    cache::Token,
    funding_service::Established,
    recovery::{self as replay, Outcome},
};

pub(super) async fn forced(
    handle: &node::Handle,
    a: ae_node::channels::update_session::Session,
    b: ae_node::channels::update_session::Session,
) {
    use ae_node::channels::history::Stop;
    let token = Token::from_bytes([11; 32]);
    let ids = [a.cache().id(), b.cache().id()];
    let expected = a.state().serialize(Default::default()).unwrap();
    assert_eq!(a.state().latest_signed().unwrap().0, 3.into());
    for s in [&a, &b] {
        s.cache()
            .change_token(token.clone(), deadline())
            .await
            .unwrap();
    }
    tokio::join!(a.shutdown(), b.shutdown());
    for id in ids {
        let (restored, mut receiver) = handle
            .restore_channel_session(id, token.clone(), deadline())
            .await
            .unwrap();
        assert_eq!(restored.state.latest_signed().unwrap().0, 2.into());
        let cached = restored.owner.fetch(deadline()).await.unwrap();
        let marker = &cached.options["last_channel_change"];
        let hash = Hash256(marker[1..].try_into().unwrap());
        let history = handle
            .channel_history(
                id.channel,
                Stop::Transaction(hash),
                Default::default(),
                deadline(),
            )
            .await
            .unwrap();
        assert!(!history.entries.is_empty());
        let mut running = handle
            .start_channel_recovery(
                restored,
                replay::Config {
                    page_results: 1,
                    ..Default::default()
                },
                deadline(),
            )
            .unwrap();
        for entry in &history.entries {
            let received = receiver.recv(deadline()).await.unwrap();
            let Payload::OnChain {
                transaction, info, ..
            } = &received.message.info
            else {
                panic!("replay report");
            };
            assert_eq!(info, "channel_changed");
            assert_eq!(
                SignedTransaction::<Transaction>::decode(transaction)
                    .unwrap()
                    .hash(),
                entry.transaction
            );
        }
        let Outcome::Recovered(recovered) = running.finish(deadline()).await.unwrap() else {
            panic!("force replay");
        };
        assert_eq!(
            recovered
                .restored
                .state
                .serialize(Default::default())
                .unwrap(),
            expected
        );
        assert_eq!(recovered.replayed, history.entries.len());
        assert_eq!(
            recovered
                .restored
                .owner
                .fetch(deadline())
                .await
                .unwrap()
                .state
                .serialize(Default::default())
                .unwrap(),
            cached.state.serialize(Default::default()).unwrap()
        );
        assert!(
            recovered
                .restored
                .reports
                .history(100, None, None)
                .is_empty()
        );
    }
}

pub(super) async fn run(
    handle: &node::Handle,
    database: &ae_storage::Database,
    network: &ae_protocol::NetworkProfile,
    a: Established,
    b: Established,
) {
    let id = a.funding.cache().unwrap().id();
    let other = b.funding.cache().unwrap().id();
    let token = Token::from_bytes([7; 32]);
    let initial = a.funding.cache().unwrap().fetch(deadline()).await.unwrap();
    let bytes = initial.state.serialize(Default::default()).unwrap();
    for e in [&a, &b] {
        e.funding
            .cache()
            .unwrap()
            .change_token(token.clone(), deadline())
            .await
            .unwrap();
    }
    tokio::join!(a.funding.shutdown(), b.funding.shutdown());
    let lab = Lab::new();
    let prepared = prepare(lab.services("on_demand", json!({"dev_mode":true}), Default::default()));
    let foreign = prepared
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut foreign_handle = foreign.handle();
    ready(&mut foreign_handle).await;
    let (restored, _receiver) = handle
        .restore_channel_session(id, token.clone(), deadline())
        .await
        .unwrap();
    assert!(matches!(
        foreign_handle.start_channel_recovery(restored, Default::default(), deadline()),
        Err(failure) if matches!(failure.error,replay::Error::Binding)
    ));
    assert!(foreign.shutdown().await.unwrap().status().joined);
    let (mut restored, _receiver) = handle
        .restore_channel_session(id, token.clone(), deadline())
        .await
        .unwrap();
    let (unbound, _receiver) =
        ae_node::channels::client::Session::new(Default::default(), None).unwrap();
    restored.reports = unbound;
    assert!(matches!(
        handle.start_channel_recovery(restored, Default::default(), deadline()),
        Err(failure) if matches!(failure.error,replay::Error::Binding)
    ));
    let mut signed = vec![];
    for n in 2..=41 {
        let tx = chain_events::onchain(
            network,
            n,
            Operation::Deposit {
                channel: id.channel,
                from: payer().public_key(),
                amount: 1.into(),
                state_hash: [n as u8; 32],
                round: n.into(),
            },
            true,
        );
        mine(handle, Kind::Key).await;
        admit(handle, tx.clone()).await;
        mine(handle, Kind::Micro).await;
        signed.push(tx);
    }
    let config = replay::Config {
        page_blocks: 1,
        page_results: 1,
        ..Default::default()
    };
    let (restored, mut receiver) = handle
        .restore_channel_session(id, token.clone(), deadline())
        .await
        .unwrap();
    let held = handle
        .importer()
        .unwrap()
        .service_work_wait(128 << 20)
        .await
        .unwrap();
    let mut running = handle
        .start_channel_recovery(restored, config, deadline())
        .unwrap();
    assert!(matches!(
        running
            .finish(Instant::now() + Duration::from_millis(10))
            .await,
        Err(replay::Error::Timeout)
    ));
    running.stop();
    let Outcome::Interrupted { session, error } = running.finish(deadline()).await.unwrap() else {
        panic!("stopped owner");
    };
    assert!(matches!(error, replay::Error::Stopped));
    assert_eq!(session.replayed(), 0);
    assert_eq!(
        session.state().serialize(Default::default()).unwrap(),
        bytes
    );
    let state = session.state().clone();
    let mut owner = Some(*session);
    assert!(matches!(
        replay::Session::resume_retained(&mut owner, Instant::now()),
        Err(replay::Error::Timeout)
    ));
    assert!(Arc::ptr_eq(owner.as_ref().unwrap().state(), &state));
    let failure = owner
        .take()
        .unwrap()
        .resume(Instant::now())
        .err()
        .expect("expired recovery retry");
    assert!(matches!(failure.error, replay::Error::Timeout));
    owner = Some(failure.session);
    assert!(Arc::ptr_eq(owner.as_ref().unwrap().state(), &state));
    drop(held);
    let mut running = replay::Session::resume_retained(&mut owner, deadline()).unwrap();
    assert!(owner.is_none());
    // Forty reports exceed the client's mailbox. Its slow observer does
    // not restart the owner, repeat delivered reports or advance the cache.
    assert!(matches!(
        running
            .finish(Instant::now() + Duration::from_millis(100))
            .await,
        Err(replay::Error::Timeout)
    ));
    for tx in &signed {
        let message = receiver.recv(deadline()).await.unwrap();
        assert_eq!(message.message.tag, "on_chain_tx");
        assert_eq!(
            message.message.info,
            Payload::OnChain {
                transaction: tx.encode().into(),
                transaction_type: "channel_deposit_tx".into(),
                info: "channel_changed".into(),
            }
        );
    }
    let Outcome::Recovered(recovered) = running.finish(deadline()).await.unwrap() else {
        panic!("recovered");
    };
    assert_eq!(recovered.next, replay::Next::AwaitingConnect);
    assert_eq!(recovered.replayed, 40);
    assert_eq!(recovered.channel.channel_reserve, 10.into());
    assert!(Arc::ptr_eq(
        &recovered.restored.state,
        &recovered.cached_base
    ));
    assert_eq!(
        recovered
            .restored
            .state
            .serialize(Default::default())
            .unwrap(),
        bytes
    );
    let fetched = recovered.restored.owner.fetch(deadline()).await.unwrap();
    assert!(Arc::ptr_eq(&fetched.state, &recovered.cached_base));
    assert_eq!(
        fetched.options["last_channel_change"],
        initial.options["last_channel_change"]
    );
    assert!(
        recovered
            .restored
            .reports
            .history(100, None, None)
            .is_empty()
    );
    assert!(
        recovered
            .restored
            .owner
            .authenticate(token.clone(), deadline())
            .await
            .unwrap()
    );
    assert!(
        receiver
            .recv(Instant::now() + Duration::from_millis(10))
            .await
            .is_err()
    );
    drop(recovered);
    // A bounded history failure retains the still-owned saved session and never
    // reports a truncated prefix as completed recovery.
    let (restored, _receiver) = handle
        .restore_channel_session(other, token.clone(), deadline())
        .await
        .unwrap();
    let mut limited = handle
        .start_channel_recovery(
            restored,
            replay::Config {
                maximum_entries: 1,
                ..config
            },
            deadline(),
        )
        .unwrap();
    let Outcome::Interrupted { session, error } = limited.finish(deadline()).await.unwrap() else {
        panic!("bounded history");
    };
    assert!(matches!(error, replay::Error::Capacity));
    assert_eq!(session.replayed(), 0);
    drop(session);
    let (restored, mut receiver) = handle
        .restore_channel_session(other, token.clone(), deadline())
        .await
        .unwrap();
    let mut running = handle
        .start_channel_recovery(restored, config, deadline())
        .unwrap();
    for tx in &signed {
        let received = receiver.recv(deadline()).await.unwrap();
        assert!(
            matches!(&received.message.info,Payload::OnChain {transaction,..} if transaction.as_ref()==tx.encode())
        );
    }
    let Outcome::Recovered(recovered) = running.finish(deadline()).await.unwrap() else {
        panic!("responder recovery");
    };
    assert_eq!(recovered.next, replay::Next::AwaitingReestablish);
    assert_eq!(recovered.replayed, 40);
    drop(recovered);
    // Stop with an anchored replay in progress, then remove its branch. A
    // resumed owner must reject that anchor before delivering a pending report.
    let (restored, mut receiver) = handle
        .restore_channel_session(id, token, deadline())
        .await
        .unwrap();
    let mut running = handle
        .start_channel_recovery(restored, config, deadline())
        .unwrap();
    let _first = receiver.recv(deadline()).await.unwrap();
    running.stop();
    let Outcome::Interrupted { session, error } = running.finish(deadline()).await.unwrap() else {
        panic!("interrupted history");
    };
    assert!(matches!(error, replay::Error::Stopped));
    let created = database
        .view()
        .unwrap()
        .location(initial.state.latest_signed().unwrap().1.hash())
        .unwrap()
        .unwrap();
    database
        .rollback(
            ae_chain::repository::rollback::Target::Micro(created),
            Default::default(),
        )
        .unwrap();
    let mut running = session.resume(deadline()).unwrap();
    let Outcome::Interrupted { session, error } = running.finish(deadline()).await.unwrap() else {
        panic!("changed branch");
    };
    assert!(matches!(error, replay::Error::SnapshotChanged), "{error:?}");
    assert_eq!(
        session.state().serialize(Default::default()).unwrap(),
        bytes
    );
}
