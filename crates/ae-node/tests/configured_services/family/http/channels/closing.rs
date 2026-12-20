use super::*;
use ae_chain::channel::closing::{Mode, Progress, Request, Status};
use ae_chain::channel::report::{ChangeKind, Key, Log, Previous};
use ae_execution::channels::state::{Initial, ProofKey, State};
use ae_node::channels::report as reports;
use ae_node::channels::{
    closing::{Error, Limits, Observation},
    watch,
};
use tokio::time::Instant;

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(10)
}
async fn observe(handle: &node::Handle, channel: [u8; 32]) -> Observation {
    handle
        .channel_closing_observation(channel, Limits::default(), deadline())
        .await
        .unwrap()
}
async fn audit(
    handle: &node::Handle,
    channel: [u8; 32],
    previous: Previous,
) -> reports::Observation {
    handle
        .channel_change_observation(channel, previous, Default::default(), deadline())
        .await
        .unwrap()
}

#[tokio::test]
async fn closing_observations_follow_real_solo_close_unlock_height_rollback_and_shutdown() {
    let lab = Lab::new();
    let initiator = payer().public_key();
    let responder = responder().public_key();
    lab.write(
        "alloc.json",
        serde_json::to_vec(&json!({
            api::encode(ApiType::AccountPubkey, initiator.as_ref()): 1_000_000_000_000_000_000u64,
            api::encode(ApiType::AccountPubkey, responder.as_ref()): 1_000_000_000_000_000_000u64
        }))
        .unwrap(),
    );
    let prepared = prepare(lab.services("on_demand", json!({"dev_mode":true}), Default::default()));
    let db = prepared.configured().chain().database().clone();
    let channel = channel_id(initiator, Nonce::Number(&1.into()), responder).0;
    let state = State::new(&Initial {
        initiator,
        responder,
        initiator_amount: 1_000_000_000_000_000u64.into(),
        responder_amount: 2_000_000_000_000_000u64.into(),
        push_amount: 0.into(),
    })
    .unwrap();
    let create = signed(
        prepared.configured(),
        1,
        Operation::Create {
            initiator,
            initiator_amount: state.balance(initiator).unwrap().unwrap(),
            responder,
            responder_amount: state.balance(responder).unwrap().unwrap(),
            reserve: 10.into(),
            lock_period: 2.into(),
            delegates: CreateDelegates::Separate {
                initiator: vec![],
                responder: vec![],
            },
            state_hash: state.hash().0,
        },
    );
    let close = ChannelTransaction::new(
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
    message.extend(close.encode());
    let close = Arc::new(SignedTransaction::new(
        Transaction::new(TransactionLeaf::Channel(Box::new(close))),
        vec![payer().sign(&message)],
    ));
    let mut running = prepared
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    assert_eq!(observe(&h, channel).await.status(), Status::Absent);
    assert!(audit(&h, channel, Previous::Unknown).await.status.is_none());
    info::mine(&h, 1, Kind::Key).await;
    admit(&h, create.clone()).await;
    assert!(audit(&h, channel, Previous::Unknown).await.status.is_none());
    info::mine(&h, 1, Kind::Micro).await;
    let active = observe(&h, channel).await;
    assert_eq!(active.status(), Status::Active);
    let opened = audit(&h, channel, Previous::Unknown).await.status.unwrap();
    let change = opened.change(channel).unwrap().unwrap();
    let mut oversized_previous = opened.version.clone();
    // Retained capacity, even with a short logical hash, belongs to the queued
    // job's input allowance. Reject it before reserving an executor job.
    oversized_previous.state_hash = Vec::with_capacity(8192);
    let mut small = reports::Limits::default();
    small.state.reads.read_bytes = 4096;
    let capacity = h.importer().unwrap().available();
    assert!(matches!(
        h.channel_change_observation(
            channel,
            Previous::Version(oversized_previous),
            small,
            deadline()
        )
        .await,
        Err(reports::Error::Runtime(watch::Error::Configuration))
    ));
    assert_eq!(h.importer().unwrap().available(), capacity);
    assert_eq!(change.kind, ChangeKind::Changed);
    assert_eq!(change.transaction_hash(), create.hash());
    assert_eq!(change.latest.transaction.encode(), create.encode());
    assert_eq!(change.latest.block, active.tip);
    let mut reports = Log::default();
    let report_key = Key { channel, client: 1 };
    assert!(
        reports
            .deliver(
                report_key.clone(),
                change.transaction_hash(),
                || Ok::<_, ()>(())
            )
            .unwrap()
    );
    let repeated = audit(&h, channel, Previous::Stored).await.status.unwrap();
    assert!(repeated.changed);
    assert!(
        !reports
            .deliver(
                report_key.clone(),
                repeated
                    .change(channel)
                    .unwrap()
                    .unwrap()
                    .transaction_hash(),
                || -> Result<(), ()> { panic!("duplicate") }
            )
            .unwrap()
    );
    let unchanged = audit(&h, channel, Previous::Version(opened.version))
        .await
        .status
        .unwrap();
    assert!(!unchanged.changed);
    assert!(unchanged.latest.is_none());
    assert_eq!(
        active.tip,
        db.view().unwrap().location(create.hash()).unwrap().unwrap()
    );
    // Closing the HTTP listener does not retire the core read service.
    let mut server = running.listen_http(config()).await.unwrap();
    server.request_shutdown();
    within(async {
        while !server.status().joined {
            server.changed().await.unwrap();
        }
    })
    .await;
    admit(&h, close.clone()).await;
    info::mine(&h, 1, Kind::Micro).await;
    let closed = observe(&h, channel).await;
    assert_eq!(
        closed.tip,
        db.view().unwrap().location(close.hash()).unwrap().unwrap()
    );
    assert!(closed.revision > active.revision);
    let closing = audit(&h, channel, Previous::Stored)
        .await
        .status
        .unwrap()
        .change(channel)
        .unwrap()
        .unwrap();
    assert_eq!(closing.kind, ChangeKind::Closing);
    // Historical lookups retain native ETS ordering at a shared height.
    // Runtime observations follow the latest effect on the observed branch.
    assert_eq!(active.height, closed.height);
    let indexed =
        ae_chain::channel::history::latest(&db.view().unwrap(), channel, Default::default())
            .unwrap()
            .unwrap()
            .entry;
    let selected_close = closed.tip > active.tip;
    let expected_block = if selected_close {
        closed.tip
    } else {
        active.tip
    };
    let expected_tx = if selected_close {
        close.hash()
    } else {
        create.hash()
    };
    assert_eq!(indexed.transaction, expected_tx);
    assert_eq!(indexed.block, expected_block);
    assert_eq!(closing.transaction_hash(), close.hash());
    assert_eq!(closing.latest.block, closed.tip);
    assert_eq!(closing.latest.transaction.encode(), close.encode());
    assert!(
        reports
            .deliver(
                report_key.clone(),
                closing.transaction_hash(),
                || Ok::<_, ()>(())
            )
            .unwrap()
    );
    let until = closed.height + 2;
    assert_eq!(
        closed.status(),
        Status::Locked {
            until: until.into()
        }
    );
    let mut close_request = Request::new(Mode::Close {
        minimum_depth: 1.into(),
    });
    let mut unlock_request = Request::new(Mode::Unlock);
    assert_eq!(
        close_request.check(&closed.height.into(), &closed.status()),
        Ok(Progress::Waiting {
            check_at: (until + 1).into()
        })
    );
    info::mine(&h, 2, Kind::Key).await;
    let boundary = observe(&h, channel).await;
    assert_eq!(boundary.height, until);
    let bounded = reports::Limits {
        blocks: 1,
        ..Default::default()
    };
    assert!(matches!(
        h.channel_change_observation(channel, Previous::Stored, bounded, deadline())
            .await,
        Err(reports::Error::Observation(
            ae_chain::channel::report::observation::Error::ResourceLimit
        ))
    ));
    let still_closing = audit(&h, channel, Previous::Stored).await;
    assert_eq!(still_closing.tip, boundary.tip);
    assert_ne!(still_closing.tip, closed.tip);
    assert_eq!(
        still_closing.status.unwrap().latest.unwrap().block,
        closed.tip
    );
    assert_eq!(
        unlock_request.check(&boundary.height.into(), &boundary.status()),
        Ok(Progress::Waiting {
            check_at: (until + 1).into()
        })
    );
    info::mine(&h, 1, Kind::Key).await;
    let unlocked = observe(&h, channel).await;
    assert_eq!(
        unlock_request.check(&unlocked.height.into(), &unlocked.status()),
        Ok(Progress::Unlocked)
    );
    assert_eq!(
        close_request.check(&unlocked.height.into(), &unlocked.status()),
        Ok(Progress::MinimumDepth)
    );
    assert!(matches!(
        h.channel_closing_observation(channel, Limits::default(), Instant::now())
            .await,
        Err(Error::Runtime(watch::Error::Timeout))
    ));
    let limits = Limits {
        reads: ae_chain::repository::point::Limits {
            read_bytes: 1,
            ..Default::default()
        },
        ..Default::default()
    };
    assert!(matches!(
        h.channel_closing_observation(channel, limits, deadline())
            .await,
        Err(Error::Channel(ae_chain::channel::Error::ResourceLimit))
    ));
    let limits = Limits {
        reads: ae_chain::repository::point::Limits {
            read_bytes: 0,
            ..Default::default()
        },
        ..Default::default()
    };
    assert!(matches!(
        h.channel_closing_observation(channel, limits, deadline())
            .await,
        Err(Error::Runtime(watch::Error::Configuration))
    ));
    db.rollback(
        ae_chain::repository::rollback::Target::Micro(active.tip),
        Default::default(),
    )
    .unwrap();
    let restored = observe(&h, channel).await;
    assert_eq!(restored.tip, active.tip);
    assert!(restored.revision > unlocked.revision);
    assert_eq!(restored.status(), Status::Active);
    let restored_report = audit(&h, channel, Previous::Stored)
        .await
        .status
        .unwrap()
        .change(channel)
        .unwrap()
        .unwrap();
    assert_eq!(restored_report.transaction_hash(), create.hash());
    assert_eq!(restored_report.kind, ChangeKind::Changed);
    assert_eq!(restored_report.latest.block, active.tip);
    assert!(
        reports
            .deliver(
                report_key,
                restored_report.transaction_hash(),
                || Ok::<_, ()>(())
            )
            .unwrap()
    );
    assert!(matches!(
        h.channel_change_observation(
            channel,
            Previous::Unknown,
            Default::default(),
            Instant::now()
        )
        .await,
        Err(reports::Error::Runtime(watch::Error::Timeout))
    ));
    assert_eq!(
        closed.status(),
        Status::Locked {
            until: until.into()
        }
    );
    assert!(running.shutdown().await.unwrap().status().joined);
    assert!(matches!(
        h.channel_change_observation(channel, Previous::Unknown, Default::default(), deadline())
            .await,
        Err(reports::Error::Runtime(watch::Error::Unavailable))
    ));
    assert!(matches!(
        h.channel_closing_observation(channel, Limits::default(), deadline())
            .await,
        Err(Error::Runtime(watch::Error::Unavailable))
    ));
}
