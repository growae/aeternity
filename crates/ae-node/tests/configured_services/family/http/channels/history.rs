use super::*;
use ae_node::channels::{
    history::{Error, History, Limits, Stop},
    watch,
};
use tokio::time::Instant;

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(10)
}
fn hashes(history: History) -> Vec<Hash256> {
    history
        .entries
        .into_iter()
        .map(|entry| entry.transaction)
        .collect()
}

async fn cancel_queued_page(h: &node::Handle, cursor: &mut ae_node::channels::history::Cursor) {
    use std::{future::Future, task::Poll};
    let importer = h.importer().unwrap();
    let capacity = importer.available();
    let (entered, ready) = tokio::sync::oneshot::channel();
    let (release, blocked) = std::sync::mpsc::sync_channel(1);
    // The importer's read executor has one worker. Keep it occupied while the
    // page is enqueued, so cancellation occurs before its result can arrive.
    let held = importer
        .service_work(1)
        .unwrap()
        .submit(move || {
            let _ = entered.send(());
            let _ = blocked.recv();
        })
        .unwrap();
    within(ready).await.unwrap();
    let mut page = Box::pin(cursor.next_page(Limits::default(), deadline()));
    std::future::poll_fn(|cx| {
        assert!(page.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    drop(page);
    release.send(()).unwrap();
    held.wait().await.unwrap();
    within(async {
        while importer.available() != capacity {
            tokio::task::yield_now().await;
        }
    })
    .await;
}

#[tokio::test]
async fn channel_history_reads_real_commits_preserves_order_and_follows_rollback_and_retirement() {
    let lab = Lab::new();
    let initiator = payer().public_key();
    let responder = responder().public_key();
    lab.write("alloc.json",serde_json::to_vec(&json!({api::encode(ApiType::AccountPubkey,initiator.as_ref()):1_000_000_000_000_000_000u64,api::encode(ApiType::AccountPubkey,responder.as_ref()):1_000_000_000_000_000_000u64})).unwrap());
    let prepared = prepare(lab.services("on_demand", json!({"dev_mode":true}), Default::default()));
    let db = prepared.configured().chain().database().clone();
    let channel = channel_id(initiator, Nonce::Number(&1.into()), responder).0;
    let create = signed(
        prepared.configured(),
        1,
        Operation::Create {
            initiator,
            initiator_amount: 1_000_000_000_000_000u64.into(),
            responder,
            responder_amount: 2_000_000_000_000_000u64.into(),
            reserve: 10.into(),
            lock_period: 20.into(),
            delegates: CreateDelegates::Separate {
                initiator: vec![],
                responder: vec![],
            },
            state_hash: [1; 32],
        },
    );
    let deposit = signed(
        prepared.configured(),
        2,
        Operation::Deposit {
            channel,
            from: initiator,
            amount: 7.into(),
            state_hash: [2; 32],
            round: 2.into(),
        },
    );
    let withdraw = signed(
        prepared.configured(),
        3,
        Operation::Withdraw {
            channel,
            to: initiator,
            amount: 3.into(),
            state_hash: [3; 32],
            round: 3.into(),
        },
    );
    let close = signed(
        prepared.configured(),
        4,
        Operation::CloseMutual {
            channel,
            from: Id::new(IdTag::Account, initiator.0),
            initiator_amount: 1_000_000_000_000_000u64.into(),
            responder_amount: 1_900_000_000_000_004u64.into(),
        },
    );
    let unrelated = transfer_with_nonce(prepared.configured(), 5);
    let mut running = prepared
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    assert!(
        h.channel_history(channel, Stop::Block(None), Limits::default(), deadline())
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    info::mine(&h, 1, Kind::Key).await;
    admit(&h, create.clone()).await;
    assert!(matches!(
        h.channel_history(
            channel,
            Stop::Transaction(create.hash()),
            Limits::default(),
            deadline()
        )
        .await,
        Err(Error::History(
            ae_chain::channel::history::Error::BadStopCondition
        ))
    ));
    info::mine(&h, 1, Kind::Micro).await;
    let create_block = db.view().unwrap().location(create.hash()).unwrap().unwrap();
    admit(&h, deposit.clone()).await;
    admit(&h, withdraw.clone()).await;
    info::mine(&h, 1, Kind::Micro).await;
    let update_block = db
        .view()
        .unwrap()
        .location(withdraw.hash())
        .unwrap()
        .unwrap();
    assert_eq!(
        db.view().unwrap().location(deposit.hash()).unwrap(),
        Some(update_block)
    );
    let snapshots = ae_storage::snapshots::Owner::current(&db).unwrap();
    let live_snapshots = snapshots.live_snapshots();
    let mut paging = h
        .channel_history_cursor(channel, Stop::Block(None), Default::default(), deadline())
        .await
        .unwrap();
    assert_eq!(paging.tip(), update_block);
    let anchor_revision = paging.revision();
    cancel_queued_page(&h, &mut paging).await;
    assert!(matches!(
        paging.next_page(Limits::default(), Instant::now()).await,
        Err(Error::Runtime(watch::Error::Timeout))
    ));
    let newest = paging
        .next_page(
            Limits {
                results: 1,
                ..Default::default()
            },
            deadline(),
        )
        .await
        .unwrap();
    assert_eq!(
        newest
            .entries
            .iter()
            .map(|e| e.transaction)
            .collect::<Vec<_>>(),
        vec![withdraw.hash()]
    );
    assert!(!newest.complete);
    assert_eq!(snapshots.live_snapshots(), live_snapshots);
    assert_eq!(
        hashes(
            h.channel_history(channel, Stop::Block(None), Limits::default(), deadline())
                .await
                .unwrap()
        ),
        vec![create.hash(), deposit.hash(), withdraw.hash()]
    );
    assert_eq!(
        hashes(
            h.channel_history(
                channel,
                Stop::Block(Some(create_block)),
                Limits::default(),
                deadline()
            )
            .await
            .unwrap()
        ),
        vec![deposit.hash(), withdraw.hash()]
    );
    assert_eq!(
        hashes(
            h.channel_history(
                channel,
                Stop::Transaction(deposit.hash()),
                Limits {
                    results: 1,
                    ..Default::default()
                },
                deadline()
            )
            .await
            .unwrap()
        ),
        vec![withdraw.hash()]
    );
    assert!(matches!(
        h.channel_history(
            channel,
            Stop::Block(None),
            Limits {
                results: 1,
                ..Default::default()
            },
            deadline()
        )
        .await,
        Err(Error::History(
            ae_chain::channel::history::Error::ResourceLimit
        ))
    ));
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
    admit(&h, unrelated.clone()).await;
    info::mine(&h, 1, Kind::Micro).await;
    let complete = h
        .channel_history(
            channel,
            Stop::Transaction(unrelated.hash()),
            Limits::default(),
            deadline(),
        )
        .await
        .unwrap();
    assert_eq!(
        hashes(complete),
        vec![create.hash(), deposit.hash(), withdraw.hash(), close.hash()]
    );
    let middle = paging
        .next_page(
            Limits {
                results: 1,
                ..Default::default()
            },
            deadline(),
        )
        .await
        .unwrap();
    let oldest = paging
        .next_page(
            Limits {
                results: 1,
                ..Default::default()
            },
            deadline(),
        )
        .await
        .unwrap();
    assert!(oldest.complete);
    assert!(paging.is_complete());
    for page in [&middle, &oldest] {
        assert_eq!(page.tip, update_block);
        assert_eq!(page.revision, anchor_revision);
    }
    assert_eq!(
        [oldest.entries, middle.entries, newest.entries]
            .concat()
            .iter()
            .map(|e| e.transaction)
            .collect::<Vec<_>>(),
        vec![create.hash(), deposit.hash(), withdraw.hash()]
    );
    assert_eq!(snapshots.live_snapshots(), live_snapshots);
    assert!(matches!(
        paging.next_page(Limits::default(), deadline()).await,
        Err(Error::History(ae_chain::channel::history::Error::Completed))
    ));
    let mut invalidated = h
        .channel_history_cursor(channel, Stop::Block(None), Default::default(), deadline())
        .await
        .unwrap();
    assert!(
        h.channel_history([99; 32], Stop::Block(None), Limits::default(), deadline())
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    db.rollback(
        ae_chain::repository::rollback::Target::Micro(update_block),
        Default::default(),
    )
    .unwrap();
    assert!(matches!(
        invalidated.next_page(Limits::default(), deadline()).await,
        Err(Error::History(
            ae_chain::channel::history::Error::SnapshotChanged
        ))
    ));
    let restored = h
        .channel_history(channel, Stop::Block(None), Limits::default(), deadline())
        .await
        .unwrap();
    assert_eq!(restored.tip, update_block);
    assert_eq!(
        hashes(restored),
        vec![create.hash(), deposit.hash(), withdraw.hash()]
    );
    assert!(matches!(
        h.channel_history(
            channel,
            Stop::Transaction(close.hash()),
            Limits::default(),
            deadline()
        )
        .await,
        Err(Error::History(
            ae_chain::channel::history::Error::BadStopCondition
        ))
    ));
    assert!(matches!(
        h.channel_history(
            channel,
            Stop::Block(None),
            Limits::default(),
            Instant::now()
        )
        .await,
        Err(Error::Runtime(watch::Error::Timeout))
    ));
    let mut retired = h
        .channel_history_cursor(channel, Stop::Block(None), Default::default(), deadline())
        .await
        .unwrap();
    assert!(running.shutdown().await.unwrap().status().joined);
    assert!(matches!(
        retired.next_page(Limits::default(), deadline()).await,
        Err(Error::Runtime(watch::Error::Unavailable))
    ));
    assert_eq!(snapshots.live_snapshots(), live_snapshots);
    assert!(matches!(
        h.channel_history(channel, Stop::Block(None), Limits::default(), deadline())
            .await,
        Err(Error::Runtime(watch::Error::Unavailable))
    ));
}
