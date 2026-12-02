use super::*;
use ae_chain::repository::Status;
use ae_node::channels::{
    history::{self, Limits},
    watcher::{Checkpoint, Request},
};

fn position(checkpoint: &Checkpoint) -> Status {
    Status {
        revision: checkpoint.revision(),
        tip: Some(checkpoint.tip()),
    }
}
fn allocate(lab: &Lab) {
    lab.write("alloc.json", serde_json::to_vec(&json!({
        api::encode(ApiType::AccountPubkey,payer().public_key().as_ref()):1_000_000_000_000_000_000u64,
        api::encode(ApiType::AccountPubkey,responder().public_key().as_ref()):1_000_000_000_000_000_000u64,
    })).unwrap());
}
fn transactions(open: &configured::Open) -> ([u8; 32], Vec<Arc<SignedTransaction<Transaction>>>) {
    let initiator = payer().public_key();
    let responder = responder().public_key();
    let channel = channel_id(initiator, Nonce::Number(&1.into()), responder).0;
    let mut transactions = vec![signed(
        open,
        1,
        Operation::Create {
            initiator,
            responder,
            initiator_amount: 1_000_000_000_000_000u64.into(),
            responder_amount: 2_000_000_000_000_000u64.into(),
            reserve: 10.into(),
            lock_period: 10.into(),
            delegates: CreateDelegates::Separate {
                initiator: vec![],
                responder: vec![],
            },
            state_hash: [1; 32],
        },
    )];
    for n in 2..=5 {
        transactions.push(signed(
            open,
            n,
            Operation::Deposit {
                channel,
                from: initiator,
                amount: 1.into(),
                state_hash: [n as u8; 32],
                round: n.into(),
            },
        ));
    }
    (channel, transactions)
}
async fn cancel_page(handle: &node::Handle, cursor: &mut history::Cursor) {
    use std::{future::Future, task::Poll};
    let importer = handle.importer().unwrap();
    let capacity = importer.available();
    let (entered, ready) = tokio::sync::oneshot::channel();
    let (release, blocked) = std::sync::mpsc::sync_channel(1);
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
async fn checkpoint_partitions_paged_gap_from_queued_live_transactions() {
    let lab = Lab::new();
    allocate(&lab);
    let prepared = prepare(lab.services("on_demand", json!({"dev_mode":true}), Default::default()));
    let db = prepared.configured().chain().database().clone();
    let (channel, txs) = transactions(prepared.configured());
    let running = prepared
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    // Start the worker before it has subscriptions or a native last_top.
    let mut client = h.watch_channels(deadline()).await.unwrap();
    mine(&h, Kind::Key).await;
    admit(&h, txs[0].clone()).await;
    mine(&h, Kind::Micro).await;
    let saved = db.view().unwrap().status();
    admit(&h, txs[1].clone()).await;
    admit(&h, txs[2].clone()).await;
    mine(&h, Kind::Micro).await;
    let expected = db.view().unwrap().status();
    let checkpoint = client
        .register_checkpoint(channel, vec![Request::Watch], deadline())
        .await
        .unwrap();
    assert_eq!(checkpoint.channel(), channel);
    assert_eq!(position(&checkpoint), expected);
    assert_eq!(
        db.view()
            .unwrap()
            .event(checkpoint.revision())
            .unwrap()
            .unwrap()
            .new_tip,
        checkpoint.tip()
    );
    silence(&mut client).await; // Registration itself does not emit an audit.
    for tx in &txs[3..] {
        mine(&h, Kind::Key).await;
        admit(&h, tx.clone()).await;
        mine(&h, Kind::Micro).await;
    }
    assert_ne!(db.view().unwrap().status(), expected);
    client.barrier(deadline()).await.unwrap();
    let snapshots = ae_storage::snapshots::Owner::current(&db).unwrap();
    let live_snapshots = snapshots.live_snapshots();
    let mut cursor = client
        .history_since(&checkpoint, saved, Default::default(), deadline())
        .await
        .unwrap();
    assert_eq!(cursor.tip(), checkpoint.tip());
    assert_eq!(cursor.revision(), checkpoint.revision());
    cancel_page(&h, &mut cursor).await;
    assert!(matches!(
        cursor.next_page(Limits::default(), Instant::now()).await,
        Err(history::Error::Runtime(
            ae_node::channels::watch::Error::Timeout
        ))
    ));
    let limits = Limits {
        blocks: 1,
        results: 1,
        ..Default::default()
    };
    let mut gap = std::collections::VecDeque::new();
    while !cursor.is_complete() {
        let page = cursor.next_page(limits, deadline()).await.unwrap();
        assert_eq!(
            (page.tip, page.revision),
            (checkpoint.tip(), checkpoint.revision())
        );
        for entry in page.entries.into_iter().rev() {
            gap.push_front(entry.transaction);
        }
    }
    assert_eq!(
        gap.into_iter().collect::<Vec<_>>(),
        vec![txs[1].hash(), txs[2].hash()]
    );
    assert_eq!(snapshots.live_snapshots(), live_snapshots);
    changed(&mut client, txs[3].hash(), 4).await;
    changed(&mut client, txs[4].hash(), 5).await;
    silence(&mut client).await;
    assert!(matches!(
        cursor.next_page(limits, deadline()).await,
        Err(history::Error::History(
            ae_chain::channel::history::Error::Completed
        ))
    ));
    assert!(running.shutdown().await.unwrap().status().joined);
}

#[tokio::test]
async fn checkpoint_rejects_unbound_revisions_rollbacks_and_foreign_registrations() {
    let lab = Lab::new();
    allocate(&lab);
    let prepared = prepare(lab.services("on_demand", json!({"dev_mode":true}), Default::default()));
    let db = prepared.configured().chain().database().clone();
    let (channel, txs) = transactions(prepared.configured());
    let running = prepared
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    mine(&h, Kind::Key).await;
    admit(&h, txs[0].clone()).await;
    mine(&h, Kind::Micro).await;
    let saved = db.view().unwrap().status();
    mine(&h, Kind::Key).await;
    admit(&h, txs[1].clone()).await;
    mine(&h, Kind::Micro).await;
    let mut client = h.watch_channels(deadline()).await.unwrap();
    let checkpoint = client
        .register_checkpoint(channel, vec![Request::Watch], deadline())
        .await
        .unwrap();
    for wrong in [
        Status {
            revision: 0,
            ..saved
        },
        Status {
            tip: Some(checkpoint.tip()),
            ..saved
        },
        Status {
            revision: checkpoint.revision() + 1,
            ..saved
        },
    ] {
        assert!(matches!(
            client
                .history_since(&checkpoint, wrong, Default::default(), deadline())
                .await,
            Err(history::Error::History(
                ae_chain::channel::history::Error::BadStopCondition
            ))
        ));
    }
    let mut foreign = h.watch_channels(deadline()).await.unwrap();
    foreign.register(channel, deadline()).await.unwrap();
    assert!(matches!(
        foreign
            .history_since(&checkpoint, saved, Default::default(), deadline())
            .await,
        Err(history::Error::Watcher(Error::Binding))
    ));
    drop(foreign);
    let mut cursor = client
        .history_since(&checkpoint, saved, Default::default(), deadline())
        .await
        .unwrap();
    db.rollback(
        ae_chain::repository::rollback::Target::Micro(saved.tip.unwrap()),
        Default::default(),
    )
    .unwrap();
    client.barrier(deadline()).await.unwrap();
    assert!(matches!(
        cursor.next_page(Limits::default(), deadline()).await,
        Err(history::Error::History(
            ae_chain::channel::history::Error::SnapshotChanged
        ))
    ));
    assert!(!cursor.is_complete());
    assert!(matches!(
        client
            .history_since(&checkpoint, saved, Default::default(), deadline())
            .await,
        Err(history::Error::History(
            ae_chain::channel::history::Error::SnapshotChanged
        ))
    ));
    drop(client);
    assert!(matches!(
        cursor.next_page(Limits::default(), deadline()).await,
        Err(history::Error::Watcher(Error::Unavailable))
    ));
    // A new registration can cover the valid branch after rollback.
    let mut replacement = h.watch_channels(deadline()).await.unwrap();
    let checkpoint = replacement
        .register_checkpoint(channel, vec![Request::Watch], deadline())
        .await
        .unwrap();
    assert_eq!(checkpoint.tip(), saved.tip.unwrap());
    assert!(checkpoint.revision() > saved.revision);
    let mut empty = replacement
        .history_since(&checkpoint, saved, Default::default(), deadline())
        .await
        .unwrap();
    let page = empty
        .next_page(Limits::default(), deadline())
        .await
        .unwrap();
    assert!(page.entries.is_empty() && page.complete);
    assert!(running.shutdown().await.unwrap().status().joined);
}

#[tokio::test]
async fn checkpoint_survives_cold_registration_and_releases_cancelled_registration() {
    let lab = Lab::new();
    let prepared = prepare(lab.services("on_demand", json!({"dev_mode":true}), Default::default()));
    let db = prepared.configured().chain().database().clone();
    let running = prepared
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    let initial = db.view().unwrap().status();
    let mut client = h.watch_channels(deadline()).await.unwrap();
    let checkpoint = client
        .register_checkpoint([91; 32], vec![Request::Watch], deadline())
        .await
        .unwrap();
    assert_eq!(position(&checkpoint), initial);
    let mut empty = client
        .history_since(&checkpoint, initial, Default::default(), deadline())
        .await
        .unwrap();
    assert!(
        empty
            .next_page(Limits::default(), deadline())
            .await
            .unwrap()
            .complete
    );
    mine(&h, Kind::Key).await;
    mine(&h, Kind::Key).await;
    client.barrier(deadline()).await.unwrap();
    let held = h
        .importer()
        .unwrap()
        .service_work_wait(128 << 20)
        .await
        .unwrap();
    db.rollback(
        ae_chain::repository::rollback::Target::Height(0),
        Default::default(),
    )
    .unwrap();
    // The worker is fenced behind the rollback's metadata read. Abandoning
    // this registration must not leave an invisible live subscription.
    assert!(matches!(
        client
            .register_checkpoint(
                [92; 32],
                vec![Request::Watch],
                Instant::now() + Duration::from_millis(10)
            )
            .await,
        Err(Error::Timeout)
    ));
    drop(held);
    client.barrier(deadline()).await.unwrap();
    let again = client
        .register_checkpoint([92; 32], vec![Request::Watch], deadline())
        .await
        .unwrap();
    assert_eq!(position(&again), db.view().unwrap().status());
    assert_eq!(h.channel_watch_count(), 2);
    let mut cursor = client
        .history_since(&again, initial, Default::default(), deadline())
        .await
        .unwrap();
    assert!(running.shutdown().await.unwrap().status().joined);
    assert!(matches!(
        cursor.next_page(Limits::default(), deadline()).await,
        Err(history::Error::Watcher(Error::Unavailable))
    ));
    drop(client);
    assert_eq!(h.channel_watch_count(), 0);
}
