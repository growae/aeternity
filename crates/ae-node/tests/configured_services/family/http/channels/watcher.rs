use super::*;
use ae_node::channels::watcher::{Client, Error, Notification};
use tokio::time::Instant;
#[path = "watcher/cache.rs"]
mod cache;
#[path = "watcher/checkpoint.rs"]
mod checkpoint;
#[path = "watcher/funding.rs"]
mod funding;
#[path = "watcher/funding_service.rs"]
mod funding_service;
#[path = "watcher/scheduling.rs"]
mod scheduling;

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(20)
}
pub(super) async fn mine(h: &node::Handle, kind: Kind) {
    within(async {
        loop {
            // Ticket completion also reaches the root's bounded observation
            // queue. Consume those receipts before submitting another command.
            while h.try_output().is_some() {}
            match h.commands().unwrap().client.submit(Command::Blocks {
                count: 1,
                kind: kind.clone(),
            }) {
                Ok(ticket) => {
                    let done = ticket.wait().await.unwrap();
                    let report = done.result.as_ref().unwrap();
                    if matches!(
                        &report.command.result,
                        Err(ae_sync::chain::on_demand::control::Error::Host(
                            ae_sync::chain::on_demand::runtime::Error::AdmissionStart(
                                ae_sync::chain::Error::Busy
                            )
                        ))
                    ) {
                        // A completed ticket can precede the importer's release
                        // of its previous admission. Retry only before any block
                        // was produced, inside the existing bounded wait.
                        assert!(report.command.produced.is_empty());
                        tokio::task::yield_now().await;
                        continue;
                    }
                    assert!(
                        done.result.as_ref().unwrap().command.result.is_ok(),
                        "{done:?}"
                    );
                    break;
                }
                Err(rejected)
                    if rejected.error == ae_sync::chain::on_demand::service::Error::Busy =>
                {
                    tokio::task::yield_now().await;
                }
                Err(rejected) => panic!("{rejected:?}"),
            }
        }
    })
    .await;
}
async fn silence(client: &mut Client) {
    client.barrier(deadline()).await.unwrap();
    assert!(matches!(
        client
            .recv(Instant::now() + Duration::from_millis(10))
            .await,
        Err(Error::Timeout)
    ));
}
async fn changed(client: &mut Client, transaction: Hash256, round: u64) {
    let Notification::Change(change) = client.recv(deadline()).await.unwrap() else {
        panic!("change")
    };
    assert_eq!(change.transaction_hash(), transaction);
    assert_eq!(change.channel.round, round.into());
    assert_eq!(change.kind, ae_chain::channel::report::ChangeKind::Changed);
}

#[tokio::test]
async fn owned_watcher_replays_commits_bounds_slow_clients_and_audits_rollback() {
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
    let create = signed(
        prepared.configured(),
        1,
        Operation::Create {
            initiator,
            initiator_amount: 1_000_000_000_000_000u64.into(),
            responder,
            responder_amount: 2_000_000_000_000_000u64.into(),
            reserve: 10.into(),
            lock_period: 2.into(),
            delegates: CreateDelegates::Separate {
                initiator: vec![],
                responder: vec![],
            },
            state_hash: [1; 32],
        },
    );
    let deposits: Vec<_> = (2..=35)
        .map(|nonce| {
            signed(
                prepared.configured(),
                nonce,
                Operation::Deposit {
                    channel,
                    from: initiator,
                    amount: 1.into(),
                    state_hash: [nonce as u8; 32],
                    round: nonce.into(),
                },
            )
        })
        .collect();
    let close = signed(
        prepared.configured(),
        36,
        Operation::CloseMutual {
            channel,
            from: Id::new(IdTag::Account, initiator.0),
            initiator_amount: 1_000_000_000_000_000u64.into(),
            responder_amount: 1_900_000_000_000_034u64.into(),
        },
    );
    let mut running = prepared
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    let capacity = h.importer().unwrap().available();
    let mut fast = h.watch_channels(deadline()).await.unwrap();
    let mut slow = h.watch_channels(deadline()).await.unwrap();
    fast.register(channel, deadline()).await.unwrap();
    slow.register(channel, deadline()).await.unwrap();
    assert!(matches!(
        fast.register(channel, deadline()).await,
        Err(Error::AlreadyRegistered)
    ));
    assert_eq!(h.channel_watch_count(), 2);
    silence(&mut fast).await;
    mine(&h, Kind::Key).await;
    admit(&h, create.clone()).await;
    silence(&mut fast).await; // Mempool admission does not announce a chain change.
    mine(&h, Kind::Micro).await;
    changed(&mut fast, create.hash(), 1).await;
    let created = db.view().unwrap().location(create.hash()).unwrap().unwrap();
    // Closing HTTP must not close core watcher subscriptions.
    let mut http = running.listen_http(config()).await.unwrap();
    http.request_shutdown();
    within(async {
        while !http.status().joined {
            http.changed().await.unwrap();
        }
    })
    .await;
    for (i, deposit) in deposits.iter().enumerate() {
        mine(&h, Kind::Key).await;
        admit(&h, deposit.clone()).await;
        mine(&h, Kind::Micro).await;
        changed(&mut fast, deposit.hash(), i as u64 + 2).await;
    }
    assert!(matches!(slow.recv(deadline()).await, Err(Error::Capacity)));
    fast.barrier(deadline()).await.unwrap();
    assert_eq!(h.channel_watch_count(), 1);
    // Historical reads stay bound to an event's block when the tip advances.
    {
        let view = db.view().unwrap();
        let state = ae_chain::channel::Reader::new(&view, Default::default())
            .unwrap()
            .query_at(channel, created)
            .unwrap();
        assert_eq!(state.round, 1.into());
        let history = ae_chain::channel::history::read_from_block(
            &view,
            created,
            channel,
            None,
            Default::default(),
        )
        .unwrap();
        assert_eq!(
            history
                .entries
                .iter()
                .map(|e| e.transaction)
                .collect::<Vec<_>>(),
            vec![create.hash()]
        );
        let top = ae_chain::channel::report::replay::metadata(&view, created).unwrap();
        let replay = ae_chain::channel::report::replay::query(
            &view,
            view.status().revision,
            top,
            channel,
            Default::default(),
            vec![],
        )
        .unwrap();
        let Notification::Change(change) = &replay.notifications[0].0 else {
            panic!("historical change")
        };
        assert_eq!(change.channel.round, 1.into());
        assert_eq!(change.transaction_hash(), create.hash());
    }
    let mut late = h.watch_channels(deadline()).await.unwrap();
    late.register(channel, deadline()).await.unwrap();
    silence(&mut late).await; // Native registration does not emit an initial audit.
    admit(&h, close.clone()).await;
    mine(&h, Kind::Micro).await;
    for client in [&mut fast, &mut late] {
        let Notification::Closed {
            channel: got,
            report,
        } = client.recv(deadline()).await.unwrap()
        else {
            panic!("closed")
        };
        assert_eq!(got, channel);
        assert_eq!(report.fields.transaction_hash, close.hash());
        assert_eq!(report.transaction.encode(), close.encode());
        assert!(report.closed_at.is_none());
    }
    db.rollback(
        ae_chain::repository::rollback::Target::Micro(created),
        Default::default(),
    )
    .unwrap();
    changed(&mut fast, create.hash(), 1).await;
    changed(&mut late, create.hash(), 1).await;
    drop(late);
    fast.barrier(deadline()).await.unwrap();
    assert_eq!(h.channel_watch_count(), 1);
    assert_eq!(h.importer().unwrap().available(), capacity);
    let exit = running.shutdown().await.unwrap();
    assert!(exit.status().joined);
    assert!(fast.recv(deadline()).await.is_err());
    assert_eq!(h.channel_watch_count(), 0);
    assert!(h.watch_channels(deadline()).await.is_err());
}

#[tokio::test]
async fn cancelled_registration_and_abandoned_root_wait_release_owned_watchers() {
    use std::{future::Future, task::Poll};
    let lab = Lab::new();
    let prepared = prepare(lab.services("on_demand", json!({"dev_mode":true}), Default::default()));
    let running = prepared
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut h = running.handle();
    ready(&mut h).await;
    let mut client = h.watch_channels(deadline()).await.unwrap();
    let mut pending = Box::pin(client.register([7; 32], deadline()));
    std::future::poll_fn(|cx| {
        assert!(pending.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    drop(pending);
    client.barrier(deadline()).await.unwrap();
    assert_eq!(h.channel_watch_count(), 0);
    client.register([7; 32], deadline()).await.unwrap();
    assert_eq!(h.channel_watch_count(), 1);
    let mut wait = Box::pin(running.wait());
    std::future::poll_fn(|cx| {
        assert!(wait.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    drop(wait);
    within(async {
        while h.channel_watch_count() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(client.recv(deadline()).await.is_err());
    assert!(h.watch_channels(deadline()).await.is_err());
}
