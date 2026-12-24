use super::*;
use ae_chain::channel::report::replay;
use ae_sync::chain::on_demand::{control, runtime as demand};

async fn keys(parent: &runtime::Handle, count: usize) {
    let mut remaining = count;
    tokio::time::timeout_at(deadline(), async {
        while remaining != 0 {
            while parent.try_output().is_some() {}
            let ticket = match parent
                .commands()
                .unwrap()
                .client
                .submit(control::Command::Blocks {
                    count: remaining as i64,
                    kind: control::Kind::Key,
                }) {
                Ok(ticket) => ticket,
                Err(rejected)
                    if rejected.error == ae_sync::chain::on_demand::service::Error::Busy =>
                {
                    tokio::task::yield_now().await;
                    continue;
                }
                Err(error) => panic!("{error:?}"),
            };
            let done = ticket.wait().await.unwrap();
            let report = &done.result.as_ref().unwrap().command;
            assert!(report.produced.len() <= remaining);
            remaining -= report.produced.len();
            match &report.result {
                Ok(_) => assert_eq!(remaining, 0),
                Err(control::Error::Host(demand::Error::AdmissionStart(
                    ae_sync::chain::Error::Busy,
                ))) => {
                    tokio::task::yield_now().await;
                }
                error => panic!("{error:?}"),
            }
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn watcher_reads_old_open_and_closed_channels_and_reports_a_fresh_deposit() {
    let fixture = Fixture::new().await;
    let channels: Vec<_> = fixture.channels.keys().copied().collect();
    let (mut client, checkpoints) = fixture.client().await;
    let close = super::closed::closing(&fixture, channels[0], 3, false);
    admit(&fixture.node.handle, close.clone()).await;
    mine_kind(&fixture.node.handle, control::Kind::Micro).await;
    let closed_at = fixture.database().view().unwrap().status().tip.unwrap();
    let Notification::Closed { channel, report } = client.recv(deadline()).await.unwrap() else {
        panic!("close");
    };
    assert_eq!(channel, channels[0]);
    assert_eq!(report.transaction.encode(), close.encode());
    client.barrier(deadline()).await.unwrap();
    // Bound each setup command by the same deadline even on slower test hosts.
    const BATCH: usize = 64;
    for _ in 0..4096 / BATCH {
        keys(&fixture.node.handle, BATCH).await;
    }
    keys(&fixture.node.handle, 17).await;
    client.barrier(deadline()).await.unwrap();
    let database = fixture.database();
    let view = database.view().unwrap();
    let status = view.status();
    let top = replay::metadata(&view, status.tip.unwrap()).unwrap();
    assert_eq!(top.height, 4114);
    let importer = Arc::downgrade(&fixture.node.handle.importer().unwrap());
    for channel in [channels[0], [99; 32]] {
        let checks = std::sync::atomic::AtomicUsize::new(0);
        let resolved = read::resolve_status(
            &fixture.node.handle,
            &importer,
            read::Request {
                revision: status.revision,
                top,
                channel,
                index: Default::default(),
                events: vec![],
            },
            || {
                checks.fetch_add(1, Ordering::AcqRel);
                true
            },
        )
        .await
        .unwrap()
        .unwrap();
        assert!(resolved.status.is_none() && resolved.notifications.is_empty());
        // Construction and one completion page, irrespective of chain age.
        assert_eq!(checks.load(Ordering::Acquire), 4);
    }
    for (index, channel) in channels.iter().enumerate() {
        assert!(matches!(
            replay::query(
                &view,
                status.revision,
                top,
                *channel,
                Default::default(),
                vec![]
            ),
            Err(replay::Error::History(
                ae_chain::channel::history::Error::ResourceLimit
            ))
        ));
        let resolved = read::resolve(
            &fixture.node.handle,
            &importer,
            read::Request {
                revision: status.revision,
                top,
                channel: *channel,
                index: Default::default(),
                events: vec![],
            },
            || true,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(resolved.notifications.len(), 1);
        if index == 0 {
            assert!(resolved.status.is_none());
            let Notification::Closed { report, .. } = &resolved.notifications[0].0 else {
                panic!("closed audit");
            };
            assert_eq!(report.fields.block, closed_at);
            assert_eq!(report.fields.height, 1.into());
            assert_eq!(report.transaction.encode(), close.encode());
        } else {
            assert_eq!(
                resolved.status.unwrap().latest.unwrap().block,
                fixture.created
            );
        }
    }
    let capacity = fixture.node.handle.importer().unwrap().available();
    let checks = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let control = checks.clone();
    let cancelled = read::resolve(
        &fixture.node.handle,
        &importer,
        read::Request {
            revision: status.revision,
            top,
            channel: channels[1],
            index: Default::default(),
            events: vec![],
        },
        move || control.fetch_add(1, Ordering::AcqRel) < 4,
    )
    .await
    .unwrap();
    assert!(cancelled.is_none());
    assert_eq!(checks.load(Ordering::Acquire), 5);
    assert_eq!(
        fixture.node.handle.importer().unwrap().available(),
        capacity
    );
    drop(view);
    drop(database);
    let deposit = signed(
        &fixture.node.handle,
        &fixture.payer,
        &fixture.responder,
        4,
        Operation::Deposit {
            channel: channels[1],
            from: fixture.payer.public_key(),
            amount: 1.into(),
            state_hash: [29; 32],
            round: 2.into(),
        },
    );
    admit(&fixture.node.handle, deposit.clone()).await;
    mine_kind(&fixture.node.handle, control::Kind::Micro).await;
    let latest = fixture.database().view().unwrap().status().tip.unwrap();
    change(
        &mut client,
        channels[1],
        &Expected {
            transaction: deposit,
            state_hash: [29; 32],
        },
        2,
        latest,
    )
    .await;
    client.barrier(deadline()).await.unwrap();
    quiet(&mut client).await;
    drop((client, checkpoints));
    fixture.node.stop().await;
}
