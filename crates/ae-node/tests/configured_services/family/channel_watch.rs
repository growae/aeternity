use super::*;
use ae_node::channels::watch::{Error, Limits, Request, Tag};
use tokio::time::{Instant, timeout};

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(10)
}
fn request(transaction: Hash256, minimum: u64) -> Request {
    Request {
        channel: [7; 32],
        transaction,
        minimum_depth: minimum.into(),
        tag: Tag::Funding,
    }
}
async fn blocks(handle: &node::Handle, count: i64, kind: Kind) {
    let done = handle
        .commands()
        .unwrap()
        .client
        .submit(Command::Blocks { count, kind })
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert!(done.result.as_ref().unwrap().command.result.is_ok());
}

#[tokio::test]
async fn channel_depth_watches_use_real_node_commits_and_release_completed_registrations() {
    let lab = Lab::new();
    let prepared = prepare(lab.services("on_demand", json!({"dev_mode":true}), Default::default()));
    let db = prepared.configured().chain().database().clone();
    let tx = transfer(prepared.configured());
    let mut running = prepared
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut handle = running.handle();
    ready(&mut handle).await;
    let mut server = running
        .listen_http(ae_node::http::Config {
            listen: ([127, 0, 0, 1], 0).into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let limits = Limits {
        poll: Duration::ZERO,
        ..Default::default()
    };
    assert!(matches!(
        handle
            .watch_channel_transaction(request(tx.hash(), 0), limits, deadline())
            .await,
        Err(Error::Configuration)
    ));
    assert!(matches!(
        handle
            .watch_channel_transaction(request(tx.hash(), 0), Limits::default(), Instant::now())
            .await,
        Err(Error::Timeout)
    ));
    let limits = Limits {
        reads: ae_chain::repository::point::Limits {
            reads: 0,
            ..Default::default()
        },
        ..Default::default()
    };
    assert!(matches!(
        handle
            .watch_channel_transaction(request(tx.hash(), 0), limits, deadline())
            .await,
        Err(Error::Repository(
            ae_chain::repository::Error::ResourceLimit
        ))
    ));
    assert_eq!(handle.channel_watch_count(), 0);
    let pool = handle
        .pow()
        .unwrap()
        .workers()
        .unwrap()
        .bindings()
        .admission
        .current()
        .unwrap()
        .client;
    let mut zero = handle
        .watch_channel_transaction(request(tx.hash(), 0), Limits::default(), deadline())
        .await
        .unwrap();
    let mut deep = handle
        .watch_channel_transaction(request(tx.hash(), 3), Limits::default(), deadline())
        .await
        .unwrap();
    assert_eq!(handle.channel_watch_count(), 2);
    server.request_shutdown();
    timeout(Duration::from_secs(5), async {
        while !server.status().joined {
            server.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    // Both existing and newly registered watches remain usable when the HTTP
    // listener has stopped, as long as the chain itself is still running.
    let unused = handle
        .watch_channel_transaction(request(tx.hash(), 1), Limits::default(), deadline())
        .await
        .unwrap();
    drop(unused);
    assert_eq!(handle.channel_watch_count(), 2);
    assert!(matches!(
        zero.wait(Instant::now() + Duration::from_millis(10)).await,
        Err(Error::Timeout)
    ));
    pool.push(tx.clone(), ae_mempool::pool::Event::Created, false)
        .unwrap()
        .await
        .unwrap();
    assert!(matches!(
        zero.wait(Instant::now() + Duration::from_millis(10)).await,
        Err(Error::Timeout)
    ));
    blocks(&handle, 2, Kind::Any).await;
    let confirmed = zero.wait(deadline()).await.unwrap();
    assert_eq!(confirmed.request.channel, [7; 32]);
    assert_eq!(confirmed.request.tag, Tag::Funding);
    assert_eq!(confirmed.request.transaction, tx.hash());
    let included = db.view().unwrap().location(tx.hash()).unwrap().unwrap();
    assert_eq!(confirmed.observation.inclusion.unwrap().block, included);
    assert_eq!(handle.channel_watch_count(), 1);
    assert!(matches!(zero.wait(deadline()).await, Err(Error::Completed)));
    assert!(matches!(
        deep.wait(Instant::now() + Duration::from_millis(10)).await,
        Err(Error::Timeout)
    ));
    blocks(&handle, 3, Kind::Key).await;
    let confirmed = deep.wait(deadline()).await.unwrap();
    assert!(confirmed.depth >= 3.into());
    assert_eq!(
        confirmed.observation.height - confirmed.observation.inclusion.unwrap().height,
        confirmed.depth.to_u64().unwrap()
    );
    assert_eq!(handle.channel_watch_count(), 0);
    let exit = running.shutdown().await.unwrap();
    assert!(exit.status().joined);
}

#[tokio::test]
async fn channel_depth_watches_reconcile_rollback_cancel_waits_and_fence_node_retirement() {
    let lab = Lab::new();
    let prepared = prepare(lab.services("on_demand", json!({"dev_mode":true}), Default::default()));
    let db = prepared.configured().chain().database().clone();
    let tx = transfer(prepared.configured());
    let running = prepared
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut handle = running.handle();
    ready(&mut handle).await;
    let pool = handle
        .pow()
        .unwrap()
        .workers()
        .unwrap()
        .bindings()
        .admission
        .current()
        .unwrap()
        .client;
    pool.push(tx.clone(), ae_mempool::pool::Event::Created, false)
        .unwrap()
        .await
        .unwrap();
    blocks(&handle, 2, Kind::Any).await;
    let mut watch = handle
        .watch_channel_transaction(request(tx.hash(), 100), Limits::default(), deadline())
        .await
        .unwrap();
    assert!(watch.observation().inclusion.is_some());
    assert!(
        timeout(Duration::from_millis(10), watch.wait(deadline()))
            .await
            .is_err()
    );
    db.rollback(
        ae_chain::repository::rollback::Target::Height(0),
        Default::default(),
    )
    .unwrap();
    assert!(matches!(
        watch
            .wait(Instant::now() + Duration::from_millis(100))
            .await,
        Err(Error::Timeout)
    ));
    assert!(watch.observation().inclusion.is_none());
    assert_eq!(handle.channel_watch_count(), 1);
    drop(watch);
    assert_eq!(handle.channel_watch_count(), 0);
    let mut missing = handle
        .watch_channel_transaction(request(Hash256([55; 32]), 0), Limits::default(), deadline())
        .await
        .unwrap();
    let exit = running.shutdown().await.unwrap();
    assert!(exit.status().joined);
    assert!(matches!(
        missing.wait(deadline()).await,
        Err(Error::Unavailable)
    ));
    assert!(matches!(
        handle
            .watch_channel_transaction(request(tx.hash(), 0), Limits::default(), deadline())
            .await,
        Err(Error::Unavailable)
    ));
    drop(missing);
    assert_eq!(handle.channel_watch_count(), 0);
}
