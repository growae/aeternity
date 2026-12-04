use super::*;
use crate::channels::supervision::tests::{Node, deadline};
use tokio::time::timeout_at;

#[tokio::test]
async fn configured_listener_readiness_changes_wake_the_runtime_without_chain_activity() {
    let node = Node::start().await;
    let application = &node.handle.information.channel_services;
    let mut observer = node.handle.clone();
    let mut watcher = node.handle.watch_channels(deadline()).await.unwrap();
    assert!(observer.status().ready);
    let addr = application
        .0
        .manager
        .prepare_initial(&[("127.0.0.1:0".parse().unwrap(), 0)])
        .unwrap()[0];
    let status = timeout_at(deadline(), observer.changed())
        .await
        .unwrap()
        .unwrap();
    assert!(!status.ready);
    assert!(matches!(
        status.failure,
        Some(runtime::Error::Channels(Error::Listeners(
            manager::Error::Unavailable
        )))
    ));
    assert!(application.failure().is_none());
    assert!(node.handle.channel_work_ready());
    watcher.register([97; 32], deadline()).await.unwrap();
    watcher.barrier(deadline()).await.unwrap();
    application.0.manager.activate().unwrap();
    let status = timeout_at(deadline(), observer.changed())
        .await
        .unwrap()
        .unwrap();
    assert!(status.ready);
    assert!(status.failure.is_none());
    watcher.barrier(deadline()).await.unwrap();
    assert_eq!(
        application.status().unwrap().listeners.bindings[0].acceptors,
        0
    );
    drop(
        timeout_at(deadline(), TcpStream::connect(addr))
            .await
            .unwrap()
            .unwrap(),
    );
    drop(watcher);
    node.stop().await;
}

#[tokio::test]
async fn unexpected_listener_manager_closure_reports_failure_and_stops_the_parent() {
    let mut node = Node::start().await;
    let application = node.handle.information.channel_services.clone();
    let addr = application
        .0
        .manager
        .pin("127.0.0.1:0".parse().unwrap())
        .unwrap();
    let old = application.0.manager.handle().acquire(addr).unwrap();
    application.0.manager.close();
    assert!(!node.handle.status().ready);
    assert!(!node.handle.status().joined);
    old.closed().await;
    assert!(!old.is_live());
    drop(old);
    // No request_shutdown call: the existing application owner must propagate
    // this actual manager loss and stop the node autonomously.
    let exit = timeout_at(deadline(), node.running.take().unwrap().wait())
        .await
        .unwrap()
        .unwrap();
    assert!(exit.status().joined);
    assert!(matches!(
        exit.status().failure,
        Some(runtime::Error::Channels(Error::Listeners(
            manager::Error::Closed
        )))
    ));
    assert!(application.status().unwrap().joined);
}

#[tokio::test]
async fn requested_shutdown_with_configured_listeners_is_not_reported_as_failure() {
    let mut node = Node::start().await;
    node.handle
        .information
        .channel_services
        .0
        .manager
        .pin("127.0.0.1:0".parse().unwrap())
        .unwrap();
    let exit = timeout_at(deadline(), node.running.take().unwrap().shutdown())
        .await
        .unwrap()
        .unwrap();
    assert!(exit.status().joined);
    assert!(exit.status().failure.is_none());
}
