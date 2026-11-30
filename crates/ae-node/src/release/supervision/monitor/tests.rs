use super::*;
use crate::test_socket as socket;
#[tokio::test]
async fn monitor_checks_identity_counts_ready_edges_and_notifies_parent_loss() {
    let directory = socket::Directory::new();
    let path = directory.path();
    let (state, task) = observe(
        Bound::bind(&path).unwrap(),
        std::process::id(),
        Duration::from_secs(1),
    );
    let node = Node::connect(&path).await.unwrap();
    let mut lost = node.loss();
    node.ready().await.unwrap();
    node.ready().await.unwrap();
    tokio::time::timeout(Duration::from_secs(1), async {
        while state.borrow().ready != 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    task.abort();
    let _ = task.await;
    tokio::time::timeout(Duration::from_secs(1), async {
        while !*lost.borrow_and_update() {
            lost.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    node.finish(false).await.unwrap();
    for wrong in ["build", "pid", "header", "event"] {
        let (_state, task) = observe(
            Bound::bind(&path).unwrap(),
            std::process::id(),
            Duration::from_secs(1),
        );
        let mut client = UnixStream::connect(&path).await.unwrap();
        client
            .write_all(if wrong == "header" { b"BAD!" } else { HEADER })
            .await
            .unwrap();
        client
            .write_all(if wrong == "build" {
                &[b'0'; 64]
            } else {
                crate::release::BUILD.as_bytes()
            })
            .await
            .unwrap();
        client
            .write_u32(if wrong == "pid" {
                std::process::id() + 1
            } else {
                std::process::id()
            })
            .await
            .unwrap();
        if wrong == "event" {
            assert_eq!(client.read_u8().await.unwrap(), 1);
            client.write_u8(b'?').await.unwrap();
        }
        assert!(task.await.unwrap().is_err());
    }
}
