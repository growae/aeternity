use super::*;
use std::{
    os::unix::fs::DirBuilderExt,
    sync::atomic::{AtomicU64, Ordering},
};

struct Directory(PathBuf);
impl Directory {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = PathBuf::from(format!(
            "/tmp/ae-release-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&path)
            .unwrap();
        Self(path)
    }
    fn socket(&self) -> PathBuf {
        self.0.join("control.sock")
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[tokio::test]
async fn peer_user_authentication_survives_disconnect_before_accept() {
    let directory = Directory::new();
    let bound = Bound::bind(&directory.socket()).unwrap();
    let mut client = UnixStream::connect(directory.socket()).await.unwrap();
    write(&mut client, &serde_json::json!([1, "restart"]))
        .await
        .unwrap();
    drop(client);
    let (mut accepted, _) = bound.listener.accept().await.unwrap();
    assert_eq!(
        peer_uid(&accepted).unwrap(),
        rustix::process::geteuid().as_raw()
    );
    assert_eq!(
        read(&mut accepted).await.unwrap(),
        serde_json::json!([1, "restart"])
    );
}

#[tokio::test]
async fn malformed_frames_do_not_submit_work_and_stalled_clients_join() {
    let directory = Directory::new();
    let mut owner = Owner::new();
    owner.ready().unwrap();
    let server = Server::bind(&directory.socket(), owner.handle()).unwrap();
    for value in [
        serde_json::json!([1, "unknown"]),
        serde_json::json!([2, "stop"]),
        serde_json::json!([1, "stop", 0]),
        serde_json::json!({"stop":true}),
    ] {
        let mut client = UnixStream::connect(directory.socket()).await.unwrap();
        write(&mut client, &value).await.unwrap();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), client.read(&mut [0]))
                .await
                .unwrap()
                .unwrap(),
            0
        );
    }
    let mut large = UnixStream::connect(directory.socket()).await.unwrap();
    large.write_u32(FRAME as u32 + 1).await.unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), large.read(&mut [0]))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    assert!(owner.requests.is_empty());
    let mut stalled = UnixStream::connect(directory.socket()).await.unwrap();
    stalled.write_u8(0).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), server.join())
        .await
        .unwrap()
        .unwrap();
    assert!(!directory.socket().exists());
}

#[tokio::test]
async fn timeout_before_submission_does_nothing_and_later_timeout_retains_request() {
    let directory = Directory::new();
    let mut owner = Owner::new();
    owner.ready().unwrap();
    let server = Server::bind(&directory.socket(), owner.handle()).unwrap();
    let mut arguments = Arguments {
        action: Action::Restart,
        socket: directory.socket(),
        timeout: Duration::ZERO,
    };
    assert!(
        !request(&arguments)
            .await
            .unwrap_err()
            .to_string()
            .contains("outcome is unknown")
    );
    assert!(owner.requests.is_empty());
    arguments.timeout = Duration::from_millis(30);
    assert!(
        request(&arguments)
            .await
            .unwrap_err()
            .to_string()
            .contains("outcome is unknown")
    );
    assert_eq!(owner.requests.len(), 1);
    // A definite rejection must not be presented as an ambiguous mutation.
    assert!(
        !request(&arguments)
            .await
            .unwrap_err()
            .to_string()
            .contains("outcome is unknown")
    );
    assert_eq!(owner.next().await, Some(Action::Restart));
    owner.close();
    tokio::time::timeout(Duration::from_secs(2), server.join())
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn server_shutdown_does_not_wait_for_an_unpolled_owner() {
    let directory = Directory::new();
    let mut owner = Owner::new();
    let server = Server::bind(&directory.socket(), owner.handle()).unwrap();
    let mut client = UnixStream::connect(directory.socket()).await.unwrap();
    write(&mut client, &serde_json::json!([1, "restart"]))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while owner.requests.is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(2), server.join())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(owner.next().await, Some(Action::Restart));
    assert!(!directory.socket().exists());
}
