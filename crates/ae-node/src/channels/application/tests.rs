use super::*;
use crate::channels::supervision::tests::{Node, deadline};
use tokio::time::timeout_at;

#[cfg(feature = "test-support")]
mod listener_faults;
#[cfg(unix)]
mod recording;
#[cfg(unix)]
mod socket_cleanup;
mod task_loss;

impl Handle {
    pub(in crate::channels) fn reserve_responder_listener(&self) -> manager::Lease {
        let settings = &self.0.settings;
        settings
            .listeners
            .acquire(std::net::SocketAddr::new(settings.bind, 0))
            .expect("reserve an ephemeral channel listener")
    }
}

#[derive(Default)]
pub(super) struct TaskControl(Mutex<TaskState>);
#[derive(Default)]
struct TaskState {
    polls: usize,
    panic_next: bool,
    paused: bool,
    waker: Option<std::task::Waker>,
}
impl TaskControl {
    #[cfg(feature = "test-support")]
    fn pause(&self) {
        self.0.lock().unwrap().paused = true;
    }
    #[cfg(feature = "test-support")]
    fn resume(&self) {
        let waker = {
            let mut state = self.0.lock().unwrap();
            state.paused = false;
            state.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }
    fn panic_next(&self) {
        let waker = {
            let mut state = self.0.lock().unwrap();
            state.panic_next = true;
            state.waker.take()
        };
        waker.expect("supervisor already polled").wake();
    }
    pub(super) fn finished(&self) {
        self.0.lock().unwrap().waker.take();
    }
}
pub(super) async fn observe_task(shared: Arc<Shared>, task: impl std::future::Future<Output = ()>) {
    let mut task = std::pin::pin!(task);
    std::future::poll_fn(|cx| {
        let (panic, paused) = {
            let mut state = shared.task_control.0.lock().unwrap();
            state.polls += 1;
            state.waker = Some(cx.waker().clone());
            (state.panic_next, state.paused)
        };
        // The test panics in the actual spawned task, outside bookkeeping locks.
        // Production builds have neither this wrapper nor a fault injection API.
        assert!(!panic, "injected channel supervising task panic");
        if paused {
            return std::task::Poll::Pending;
        }
        task.as_mut().poll(cx)
    })
    .await;
}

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

#[tokio::test]
async fn unexpected_admission_closure_wakes_observers_and_stops_the_parent() {
    let mut node = Node::start().await;
    let application = node.handle.information.channel_services.clone();
    let mut observer = node.handle.clone();
    let owner = application.0.settings.admission.admit_returning().unwrap();
    let address = application
        .0
        .manager
        .pin("127.0.0.1:0".parse().unwrap())
        .unwrap();
    let listener = application.0.manager.handle().acquire(address).unwrap();
    // The tiny node polls its base status periodically. Check a fresh channel
    // subscription directly so those unrelated wakes cannot satisfy this test.
    let mut updates = application.subscribe();
    assert!(!updates.listeners.has_changed().unwrap());
    assert!(!updates.admission.has_changed().unwrap());
    assert!(observer.status().ready);
    application.0.settings.admission.close();
    assert!(!updates.listeners.has_changed().unwrap());
    assert!(updates.admission.has_changed().unwrap());
    timeout_at(deadline(), updates.changed())
        .await
        .unwrap()
        .unwrap();
    assert!(!updates.admission.has_changed().unwrap());
    assert!(!node.handle.status().ready);
    assert!(!node.handle.channel_work_ready());
    let status = timeout_at(deadline(), observer.changed())
        .await
        .unwrap()
        .unwrap();
    assert!(!status.ready);
    assert!(matches!(
        status.failure,
        Some(runtime::Error::Channels(Error::Admission(
            admission::Error::Closed
        )))
    ));
    assert!(!application.joined());
    timeout_at(deadline(), listener.closed()).await.unwrap();
    assert!(!listener.is_live());
    assert_eq!(application.status().unwrap().admitted, 1);
    drop(listener);
    assert!(!application.joined());
    drop(owner);
    // There is no explicit shutdown request: the permanent admission failure
    // itself must cause the parent to exit and retain the failure reason.
    let exit = timeout_at(deadline(), node.running.take().unwrap().wait())
        .await
        .unwrap()
        .unwrap();
    assert!(exit.status().joined);
    assert!(matches!(
        exit.status().failure,
        Some(runtime::Error::Channels(Error::Admission(
            admission::Error::Closed
        )))
    ));
    assert!(application.joined());
    assert!(application.status().unwrap().joined);
}

#[tokio::test]
async fn temporary_client_panic_releases_admission_and_keeps_the_node_healthy() {
    let node = Node::start().await;
    let application = node.handle.information.channel_services.clone();
    let admission = application.0.settings.admission.clone();
    let task = tokio::spawn(async move {
        let _owner = admission.admit_new().unwrap();
        panic!("temporary client failed after registration");
    });
    assert!(task.await.unwrap_err().is_panic());
    assert_eq!(application.0.settings.admission.admitted(), Ok(0));
    assert!(node.handle.status().ready);
    assert!(node.handle.status().failure.is_none());
    drop(application.0.settings.admission.admit_new().unwrap());
    node.stop().await;
}
