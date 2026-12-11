use super::*;
use tokio::{net::TcpListener, task::AbortHandle};

fn abort_handle(node: &mut Node) -> AbortHandle {
    node.running
        .as_mut()
        .unwrap()
        .channel_supervisor()
        .1
        .as_ref()
        .unwrap()
        .abort_handle()
}
async fn until(mut check: impl FnMut() -> bool) {
    timeout_at(deadline(), async {
        while !check() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}
fn assert_failure(status: runtime::Status, expected: Option<Error>) {
    assert!(!status.ready);
    assert_eq!(
        status.failure.map(|error| match error {
            runtime::Error::Channels(error) => error,
            other => panic!("unexpected exit cause: {other:?}"),
        }),
        expected
    );
}

#[tokio::test]
async fn cancellation_before_the_first_poll_stops_the_parent_and_retains_the_cause() {
    // A current-thread runtime and synchronous launch guarantee this is the
    // original task before its first poll, not a replacement task or mock.
    let mut node = Node::launch();
    let application = node.handle.information.channel_services.clone();
    assert_eq!(application.0.task_control.0.lock().unwrap().polls, 0);
    abort_handle(&mut node).abort();
    until(|| application.0.watcher_done.load(Ordering::Acquire)).await;
    assert_eq!(application.0.task_control.0.lock().unwrap().polls, 0);
    assert_failure(node.handle.status(), Some(Error::SupervisorLost));
    let exit = timeout_at(deadline(), node.running.take().unwrap().wait())
        .await
        .unwrap()
        .unwrap();
    assert!(exit.status().joined);
    assert_failure(exit.status(), Some(Error::SupervisorLost));
    assert!(application.joined());
}

async fn loss_with_retained_resources(panic: bool) {
    let mut node = Node::start().await;
    let application = node.handle.information.channel_services.clone();
    until(|| application.0.task_control.0.lock().unwrap().polls > 0).await;
    let admission = application.0.settings.admission.admit_returning().unwrap();
    let address = application
        .0
        .manager
        .pin("127.0.0.1:0".parse().unwrap())
        .unwrap();
    let listener = application.0.manager.handle().acquire(address).unwrap();
    let job = application.0.jobs.handle().ask().await.unwrap();
    let mut updates = application.subscribe();
    let task = abort_handle(&mut node);
    if panic {
        application.0.task_control.panic_next();
    } else {
        task.abort();
    }
    until(|| task.is_finished()).await;
    let result = node
        .running
        .as_mut()
        .unwrap()
        .channel_supervisor()
        .1
        .take()
        .unwrap()
        .await
        .unwrap_err();
    assert_eq!(result.is_panic(), panic);
    assert_eq!(result.is_cancelled(), !panic);
    assert!(updates.admission.has_changed().unwrap());
    timeout_at(deadline(), updates.changed())
        .await
        .unwrap()
        .unwrap();
    assert_failure(node.handle.status(), Some(Error::SupervisorLost));
    assert!(!node.handle.channel_work_ready());
    assert_eq!(
        application.0.settings.admission.check(),
        Err(admission::Error::Closed)
    );
    assert!(application.0.jobs.handle().ask().await.is_err());
    timeout_at(deadline(), listener.closed()).await.unwrap();
    assert!(!listener.is_live());
    assert!(application.0.watcher_done.load(Ordering::Acquire));
    assert!(!application.joined());
    drop(listener);
    drop(admission);
    let wait = tokio::spawn(node.running.take().unwrap().wait());
    until(|| !node.handle.runtime_running()).await;
    assert_eq!(application.status().unwrap().jobs.active, 1);
    assert!(!application.joined());
    assert!(!wait.is_finished());
    drop(job);
    let exit = timeout_at(deadline(), wait)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(exit.status().joined);
    assert_failure(exit.status(), Some(Error::SupervisorLost));
    assert!(application.joined());
    assert!(application.0.task_control.0.lock().unwrap().waker.is_none());
    drop(TcpListener::bind(address).await.unwrap());
}

#[tokio::test]
async fn pending_supervisor_cancellation_closes_and_joins_owned_resources() {
    loss_with_retained_resources(false).await;
}

#[tokio::test]
async fn pending_supervisor_panic_closes_and_joins_owned_resources() {
    loss_with_retained_resources(true).await;
}

#[tokio::test]
async fn cancellation_after_requested_shutdown_keeps_a_clean_exit() {
    let mut node = Node::start().await;
    let application = node.handle.information.channel_services.clone();
    let job = application.0.jobs.handle().ask().await.unwrap();
    let task = abort_handle(&mut node);
    node.handle.request_shutdown();
    task.abort();
    until(|| task.is_finished()).await;
    assert!(application.failure().is_none());
    let wait = tokio::spawn(node.running.take().unwrap().wait());
    until(|| !node.handle.runtime_running()).await;
    assert!(!wait.is_finished());
    drop(job);
    let exit = timeout_at(deadline(), wait)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(exit.status().joined);
    assert_failure(exit.status(), None);
    assert!(application.joined());
}

#[tokio::test]
async fn cancellation_during_failure_cleanup_keeps_the_original_admission_cause() {
    let mut node = Node::start().await;
    let application = node.handle.information.channel_services.clone();
    let job = application.0.jobs.handle().ask().await.unwrap();
    application.0.settings.admission.close();
    until(|| application.failure().is_some()).await;
    assert_eq!(
        application.failure(),
        Some(Error::Admission(admission::Error::Closed))
    );
    assert!(!application.0.watcher_done.load(Ordering::Acquire));
    let task = abort_handle(&mut node);
    task.abort();
    until(|| task.is_finished()).await;
    drop(job);
    let exit = timeout_at(deadline(), node.running.take().unwrap().wait())
        .await
        .unwrap()
        .unwrap();
    assert!(exit.status().joined);
    assert_failure(
        exit.status(),
        Some(Error::Admission(admission::Error::Closed)),
    );
    assert!(application.joined());
}

#[tokio::test]
async fn dropping_the_runtime_owner_before_first_poll_is_an_intentional_stop() {
    let mut node = Node::launch();
    let application = node.handle.information.channel_services.clone();
    application.recording().start(Default::default()).unwrap();
    assert_eq!(application.0.task_control.0.lock().unwrap().polls, 0);
    drop(node.running.take());
    assert_eq!(
        application.recording().status()["completion"],
        "owner_dropped"
    );
    assert_eq!(application.recording().status()["state"], "stopped");
    until(|| application.joined()).await;
    assert_eq!(application.0.task_control.0.lock().unwrap().polls, 0);
    assert!(application.failure().is_none());
    // A later observed drain does not turn the earlier unjoined owner drop
    // into a join receipt in the retained recording.
    assert_eq!(
        application.recording().status()["completion"],
        "owner_dropped"
    );
}
