use super::*;

#[test]
fn release_arguments_require_explicit_socket_and_bounded_timeout() {
    for action in ["ping", "pid", "stop", "restart", "reboot"] {
        let args = Arguments::parse([action, "--socket", "node.sock"].map(Into::into)).unwrap();
        assert_eq!(args.action.name(), action);
        assert_eq!(args.timeout, Duration::from_secs(60));
        for timeout in ["0", "1", "60000"] {
            assert!(
                Arguments::parse([action, "--socket", "node.sock", "-t", timeout].map(Into::into))
                    .is_ok()
            );
        }
    }
    for arguments in [
        vec![],
        vec!["ping"],
        vec!["unknown", "--socket", "s"],
        vec!["ping", "--socket", ""],
        vec!["ping", "--socket", "s", "extra"],
        vec!["ping", "--socket", "s", "-t"],
        vec!["ping", "--socket", "s", "-t", "60001"],
        vec!["ping", "--socket", "s", "-t", "-1"],
        vec!["ping", "--socket", "s", "-t", "+1"],
        vec!["ping", "--socket", "s", "-t", "1.0"],
        vec!["ping", "--socket", "s", "-t", "1", "extra"],
    ] {
        assert!(Arguments::parse(arguments.into_iter().map(Into::into)).is_err());
    }
}

#[tokio::test]
async fn only_one_transition_is_accepted_and_disconnect_does_not_cancel_it() {
    let mut owner = Owner::new();
    owner.ready().unwrap();
    let handle = owner.handle();
    let waiting = handle.request(Action::Restart);
    tokio::pin!(waiting);
    tokio::select! { biased; _ = &mut waiting => panic!("acknowledged without owner"), _ = tokio::task::yield_now() => () }
    assert_eq!(handle.request(Action::Stop).await["ok"], false);
    assert_eq!(handle.request(Action::Ping).await["generation"], 1);
    assert_eq!(owner.next().await, Some(Action::Restart));
    assert_eq!(waiting.await["ok"], true);
    owner.quiesce(true);
    assert_eq!(handle.request(Action::Reboot).await["ok"], false);
    owner.ready().unwrap();
    let request = tokio::spawn({
        let handle = handle.clone();
        async move { handle.request(Action::Stop).await }
    });
    while owner.requests.is_empty() {
        tokio::task::yield_now().await;
    }
    request.abort();
    assert!(request.await.unwrap_err().is_cancelled());
    assert_eq!(owner.next().await, Some(Action::Stop));
    assert_eq!(handle.request(Action::Pid).await["generation"], 2);
    owner.close();
    assert_eq!(handle.request(Action::Ping).await["ok"], false);
}

#[tokio::test]
async fn startup_preserves_queued_transition_and_signal_rejects_unaccepted_work() {
    let mut owner = Owner::new();
    let handle = owner.handle();
    let task = tokio::spawn({
        let handle = handle.clone();
        async move { handle.request(Action::Restart).await }
    });
    while owner.requests.is_empty() {
        tokio::task::yield_now().await;
    }
    owner.ready().unwrap();
    assert_eq!(handle.request(Action::Stop).await["ok"], false);
    owner.quiesce(false);
    assert_eq!(task.await.unwrap()["ok"], false);
    assert!(owner.requests.is_empty());
    assert_eq!(handle.request(Action::Restart).await["ok"], false);
    owner.close();
    assert!(owner.next().await.is_none());
}
