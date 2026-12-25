use super::*;

#[test]
fn release_arguments_require_explicit_socket_and_bounded_timeout() {
    for action in ["ping", "pid", "stop", "restart", "reboot", "reload"] {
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
async fn rollback_write_admission_orders_stop_without_holding_the_lock_during_io() {
    for write_first in [false, true] {
        let mut owner = Owner::new();
        assert!(owner.begin_rollback().is_none());
        owner.ready().unwrap();
        let handle = owner.handle();
        let stale = owner.begin_rollback().unwrap();
        owner.finish_reload(ReloadResult::Rejected);
        let mut admission = owner.begin_rollback();
        assert!(!stale.admit());
        assert!(!owner.begin_mode_change() && owner.begin_rollback().is_none());
        assert_eq!(handle.request(Action::Reload).await["ok"], false);
        if write_first {
            assert!(admission.take().unwrap().admit());
            assert_eq!(handle.request(Action::Ping).await["phase"], "rolling_back");
        }
        let stop = handle.request(Action::Stop);
        tokio::pin!(stop);
        tokio::select! { biased;
            _=&mut stop=>panic!("owner has not acknowledged stop"),
            _=std::future::ready(())=>()
        }
        assert!(owner.is_stopping());
        if let Some(late) = admission {
            assert!(!late.admit());
        }
        owner.receive_stop().await;
        assert_eq!(stop.await["ok"], true);
        assert!(owner.begin_rollback().is_none());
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
    assert_eq!(handle.request(Action::Reboot).await["ok"], false);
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
    while owner.stops.is_empty() {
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
    assert_eq!(handle.request(Action::Reboot).await["ok"], false);
    owner.quiesce(false);
    assert_eq!(task.await.unwrap()["ok"], false);
    assert!(owner.requests.is_empty());
    assert_eq!(handle.request(Action::Restart).await["ok"], false);
    owner.close();
    assert!(owner.next().await.is_none());
}

#[tokio::test]
async fn reload_reply_waits_for_terminal_outcome_and_rejection_keeps_generation() {
    let mut owner = Owner::new();
    let handle = owner.handle();
    assert_eq!(handle.request(Action::Reload).await["ok"], false);
    owner.ready().unwrap();
    for result in [
        ReloadResult::Rejected,
        ReloadResult::Applied,
        ReloadResult::Recovered,
    ] {
        let waiting = handle.request(Action::Reload);
        tokio::pin!(waiting);
        tokio::select! {biased;_=waiting.as_mut()=>panic!("early reply"),_=tokio::task::yield_now()=>()}
        assert_eq!(owner.next().await, Some(Action::Reload));
        assert_eq!(handle.request(Action::Ping).await["phase"], "validating");
        assert_eq!(handle.request(Action::Restart).await["ok"], false);
        let generation = handle.request(Action::Pid).await["generation"]
            .as_u64()
            .unwrap();
        tokio::select! {biased;_=waiting.as_mut()=>panic!("reply before completion"),_=tokio::task::yield_now()=>()}
        if result != ReloadResult::Rejected {
            owner.reloading(result == ReloadResult::Recovered);
            owner.ready().unwrap();
        }
        owner.finish_reload(result);
        let response = waiting.await;
        assert_eq!(response["result"], result.name());
        assert_eq!(response["ok"], result == ReloadResult::Applied);
        assert_eq!(
            response["generation"],
            generation + u64::from(result != ReloadResult::Rejected)
        );
        assert_eq!(response["phase"], "ready");
    }
}

#[tokio::test]
async fn priority_stop_cancels_queued_and_active_transitions_without_resurrection() {
    for action in [Action::Restart, Action::Reload] {
        for accepted in [false, true] {
            let mut owner = Owner::new();
            owner.ready().unwrap();
            let handle = owner.handle();
            let transition = handle.request(action);
            tokio::pin!(transition);
            tokio::select! {biased;_=transition.as_mut()=>panic!("early reply"),_=tokio::task::yield_now()=>()}
            if accepted {
                assert_eq!(owner.next().await, Some(action));
            }
            let stop = handle.request(Action::Stop);
            tokio::pin!(stop);
            tokio::select! {biased;_=stop.as_mut()=>panic!("early stop reply"),_=tokio::task::yield_now()=>()}
            assert!(owner.is_stopping());
            assert_eq!(handle.request(Action::Stop).await["ok"], false);
            if accepted {
                owner.receive_stop().await;
            } else {
                assert_eq!(owner.next().await, Some(Action::Stop));
            }
            assert_eq!(stop.await["ok"], true);
            assert_eq!(
                transition.await["ok"],
                accepted && action == Action::Restart
            );
            assert!(owner.ready().is_err());
            owner.finish_reload(ReloadResult::Applied);
            assert_eq!(handle.request(Action::Ping).await["phase"], "stopping");
            assert_eq!(handle.request(Action::Restart).await["ok"], false);
        }
    }
}
