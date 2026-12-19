use super::*;
use ApplicationMode::*;
use tokio::time::advance;

async fn register(
    modes: &Modes,
    target: ApplicationMode,
    ms: u64,
) -> tokio::task::JoinHandle<Response> {
    let modes = modes.clone();
    let (started, wait) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move {
        let request = modes.request(target, Duration::from_millis(ms));
        tokio::pin!(request);
        tokio::select! {
            biased;
            result = &mut request => return result,
            _ = std::future::ready(()) => (),
        }
        started.send(()).unwrap();
        request.await
    });
    wait.await.unwrap();
    task
}

#[tokio::test(start_paused = true)]
async fn short_waiters_and_disconnects_do_not_cancel_the_shared_selection() {
    let modes = Modes::new(Offline);
    let short = register(&modes, Maintenance, 400).await;
    let owner = modes.next().await.unwrap();
    assert_eq!(owner.target, Maintenance);
    let first = register(&modes, Maintenance, 5000).await;
    let second = register(&modes, Maintenance, 7000).await;
    let lost = register(&modes, Maintenance, 9000).await;
    lost.abort();
    assert!(lost.await.unwrap_err().is_cancelled());
    assert!(!modes.request(Maintenance, Duration::ZERO).await.success);
    advance(Duration::from_millis(401)).await;
    assert_eq!(
        short.await.unwrap().text,
        "TIMEOUT - Remaining: [{not_stopped,[aehttp,aemon]}]\n"
    );
    assert!(!first.is_finished() && !second.is_finished());
    assert!(owner.finish(Maintenance).is_none());
    assert!(first.await.unwrap().success && second.await.unwrap().success);
    assert!(!modes.request(Maintenance, Duration::ZERO).await.success);
    assert!(
        modes
            .request(Maintenance, Duration::from_millis(1))
            .await
            .success
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(1), modes.next())
            .await
            .is_err()
    );
}

#[tokio::test(start_paused = true)]
async fn superseding_selection_retains_prior_deadlines_until_the_latest_mode_settles() {
    let modes = Modes::new(Maintenance);
    assert!(!modes.request(Offline, Duration::ZERO).await.success);
    assert_eq!(modes.selected(), Offline);
    let owner = modes.next().await.unwrap();
    let short = register(&modes, Offline, 200).await;
    let long = register(&modes, Offline, 2000).await;
    advance(Duration::from_millis(180)).await;
    let last = register(&modes, Development, 5000).await;
    assert_eq!(modes.selected(), Development);
    advance(Duration::from_millis(21)).await;
    assert_eq!(
        short.await.unwrap().text,
        "TIMEOUT - Remaining: [{not_running,[aedevmode,aehttp]}]\n"
    );
    let next = owner.finish(Offline).unwrap();
    assert_eq!(next.target, Development);
    assert!(!long.is_finished() && !last.is_finished());
    assert!(next.finish(Development).is_none());
    assert!(long.await.unwrap().success && last.await.unwrap().success);
}

#[tokio::test(start_paused = true)]
async fn reversal_before_dispatch_rechecks_stability_at_the_first_deadline() {
    let modes = Modes::new(Development);
    let first = register(&modes, Maintenance, 5000).await;
    let reverse = register(&modes, Development, 300).await;
    assert_eq!(modes.selected(), Development);
    assert!(
        tokio::time::timeout(Duration::from_millis(299), modes.next())
            .await
            .is_err()
    );
    assert!(!first.is_finished() && !reverse.is_finished());
    advance(Duration::from_millis(2)).await;
    assert!(first.await.unwrap().success && reverse.await.unwrap().success);
}

#[tokio::test(start_paused = true)]
async fn failed_activation_recovery_and_shutdown_release_every_pending_caller() {
    let modes = Modes::new(Maintenance);
    for failure in 0..3 {
        let first = register(&modes, Normal, 5000).await;
        let second = register(&modes, Normal, 7000).await;
        let change = modes.next().await.unwrap();
        match failure {
            0 => assert!(change.finish(Maintenance).is_none()),
            1 => drop(change),
            _ => {
                modes.close();
                assert!(change.finish(Normal).is_none());
                assert!(modes.next().await.is_none());
            }
        }
        assert_eq!(modes.selected(), Maintenance);
        assert!(!first.await.unwrap().success && !second.await.unwrap().success);
    }
    assert!(
        !modes
            .request(Maintenance, Duration::from_secs(1))
            .await
            .success
    );
}

#[tokio::test(start_paused = true)]
async fn saturated_waiters_do_not_replace_the_selection_or_hide_status() {
    let modes = Modes::new(Normal);
    let mut clients = Vec::new();
    for _ in 0..CLIENTS - 2 {
        clients.push(register(&modes, Offline, 5000).await);
    }
    assert!(
        !modes
            .request(Maintenance, Duration::from_secs(1))
            .await
            .success
    );
    assert_eq!(modes.selected(), Offline);
    assert!(modes.next().await.unwrap().finish(Offline).is_none());
    for client in clients {
        assert!(client.await.unwrap().success);
    }
}

#[test]
fn pending_role_groups_match_the_twelve_original_directions() {
    let cases = [
        (
            Maintenance,
            Normal,
            "TIMEOUT - Remaining: [{not_running,[aehttp,aemon,aestratum,aesync]}]\n",
        ),
        (
            Normal,
            Offline,
            "TIMEOUT - Remaining: [{not_stopped,[aesync,aestratum]}]\n",
        ),
        (
            Offline,
            Development,
            "TIMEOUT - Remaining: [{not_running,[aedevmode]},{not_stopped,[aemon]}]\n",
        ),
        (
            Development,
            Normal,
            "TIMEOUT - Remaining: [{not_running,[aemon,aestratum,aesync]},\n                      {not_stopped,[aedevmode]}]\n",
        ),
        (
            Normal,
            Maintenance,
            "TIMEOUT - Remaining: [{not_stopped,[aesync,aehttp,aemon,aestratum]}]\n",
        ),
        (
            Maintenance,
            Offline,
            "TIMEOUT - Remaining: [{not_running,[aehttp,aemon]}]\n",
        ),
        (
            Offline,
            Normal,
            "TIMEOUT - Remaining: [{not_running,[aestratum,aesync]}]\n",
        ),
        (
            Normal,
            Development,
            "TIMEOUT - Remaining: [{not_running,[aedevmode]},\n                      {not_stopped,[aesync,aemon,aestratum]}]\n",
        ),
        (
            Development,
            Offline,
            "TIMEOUT - Remaining: [{not_running,[aemon]},{not_stopped,[aedevmode]}]\n",
        ),
        (
            Offline,
            Maintenance,
            "TIMEOUT - Remaining: [{not_stopped,[aehttp,aemon]}]\n",
        ),
        (
            Maintenance,
            Development,
            "TIMEOUT - Remaining: [{not_running,[aedevmode,aehttp]}]\n",
        ),
        (
            Development,
            Maintenance,
            "TIMEOUT - Remaining: [{not_stopped,[aehttp,aedevmode]}]\n",
        ),
    ];
    for (current, target, expected) in cases {
        let reply = outstanding(current, target);
        assert!(!reply.success);
        assert_eq!(reply.text, expected);
    }
}
