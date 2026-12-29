use super::*;
use crate::admin::TransitionRequest;
use crate::configuration::resolution::ApplicationMode::{Maintenance, Offline};
use std::time::Duration;
use tokio::{net::UnixStream, time::advance};

const WAIT: Duration = Duration::from_secs(3600);

fn submit(
    modes: &Modes,
    stopped: &watch::Receiver<bool>,
) -> Result<(UnixStream, Waiter), Response> {
    let (socket, client) = UnixStream::pair().unwrap();
    let arguments = RollbackArguments::parse(&["--height=-2", "-b", "deferred", "-w"]).unwrap();
    let waiter = modes.submit_database(
        DatabaseCommand::Rollback(arguments),
        stopped,
        socket.into_split().0,
        Instant::now() + WAIT,
    )?;
    Ok((client, waiter))
}

async fn claim(modes: &Modes) -> RollbackRequest {
    match modes.next_transition().await.unwrap() {
        TransitionRequest::Rollback(ticket) => ticket,
        _ => panic!("expected rollback"),
    }
}

#[tokio::test(start_paused = true)]
async fn owner_drains_without_retaining_a_generation_or_allowing_a_superseding_switch() {
    fn assert_send<T: Send>() {}
    assert_send::<RollbackRequest>();
    let modes = Modes::new(Offline);
    let (retire, stopped) = watch::channel(false);
    let (_client, wait) = submit(&modes, &stopped).unwrap();
    assert_eq!(modes.selected(), Offline);
    assert!(modes.select(Maintenance).is_err());
    assert!(submit(&modes, &stopped).is_err());
    let request = claim(&modes).await;
    let args = request.arguments();
    assert_eq!(args.height, Some((-2).into()));
    assert_eq!(args.hash.as_deref(), Some("deferred"));
    assert!(args.whitelist);
    assert_eq!(modes.selected(), Offline);
    modes.suspend();
    retire.send_replace(true);
    drop(stopped);
    assert_eq!(retire.receiver_count(), 0);
    advance(Duration::from_secs(120)).await;
    assert_eq!(modes.selected(), Maintenance);
    assert!(request.is_open());
    assert!(modes.select(Offline).is_err());
    modes.resume();
    assert_eq!(modes.selected(), Offline);
    assert!(modes.select(Maintenance).is_err());
    let text = "Rollback complete\nMode restored\n";
    request.finish(Ok(text.into()));
    assert_eq!(wait.wait().await, Response::ok(text.into()));

    let (_fresh, stopped) = watch::channel(false);
    let mut switch = modes.select(Maintenance).unwrap().unwrap();
    assert!(submit(&modes, &stopped).is_err());
    let owner = modes.next().await.unwrap();
    assert!(submit(&modes, &stopped).is_err());
    assert!(owner.finish(Maintenance).is_none());
    switch.changed().await.unwrap();
    assert_eq!(*switch.borrow(), Some(true));
    let (_client, wait) = submit(&modes, &stopped).unwrap();
    claim(&modes)
        .await
        .finish(Err("Rejected by selector\n".into()));
    assert_eq!(wait.wait().await, Response::error("Rejected by selector"));
}

#[tokio::test(start_paused = true)]
async fn reload_rejects_queued_stale_and_detached_requests_without_disturbing_a_new_caller() {
    let modes = Modes::new(Offline);
    let (retire, old) = watch::channel(false);
    let (_client, stale) = submit(&modes, &old).unwrap();
    modes.suspend();
    assert_eq!(modes.selected(), Offline);
    assert!(submit(&modes, &old).is_err());
    retire.send_replace(true);
    modes.resume();
    assert!(submit(&modes, &old).is_err());
    let (_retire, fresh) = watch::channel(false);
    let (_client, wait) = submit(&modes, &fresh).unwrap();
    assert_eq!(stale.wait().await, rejected(false));
    let ticket = claim(&modes).await;
    assert!(ticket.is_open());
    drop(ticket);
    assert_eq!(wait.wait().await, uncertain(false));
    assert!(modes.select(Offline).unwrap().is_none());
}

#[tokio::test(start_paused = true)]
async fn close_and_expiry_distinguish_unclaimed_work_from_an_uncertain_result() {
    let (_retire, stopped) = watch::channel(false);
    for close in [true, false] {
        for claimed in [true, false] {
            let modes = Modes::new(Offline);
            let (_client, wait) = submit(&modes, &stopped).unwrap();
            let ticket = if claimed {
                Some(claim(&modes).await)
            } else {
                None
            };
            if close {
                modes.close();
                assert!(modes.next_transition().await.is_none());
            } else {
                advance(WAIT).await;
            }
            if let Some(ticket) = ticket {
                assert!(!ticket.is_open());
                assert_eq!(wait.wait().await, uncertain(false));
                assert!(modes.select(Offline).is_err());
                ticket.finish(Ok("late".into()));
            } else {
                assert_eq!(wait.wait().await, rejected(false));
            }
            assert_eq!(modes.select(Offline).is_err(), close);
        }
    }
}

#[tokio::test]
async fn disconnect_cancels_unclaimed_work_and_keeps_a_claimed_slot_exclusive_until_return() {
    let modes = Modes::new(Offline);
    let (_retire, stopped) = watch::channel(false);
    let (client, wait) = submit(&modes, &stopped).unwrap();
    drop(client);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), wait.wait())
            .await
            .unwrap(),
        rejected(false)
    );
    let (client, wait) = submit(&modes, &stopped).unwrap();
    let owner = claim(&modes).await;
    drop(client);
    tokio::time::timeout(Duration::from_secs(2), owner.call.client.readable())
        .await
        .unwrap()
        .unwrap();
    assert!(!owner.is_open());
    assert_eq!(wait.wait().await, uncertain(false));
    assert!(submit(&modes, &stopped).is_err());
    drop(owner);
    let (_client, wait) = submit(&modes, &stopped).unwrap();
    drop(wait);
    assert!(modes.select(Offline).unwrap().is_none());
}

#[tokio::test(start_paused = true)]
async fn an_unpolled_waiter_cannot_authorize_late_dispatch_or_a_legacy_mode_owner() {
    let modes = Modes::new(Offline);
    let (_retire, stopped) = watch::channel(false);
    let (_first, expired) = submit(&modes, &stopped).unwrap();
    advance(WAIT).await;
    assert!(
        tokio::time::timeout(Duration::from_secs(1), modes.next_transition())
            .await
            .is_err()
    );
    assert_eq!(expired.wait().await, rejected(false));
    let (_second, pending) = submit(&modes, &stopped).unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(1), modes.next())
            .await
            .is_err()
    );
    assert_eq!(
        pending.wait().await,
        Response::error("Rollback owner unavailable")
    );
    assert!(modes.select(Offline).unwrap().is_none());
}

#[tokio::test(start_paused = true)]
async fn migration_excludes_rollbacks_and_switches_even_if_its_waiter_leaves() {
    let modes = Modes::new(Offline);
    let (_, stopped) = watch::channel(false);
    let (socket, client) = UnixStream::pair().unwrap();
    let waiter = modes
        .submit_database(
            DatabaseCommand::Migrate { silent: true },
            &stopped,
            socket.into_split().0,
            Instant::now() + WAIT,
        )
        .unwrap();
    assert!(modes.select(Maintenance).is_err());
    assert!(submit(&modes, &stopped).is_err());
    let TransitionRequest::Migrate(ticket) = modes.next_transition().await.unwrap() else {
        panic!()
    };
    assert!(ticket.silent() && ticket.is_open());
    ticket.mode(Offline, Maintenance);
    modes.suspend();
    assert_eq!(modes.selected(), Maintenance);
    ticket.mode(Maintenance, Offline);
    assert_eq!(modes.selected(), Offline);
    ticket.mode(Maintenance, Maintenance);
    modes.resume();
    drop(client);
    assert_eq!(waiter.wait().await, uncertain(true));
    assert!(!ticket.is_open());
    assert!(modes.select(Offline).is_err());
    assert!(submit(&modes, &stopped).is_err());
    ticket.finish(Err("not_rocksdb".into()));
    assert_eq!(modes.selected(), Maintenance);
    assert!(submit(&modes, &stopped).is_ok());
}

#[tokio::test(start_paused = true)]
async fn unclaimed_migration_cannot_cross_a_generation_boundary() {
    let modes = Modes::new(Offline);
    let (_retire, stopped) = watch::channel(false);
    let (socket, _client) = UnixStream::pair().unwrap();
    let waiter = modes
        .submit_database(
            DatabaseCommand::Migrate { silent: false },
            &stopped,
            socket.into_split().0,
            Instant::now() + WAIT,
        )
        .unwrap();
    modes.suspend();
    assert_eq!(waiter.wait().await, rejected(true));
    modes.resume();
    assert_eq!(modes.selected(), Offline);
    assert!(submit(&modes, &stopped).is_ok());
}
