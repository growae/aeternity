use super::*;
use futures_util::FutureExt;

enum Attachment {
    Live,
    Cached,
}

async fn exercise(path: Attachment) {
    let live = matches!(path, Attachment::Live);
    let mut world = World::new(live).await;
    let h = world.running.handle();
    let key = api::decode_as(ApiType::Channel, &world.channel)
        .unwrap()
        .try_into()
        .unwrap();
    let responder = || {
        h.channel_by_role(key, Role::Responder)
            .unwrap()
            .map(|x| x.id)
    };
    let original = responder().unwrap();
    let port = h.channels().unwrap().listeners.bindings[0].address.port();
    if !live {
        world.leave().await;
        until(|| responder().is_none() && h.channels().unwrap().listeners.bindings.is_empty())
            .await;
    }

    // The runtime supplies the existing actors, cache and client registry.
    // This extra listener owns a separate queue and channel admission counter.
    let (manager, settings) = settings();
    let settings = Arc::new(settings);
    let owner = ws::jobs::Owner::new(
        ws::jobs::Policy {
            counter: Some(1.into()),
            max_size: Some(1.into()),
            ..Default::default()
        },
        Default::default(),
    )
    .unwrap();
    let jobs = owner.handle();
    let held = jobs.ask().await.unwrap();
    let config = Config {
        operation_timeout: Duration::from_secs(2),
        idle_timeout: Duration::from_secs(30),
        ..Default::default()
    };
    let (address, task) =
        queued_listener_with_config(h.clone(), settings.clone(), jobs.clone(), config).await;
    let mut replacement = connect(
        address,
        &returning(&world.channel, "responder", &world.b_token),
    )
    .await;
    waiting(&jobs, 1).await;

    // Wait longer than the operation budget but less than the idle timeout.
    // Resume real time before any peer traffic.
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(3)).await;
    tokio::task::yield_now().await;
    tokio::time::resume();
    assert!(!task.is_finished());
    assert_eq!((jobs.status().active, jobs.status().waiting), (1, 1));
    assert_eq!(settings.admission.admitted().unwrap(), 0);
    assert_eq!(responder(), live.then_some(original));
    let before = h.channels().unwrap();
    assert_eq!(before.websockets, if live { 2 } else { 0 });
    assert_eq!(before.admitted, before.websockets);
    if live {
        // The old frontend is still usable while its successor waits.
        ping(&mut world.b).await;
    }

    drop(held);
    let current = token(&next(&mut replacement).await);
    assert_eq!(jobs.status().waiting, 0);
    if live {
        assert_eq!(current, world.b_token);
        closed(&mut world.b).await;
        assert_eq!(responder(), Some(original));
        assert_eq!(settings.admission.admitted().unwrap(), 0);
        assert_eq!(jobs.status().active, 1);
    } else {
        // A cached responder acknowledges before its peer reconnects. Its
        // channel admission survives while the startup job is already free.
        assert_ne!(current, world.b_token);
        assert_eq!(settings.admission.admitted().unwrap(), 1);
        assert_eq!(jobs.status().active, 0);
        assert_eq!(h.channels().unwrap().websockets, 1);
        let cached = manager.snapshot().unwrap();
        assert_eq!(cached.bindings.len(), 1);
        assert!(cached.bindings[0].address.ip().is_loopback());
        assert_eq!(cached.bindings[0].address.port(), port);
    }
    world.b = replacement;
    if !live {
        world.a = connect(
            world.address,
            &returning(&world.channel, "initiator", &world.a_token),
        )
        .await;
        assert_ne!(token(&next(&mut world.a).await), world.a_token);
        event(&mut world.a, "channels.update").await;
        event(&mut world.b, "channels.update").await;
        assert_ne!(responder().unwrap(), original);
    }
    let attached = responder().unwrap();
    let status = h.channels().unwrap();
    assert_eq!(status.websockets, 2);
    assert_eq!(status.admitted + settings.admission.admitted().unwrap(), 2);
    assert_eq!((status.jobs.active, status.jobs.waiting), (0, 0));
    assert!(!task.is_finished());

    let successor = jobs.ask();
    tokio::pin!(successor);
    if live {
        assert!(successor.as_mut().now_or_never().is_none());
        assert_eq!(jobs.status().waiting, 1);
    } else {
        drop(
            timeout_at(deadline(), successor.as_mut())
                .await
                .unwrap()
                .unwrap(),
        );
        assert_eq!(jobs.status().active, 0);
    }
    messages::exchange(&mut world).await;
    world.update().await;
    assert_eq!(responder(), Some(attached));
    if live {
        assert_eq!((jobs.status().active, jobs.status().waiting), (1, 1));
        world.b.close(None).await.unwrap();
    } else {
        world.leave().await;
    }
    finish(task).await;
    if live {
        drop(
            timeout_at(deadline(), successor.as_mut())
                .await
                .unwrap()
                .unwrap(),
        );
        assert_eq!(h.channels().unwrap().websockets, 1);
        assert_eq!(responder(), Some(original));
    }
    assert_eq!((jobs.status().active, jobs.status().waiting), (0, 0));
    until(|| {
        let listeners = manager.snapshot().unwrap();
        settings.admission.admitted().unwrap() == 0
            && listeners.owned_leases == 0
            && listeners.bindings.is_empty()
    })
    .await;
    world.stop().await;
    manager.shutdown().await;
    owner.shutdown().await;
}

#[tokio::test]
async fn live_responder_keeps_its_actor_and_job_after_a_long_queue_wait() {
    exercise(Attachment::Live).await;
}

#[tokio::test]
async fn cached_responder_releases_its_startup_job_after_a_long_queue_wait() {
    exercise(Attachment::Cached).await;
}
