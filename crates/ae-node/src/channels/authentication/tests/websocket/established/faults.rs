use super::*;
use crate::channels::{update_service, update_session};

fn role(responder: bool) -> Role {
    if responder {
        Role::Responder
    } else {
        Role::Initiator
    }
}
fn socket(world: &mut Established, responder: bool) -> &mut Socket {
    if responder {
        &mut world.world.b
    } else {
        &mut world.world.a
    }
}
fn method(responder: bool) -> &'static str {
    if responder {
        "channels.update_ack"
    } else {
        "channels.update"
    }
}
pub(super) async fn stage(world: &mut Established, responder: bool) -> Signed {
    let signed = world.begin().await;
    if !responder {
        return signed;
    }
    signature(&mut world.world.a, "channels.update", &signed).await;
    let report = report(&mut world.world, true, "channels.sign.update_ack").await;
    Established::authorize(&world.world, &signed_report(&report), true)
}
pub(super) async fn finish(world: &mut Established, responder: bool, signed: &Signed) {
    signature(socket(world, responder), method(responder), signed).await;
    if responder {
        world.settled(signed).await;
    } else {
        world.complete().await;
    }
}
fn changed_meta(signed: &Signed, change: impl FnOnce(&mut ae_tx::GaMeta)) -> Signed {
    let layer = &signed.transaction().layers()[0];
    let Wrapper::GaMeta(mut meta) = layer.wrapper().clone() else {
        panic!()
    };
    change(&mut meta);
    Signed::new(
        Transaction::new(signed.transaction().leaf().clone())
            .wrap(Wrapper::GaMeta(meta), layer.inner_signatures().to_vec()),
        vec![],
    )
}
async fn failed(owner: &mut registry::Resident) -> Arc<service::Error> {
    while matches!(owner.status(), registry::Status::Running) {
        owner.changed(deadline()).await.unwrap();
    }
    let registry::Status::Failed(error) = owner.status() else {
        panic!("{:?}", owner.status())
    };
    assert_eq!(owner.handle().phase(), service::Phase::Finished);
    error
}
fn authentication(error: &service::Error) -> &Error {
    let service::Error::Updates(update_service::Error::Round(error)) = error else {
        panic!("{error:?}")
    };
    let update_session::Error::Authentication(error) = error.as_ref() else {
        panic!("{error:?}")
    };
    error
}
async fn retired(world: &mut Established, responder: bool) {
    let channel = world.channel.clone();
    let frames = closed(socket(world, responder)).await;
    let died = json!({"jsonrpc":"2.0","version":1,"method":"channels.info","params":{"channel_id":channel,"data":{"event":"died"}}});
    assert_eq!(frames.last(), Some(&died));
    assert_eq!(frames.iter().filter(|f| **f == died).count(), 1);
    closed(socket(world, !responder)).await;
    let parent = &world.world.fixture.node.handle;
    timeout_at(deadline(), async {
        loop {
            let state = parent.channels().unwrap();
            if state.admitted == 0
                && state.websockets == 0
                && state.jobs.active == 0
                && state.jobs.waiting == 0
                // Socket retirement can precede the last watch permit drop.
                && parent.channel_watch_count() == 0
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let importer = parent.importer().unwrap();
    drop(
        timeout_at(deadline(), importer.service_work_wait(128 << 20))
            .await
            .unwrap()
            .unwrap(),
    );
    assert!(parent.status().ready);
    assert_eq!(parent.channel_watch_count(), 0);
}

#[tokio::test]
async fn ga_update_read_panics_terminate_the_correct_owner_and_preserve_the_parent() {
    for abi in [1, 3] {
        for responder in [false, true] {
            for point in [Point::BeforeSnapshot, Point::AfterSnapshot] {
                let mut world = Established::new(abi).await;
                let mut owner = world.owner(role(responder));
                let record = world.world.fixture.record();
                let signed = stage(&mut world, responder).await;
                let (entered, release) = world.world.fixture.probes().arm(point, true);
                signature(socket(&mut world, responder), method(responder), &signed).await;
                timeout_at(deadline(), entered).await.unwrap().unwrap();
                release.send(()).unwrap();
                let error = failed(&mut owner).await;
                assert!(
                    matches!(
                        authentication(&error),
                        Error::Node(watch::Error::Importer(
                            ae_sync::chain::Error::WorkerPanicked
                        ))
                    ),
                    "{error:?}"
                );
                retired(&mut world, responder).await;
                assert_eq!(world.world.fixture.record(), record);
                world.stop().await;
            }
        }
    }
}

#[tokio::test]
async fn malformed_ga_update_authentication_recovers_without_changing_the_signed_state() {
    for abi in [1, 3] {
        for responder in [false, true] {
            let mut world = Established::new(abi).await;
            let record = world.world.fixture.record();
            let before = world.state().await;
            let signed = stage(&mut world, responder).await;
            // Original payload-auth bad_data returns an ordinary error for
            // both ABIs; the client callback converts that to bad_signature.
            let rejected = changed_meta(&signed, |m| m.auth_data = vec![0]);
            signature(socket(&mut world, responder), method(responder), &rejected).await;
            let conflict = event(socket(&mut world, responder), "channels.conflict").await;
            assert_eq!(conflict["params"]["data"]["error_code"], 1);
            if responder {
                assert_eq!(
                    event(&mut world.world.a, "channels.conflict").await["params"]["data"]["error_code"],
                    1
                );
            }
            assert_eq!(world.state().await, before);
            assert!(matches!(
                world.owner(Role::Initiator).status(),
                registry::Status::Running
            ));
            assert!(matches!(
                world.owner(Role::Responder).status(),
                registry::Status::Running
            ));
            let signed = world.begin().await;
            finish(&mut world, false, &signed).await;
            assert_eq!(world.world.fixture.record(), record);
            world.stop().await;
        }
    }
}

#[tokio::test]
async fn native_wrong_abi_exception_stops_the_update_actor_after_its_cast_acknowledgement() {
    for abi in [1, 3] {
        for responder in [false, true] {
            let mut world = Established::new(abi).await;
            let mut owner = world.owner(role(responder));
            let record = world.world.fixture.record();
            let signed = stage(&mut world, responder).await;
            // Original payload-auth wrong_abi raises function_clause. Unlike
            // peer-message validation, the local signing callback does not
            // catch this exception and turn it into a recoverable conflict.
            let invalid = changed_meta(&signed, |m| m.abi_version = 2.into());
            signature(socket(&mut world, responder), method(responder), &invalid).await;
            let error = failed(&mut owner).await;
            assert!(
                matches!(
                    authentication(&error),
                    Error::Verification(chain::Error::NativeException)
                ),
                "{error:?}"
            );
            retired(&mut world, responder).await;
            assert_eq!(world.world.fixture.record(), record);
            world.stop().await;
        }
    }
}

#[tokio::test]
async fn ga_update_deadline_retains_running_read_capacity_and_allows_identical_retry() {
    for abi in [1, 3] {
        for responder in [false, true] {
            let mut world = Established::with_timeout(abi, Duration::from_millis(500)).await;
            let owner = world.owner(role(responder));
            let record = world.world.fixture.record();
            let importer = world.world.fixture.node.handle.importer().unwrap();
            let signed = stage(&mut world, responder).await;
            let (entered, release) = world
                .world
                .fixture
                .probes()
                .arm(Point::AfterSnapshot, false);
            signature(socket(&mut world, responder), method(responder), &signed).await;
            timeout_at(deadline(), entered).await.unwrap().unwrap();
            tokio::time::sleep(Duration::from_millis(650)).await;
            request(
                socket(&mut world, responder),
                "channels.get.offchain_state",
                json!({}),
            )
            .await;
            ping(socket(&mut world, responder)).await;
            assert!(matches!(owner.status(), registry::Status::Running));
            assert!(matches!(
                importer.service_work(128 << 20),
                Err(ae_sync::chain::Error::Busy)
            ));
            release.send(()).unwrap();
            drop(
                timeout_at(deadline(), importer.service_work_wait(128 << 20))
                    .await
                    .unwrap()
                    .unwrap(),
            );
            finish(&mut world, responder, &signed).await;
            assert_eq!(world.world.fixture.record(), record);
            world.stop().await;
        }
    }
}

#[tokio::test]
async fn parent_shutdown_joins_ga_update_authentication_at_both_signing_roles() {
    for abi in [1, 3] {
        for responder in [false, true] {
            for point in [Point::BeforeSnapshot, Point::AfterSnapshot] {
                let mut world = Established::new(abi).await;
                let parent = world.world.fixture.node.handle.clone();
                let owners = [world.owner(Role::Initiator), world.owner(Role::Responder)];
                let database = world.world.fixture.database();
                let top = world.world.fixture.top();
                let record = world.world.fixture.record();
                let signed = stage(&mut world, responder).await;
                let (entered, release) = world.world.fixture.probes().arm(point, false);
                signature(socket(&mut world, responder), method(responder), &signed).await;
                timeout_at(deadline(), entered).await.unwrap().unwrap();
                parent.request_shutdown();
                let mut stopping =
                    Box::pin(world.world.fixture.node.running.take().unwrap().wait());
                assert!(
                    tokio::time::timeout(Duration::from_millis(150), stopping.as_mut())
                        .await
                        .is_err()
                );
                release.send(()).unwrap();
                let exit = timeout_at(deadline(), stopping).await.unwrap().unwrap();
                assert!(exit.status().joined && !exit.status().running);
                assert!(exit.status().http.as_ref().unwrap().joined);
                for owner in owners {
                    assert_eq!(owner.handle().phase(), service::Phase::Finished);
                }
                closed(&mut world.world.a).await;
                closed(&mut world.world.b).await;
                let state = parent.channels().unwrap();
                assert!(state.closed && state.joined);
                assert_eq!(
                    (
                        state.admitted,
                        state.websockets,
                        state.jobs.active,
                        state.jobs.waiting
                    ),
                    (0, 0, 0, 0)
                );
                assert_eq!(parent.channel_watch_count(), 0);
                assert_eq!(
                    database
                        .view()
                        .unwrap()
                        .require_record(top)
                        .unwrap()
                        .encode(),
                    record
                );
            }
        }
    }
}
