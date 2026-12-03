use super::*;

#[test]
fn admitted_connecting_owner_is_transferred_once_and_released_on_initialization_error() {
    let admission = admission::Admission::new(1, 1);
    let owner = admission.admit_new().unwrap();
    let connecting = Connecting::from_admitted(setup(), owner, Config::default()).unwrap();
    assert_eq!(admission.admitted().unwrap(), 1);
    assert!(matches!(
        admission.admit_new(),
        Err(admission::Error::ChannelCountLimitExceeded)
    ));
    drop(connecting);
    assert_eq!(admission.admitted().unwrap(), 0);
    let owner = admission.admit_new().unwrap();
    let mut invalid = setup();
    invalid.terms.responder_amount = (-10).into();
    assert!(matches!(
        Connecting::from_admitted(invalid, owner, Config::default()),
        Err(Error::State(_))
    ));
    assert_eq!(admission.admitted().unwrap(), 0);
    let owner = admission.admit_new().unwrap();
    assert!(matches!(
        Connecting::from_admitted(
            setup(),
            owner,
            Config {
                connect_timeout: Duration::ZERO,
                ..Default::default()
            }
        ),
        Err(Error::Configuration)
    ));
    assert_eq!(admission.admitted().unwrap(), 0);
}

#[tokio::test]
async fn admitted_responder_owner_survives_listener_transfer_and_retires_bind_failure() {
    let (admission, router, manager, _budget) = resources();
    admission.set_new_channel_limit(1).unwrap();
    let owner = admission.admit_new().unwrap();
    let responder = Responder::listen_admitted(
        "127.0.0.1:0".parse().unwrap(),
        routing::Initiator::Exact(key(1)),
        setup(),
        owner,
        &manager.handle(),
        &router,
        Config::default(),
    )
    .unwrap();
    assert_eq!(admission.admitted().unwrap(), 1);
    assert_eq!(manager.snapshot().unwrap().owned_leases, 1);
    assert!(matches!(
        admission.admit_new(),
        Err(admission::Error::ChannelCountLimitExceeded)
    ));
    drop(responder);
    assert_eq!(admission.admitted().unwrap(), 0);
    let occupied = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let owner = admission.admit_new().unwrap();
    assert!(matches!(
        Responder::listen_admitted(
            occupied.local_addr().unwrap(),
            routing::Initiator::Exact(key(1)),
            setup(),
            owner,
            &manager.handle(),
            &router,
            Config::default()
        ),
        Err(Error::Listener(_))
    ));
    assert_eq!(admission.admitted().unwrap(), 0);
    manager.shutdown().await;
}
