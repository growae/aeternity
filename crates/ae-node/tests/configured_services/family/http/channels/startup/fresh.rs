use super::*;
use ae_channels::startup::init::{self, CheckError, Ports};
use ae_node::channels::{inputs, startup::fresh::Fault as FreshFault};

fn with_generalized_account(lab: &Lab) -> node::Prepared {
    let mut trees = empty();
    let mut account = ae_state::accounts::Account::new(AccountPublicKey([52; 32]), 100.into());
    account
        .attach_authorization(Id::new(IdTag::Contract, [53; 32]), [9; 32])
        .unwrap();
    trees.accounts.enter(&account).unwrap();
    let config = Configuration::from_value(json!({
        "fork_management":{"network_id":"ae_configured_services"},
        "system":{"dev_mode":true,"custom_prefunded_accs_file":"alloc.json"},
        "chain":{"persist":false,"hard_forks":{"1":0,"6":1},"consensus":{"0":{"type":"on_demand"}}}
    }))
    .unwrap();
    let context = Context::new(Directories {
        home: "release".into(),
        data: "data".into(),
        log: "log".into(),
    })
    .unwrap();
    let open = configured::Prepared::load(
        &config.resolve(&context).unwrap(),
        None,
        &lab.0,
        &trees,
        &Specification::from_value(&profile::default_value()).unwrap(),
        Default::default(),
        &6_000_000.into(),
        Default::default(),
        Default::default(),
    )
    .unwrap()
    .open("chain", Default::default())
    .unwrap();
    node::Prepared::new(open, Default::default()).unwrap()
}
fn query(suffix: &str) -> Params {
    params(&format!(
        "protocol=json-rpc&role=responder&host=127.0.0.1&port=-1&initiator_id={}&responder_id={}&lock_period=0&channel_reserve=1&initiator_amount=20&responder_amount=-5&push_amount=10{suffix}",
        api::encode(ApiType::AccountPubkey, payer().public_key().as_ref()),
        api::encode(ApiType::AccountPubkey, &[52; 32]),
    ))
}

#[tokio::test]
async fn runtime_fresh_startup_admission_precedes_normalization_and_transfers_distinct_owners() {
    use ae_channels::admission::{Admission, Error as LimitError};
    use ae_node::channels::startup::fresh::AdmissionError;
    let lab = Lab::new();
    let running = with_generalized_account(&lab)
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut node = running.handle();
    ready(&mut node).await;
    let count = Arc::new(AtomicUsize::new(0));
    let admission = Admission::new(1, 1);
    let ports = Ports::default();
    let full = admission.admit_new().unwrap();
    let startup = node
        .prepare_channel_startup(&query("&minimum_depth=-1"), || accepted(&count), deadline())
        .await
        .unwrap();
    assert!(matches!(
        startup
            .admit_fresh(&ports, &admission, Default::default(), deadline())
            .await,
        Err(AdmissionError::Admission(
            LimitError::ChannelCountLimitExceeded
        ))
    ));
    assert_eq!(count.load(Ordering::SeqCst), 0);
    assert_eq!(admission.admitted().unwrap(), 1);
    let missing = api::encode(ApiType::AccountPubkey, &[99; 32]);
    let startup = node
        .prepare_channel_startup(
            &query(&format!("&responder_id={missing}&minimum_depth=-1")),
            || accepted(&count),
            deadline(),
        )
        .await
        .unwrap();
    assert!(matches!(
        startup
            .admit_fresh(&ports, &admission, Default::default(), deadline())
            .await,
        Err(AdmissionError::Check(CheckError::Native(
            init::Error::Rejected("responder_not_found")
        )))
    ));
    assert_eq!(count.load(Ordering::SeqCst), 0);
    drop(full);
    let startup = node
        .prepare_channel_startup(&query("&minimum_depth=-1"), || accepted(&count), deadline())
        .await
        .unwrap();
    assert!(matches!(
        startup
            .admit_fresh(&ports, &admission, Default::default(), deadline())
            .await,
        Err(AdmissionError::Normalization(init::Error::Invalid {
            field: "minimum_depth",
            ..
        }))
    ));
    assert_eq!(count.load(Ordering::SeqCst), 0);
    assert_eq!(admission.admitted().unwrap(), 0);
    let startup = node
        .prepare_channel_startup(
            &query("&minimum_depth_strategy=plain&ttl=-1"),
            || accepted(&count),
            deadline(),
        )
        .await
        .unwrap();
    let admitted = startup
        .admit_fresh(&ports, &admission, Default::default(), deadline())
        .await
        .unwrap();
    assert_eq!(admitted.options()["minimum_depth"], Term::integer(3));
    assert_eq!(admitted.options()["ttl"], Term::integer(-1));
    assert_eq!(count.load(Ordering::SeqCst), 1);
    assert_eq!(admission.admitted().unwrap(), 1);
    let parts = admitted.into_parts();
    drop(parts.startup);
    assert_eq!(count.load(Ordering::SeqCst), 0);
    assert_eq!(admission.admitted().unwrap(), 1);
    drop(parts.admission);
    assert_eq!(admission.admitted().unwrap(), 0);
    assert!(running.shutdown().await.unwrap().status().joined);
}

#[tokio::test]
async fn runtime_fresh_startup_preserves_account_amount_lock_and_port_check_order() {
    let lab = Lab::new();
    let running = with_generalized_account(&lab)
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut node = running.handle();
    ready(&mut node).await;
    let count = Arc::new(AtomicUsize::new(0));
    let missing = api::encode(ApiType::AccountPubkey, &[99; 32]);
    let restricted = Ports {
        ad_hoc: false,
        listeners: Some(vec![]),
    };
    let cases = [
        (
            format!("&channel_reserve=-1&push_amount=-1&initiator_id={missing}&lock_period=-1"),
            "channel_reserve_too_low",
        ),
        (
            format!("&push_amount=-1&initiator_id={missing}&lock_period=-1"),
            "push_amount_too_low",
        ),
        (
            "&initiator_amount=1&responder_amount=-20".into(),
            "insufficient_amounts",
        ),
        (
            format!("&initiator_id={missing}&lock_period=-1&minimum_depth=-1"),
            "initiator_not_found",
        ),
        (
            format!("&responder_id={missing}&lock_period=-1"),
            "responder_not_found",
        ),
        ("&lock_period=-1".into(), "lock_period_too_low"),
        ("&minimum_depth=-1".into(), "responder_port_not_allowed"),
    ];
    for (suffix, reason) in cases {
        let startup = node
            .prepare_channel_startup(&query(&suffix), || accepted(&count), deadline())
            .await
            .unwrap();
        assert!(
            matches!(startup.check_fresh(&restricted,Default::default(),deadline()).await,
            Err(CheckError::Native(init::Error::Rejected(s))) if s==reason),
            "{suffix}: {reason}"
        );
        assert_eq!(count.load(Ordering::SeqCst), 1);
        drop(startup);
        assert_eq!(count.load(Ordering::SeqCst), 0);
    }
    for (suffix, ports) in [
        ("", Ports::default()),
        ("&initiator_id=any", Ports::default()),
        ("&role=initiator", restricted),
        (
            "",
            Ports {
                ad_hoc: false,
                listeners: Some(vec![(-1).into()]),
            },
        ),
        (
            "",
            Ports {
                ad_hoc: false,
                listeners: None,
            },
        ),
    ] {
        let startup = node
            .prepare_channel_startup(&query(suffix), || accepted(&count), deadline())
            .await
            .unwrap();
        startup
            .check_fresh(&ports, Default::default(), deadline())
            .await
            .unwrap();
        let normalized = init::normalize(&startup.parsed().options).unwrap();
        assert_eq!(normalized["responder_amount"], Term::integer(-5));
        assert_eq!(normalized["lock_period"], Term::integer(0));
        assert_eq!(count.load(Ordering::SeqCst), 1);
        drop(startup);
    }
    let startup = node
        .prepare_channel_startup(&query("&minimum_depth=-1"), || accepted(&count), deadline())
        .await
        .unwrap();
    startup
        .check_fresh(&Ports::default(), Default::default(), deadline())
        .await
        .unwrap();
    assert!(matches!(
        init::normalize(&startup.parsed().options),
        Err(init::Error::Invalid {
            field: "minimum_depth",
            ..
        })
    ));
    drop(startup);
    assert_eq!(count.load(Ordering::SeqCst), 0);
    assert!(running.shutdown().await.unwrap().status().joined);
}

#[tokio::test]
async fn runtime_fresh_startup_read_pressure_cancellation_deadline_and_shutdown_keep_admission_owned()
 {
    let lab = Lab::new();
    let running = with_generalized_account(&lab)
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut node = running.handle();
    ready(&mut node).await;
    let count = Arc::new(AtomicUsize::new(0));
    let importer = node.importer().unwrap();
    let ports = Ports::default();
    let mut held = vec![];
    while let Ok(permit) = importer.service_work(1) {
        held.push(permit);
        assert!(held.len() < 1024);
    }
    let bad = node
        .prepare_channel_startup(
            &query("&channel_reserve=-1"),
            || accepted(&count),
            deadline(),
        )
        .await
        .unwrap();
    assert!(matches!(
        bad.check_fresh(&ports, Default::default(), deadline())
            .await,
        Err(CheckError::Native(init::Error::Rejected(
            "channel_reserve_too_low"
        )))
    ));
    drop(bad);
    let startup = node
        .prepare_channel_startup(&query(""), || accepted(&count), deadline())
        .await
        .unwrap();
    assert!(matches!(
        startup
            .check_fresh(&ports, Default::default(), tokio::time::Instant::now())
            .await,
        Err(CheckError::Context(FreshFault::Timeout))
    ));
    assert!(matches!(
        startup
            .check_fresh(
                &ports,
                Default::default(),
                tokio::time::Instant::now() + Duration::from_millis(10)
            )
            .await,
        Err(CheckError::Context(
            FreshFault::Timeout | FreshFault::Account(inputs::Error::Timeout)
        ))
    ));
    {
        let mut pending = Box::pin(startup.check_fresh(&ports, Default::default(), deadline()));
        std::future::poll_fn(|cx| {
            assert!(pending.as_mut().poll(cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        assert_eq!(count.load(Ordering::SeqCst), 1);
        drop(pending);
    }
    drop(held);
    startup
        .check_fresh(&ports, Default::default(), deadline())
        .await
        .unwrap();
    let mut held = vec![];
    while let Ok(permit) = importer.service_work(1) {
        held.push(permit);
        assert!(held.len() < 1024);
    }
    let mut pending = Box::pin(startup.check_fresh(&ports, Default::default(), deadline()));
    std::future::poll_fn(|cx| {
        assert!(pending.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    node.request_shutdown();
    assert!(!startup.is_current());
    assert!(matches!(
        pending.await,
        Err(CheckError::Context(FreshFault::Unavailable))
    ));
    assert_eq!(count.load(Ordering::SeqCst), 1);
    drop((held, startup));
    assert_eq!(count.load(Ordering::SeqCst), 0);
    assert!(running.wait().await.unwrap().status().joined);
}
