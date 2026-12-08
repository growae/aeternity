use super::*;
use crate::configuration::{
    Configuration,
    resolution::{Context, Directories},
};
use serde_json::json;

#[test]
fn http_update_policy_is_independent_and_preserves_default_environment_and_zero_rules() {
    let context = Context::new(Directories {
        home: "/release".into(),
        data: "data".into(),
        log: "log".into(),
    })
    .unwrap();
    let empty = Configuration::empty();
    assert_eq!(
        resolve(&empty.resolve(&context).unwrap()).unwrap(),
        Policy {
            counter: Some(5.into()),
            rate: None,
            max_size: Some(50.into()),
            max_time_ms: None,
        }
    );
    let user = Configuration::from_value(json!({"regulators":{
        "http_read":{"counter":8}, "http_update":{"counter":2,"rate":3,"max_size":4,"max_time":5}
    }}))
    .unwrap();
    let effective = user
        .with_environment(
            &[
                ("AE__REGULATORS__HTTP_UPDATE__COUNTER".into(), "1".into()),
                ("AE__REGULATORS__HTTP_UPDATE__MAX_TIME".into(), "7".into()),
            ]
            .into(),
        )
        .unwrap();
    let resolved = effective.resolve(&context).unwrap();
    assert_eq!(
        resolve(&resolved).unwrap(),
        Policy {
            counter: Some(1.into()),
            rate: Some(3.into()),
            max_size: Some(4.into()),
            max_time_ms: Some(7.into()),
        }
    );
    assert_eq!(
        super::super::resolve(&resolved).unwrap().counter,
        Some(8.into())
    );
    assert_eq!(
        user.get(&["regulators", "http_update", "counter"]),
        Some(&json!(2))
    );
    let zero = Configuration::from_value(json!({"regulators":{"http_update":{
        "counter":0,"rate":0,"max_size":0,"max_time":0
    }}}))
    .unwrap();
    assert_eq!(
        resolve(&zero.resolve(&context).unwrap()).unwrap(),
        Policy {
            counter: None,
            rate: Some(10.into()),
            max_size: None,
            max_time_ms: None,
        }
    );
    let signed = Configuration::from_value(json!({"regulators":{"http_update":{
        "counter":-1,"rate":0,"max_size":-1,"max_time":-1
    }}}))
    .unwrap();
    assert_eq!(
        resolve(&signed.resolve(&context).unwrap()).unwrap(),
        Policy {
            counter: Some((-1).into()),
            rate: None,
            max_size: Some((-1).into()),
            max_time_ms: Some((-1).into()),
        }
    );
    for internal in crate::http::internal::Operation::ALL {
        let operation = Operation::Internal {
            operation: internal,
            v3: true,
        };
        assert_eq!(
            in_transport(&operation),
            !matches!(
                internal,
                crate::http::internal::Operation::Commitment
                    | crate::http::internal::Operation::NetworkStatus
                    | crate::http::internal::Operation::ChannelCount
            )
        );
    }
    for rosetta in crate::http::rosetta::Operation::ALL {
        assert!(
            !in_transport(&Operation::Rosetta(rosetta)),
            "body schema owns admission"
        );
        assert_eq!(
            super::super::is_read(&Operation::Rosetta(rosetta)),
            !rosetta.update()
        );
    }
    assert!(in_transport(&Operation::Currency));
    assert!(!in_transport(&Operation::PostTransaction { v3: true }));
}

#[tokio::test]
async fn direct_dry_run_dispatch_follows_schema_precedes_capture_and_ends_before_retained_output() {
    use crate::dry_run_worker::pipeline;
    use ae_sync::dry_run::{self as admission, Timeout};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    // Capture deliberately returns an ordinary repository refusal. No disposable
    // executable is launched by any branch of this finite pipeline test.
    let config = pipeline::Config {
        process: admission::process::Config::new(
            std::env::temp_dir().join("ae-http-update-not-executed"),
            std::env::temp_dir(),
        ),
        body_bytes: 1024,
        query_bytes: 1024,
        work_bytes: 64 << 20,
    };
    let weight = config.weight().unwrap();
    let (client, worker) = admission::create(admission::Config {
        threads: 1,
        requests: 1,
        bytes: weight,
    })
    .unwrap();
    let queue = Owner::new(
        Policy {
            counter: Some(1.into()),
            rate: None,
            max_size: Some(1.into()),
            max_time_ms: None,
        },
        Default::default(),
    )
    .unwrap();
    let called = Arc::new(AtomicUsize::new(0));
    let captured = Arc::new(AtomicUsize::new(0));
    for (index, body) in [
        b"{}".as_slice(),
        br#"{"txs":[]}"#.as_slice(),
        br#"{"txs":[]}"#.as_slice(),
    ]
    .into_iter()
    .enumerate()
    {
        if index == 2 {
            queue.close();
        }
        let admission = Admission::new(queue.handle(), &crate::http::Config::default());
        let executor = tokio::runtime::Handle::current();
        let called = called.clone();
        let capture_count = captured.clone();
        let reservation = config
            .reserve(&client, Timeout::After(Duration::from_secs(5)))
            .unwrap()
            .with_dispatch(Box::new(move |control| {
                called.fetch_add(1, Ordering::SeqCst);
                let lease = executor
                    .block_on(admission.acquire(|| {
                        control
                            .check()
                            .map_err(crate::http::dry_run::service::admission_error)
                    }))
                    .map_err(|_| admission::Error::Stopped)?;
                Ok(Box::new(lease))
            }));
        let reply = reservation
            .submit::<crate::http::dry_run::service::Source>(
                pipeline::Request {
                    body: body.to_vec(),
                    more: false,
                    query: String::new(),
                    v3: true,
                    profile: crate::http::dry_run::Profile::Public,
                },
                move |_| {
                    capture_count.fetch_add(1, Ordering::SeqCst);
                    Err(ae_chain::repository::Error::Identity)
                },
            )
            .unwrap()
            .wait_retained()
            .await
            .unwrap();
        match index {
            0 => assert_eq!(reply.value.response.as_ref().unwrap().status, 400),
            1 => assert!(matches!(
                &reply.value.response,
                Err(pipeline::Error::Capture(
                    ae_chain::repository::Error::Identity
                ))
            )),
            _ => assert!(matches!(
                &reply.value.response,
                Err(pipeline::Error::Control(admission::Error::Stopped))
            )),
        }
        assert!(reply.value.captured.is_none());
        assert_eq!(
            (
                queue.handle().status().active,
                queue.handle().status().waiting
            ),
            (0, 0),
            "queue credit ends before retained output credit"
        );
        drop(reply);
    }
    assert_eq!(called.load(Ordering::SeqCst), 2);
    assert_eq!(captured.load(Ordering::SeqCst), 1);
    worker.shutdown().await;
    queue.shutdown().await;
}
