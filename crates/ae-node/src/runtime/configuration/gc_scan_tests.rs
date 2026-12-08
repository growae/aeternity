use super::*;
use crate::{
    configuration::{
        Configuration,
        resolution::{Context, Directories},
    },
    runtime::Automatic,
};
use serde_json::json;
use std::sync::Arc;

#[test]
fn captured_gc_scan_policy_reaches_both_pow_worker_settings_without_changing_limits() {
    let context = Context::new(Directories {
        home: "/release".into(),
        data: "data".into(),
        log: "log".into(),
    })
    .unwrap();
    for automatic in [false, true] {
        for (value, environment, expected) in [
            (
                json!({}),
                Vec::new(),
                ae_sync::gc_scan::Config::default().policy,
            ),
            (
                json!({"regulators":{"gc_scan":{"counter":1,"rate":50}}}),
                vec![
                    (
                        "AE__REGULATORS__GC_SCAN__COUNTER".to_owned(),
                        "2".to_owned(),
                    ),
                    ("AE__REGULATORS__GC_SCAN__RATE".to_owned(), "0".to_owned()),
                ],
                ae_sync::jobs::Policy {
                    counter: Some(2.into()),
                    rate: None,
                    max_size: None,
                    max_time_ms: None,
                },
            ),
            (
                json!({"regulators":{"gc_scan":{"counter":0,"rate":0}}}),
                Vec::new(),
                ae_sync::jobs::Policy {
                    counter: None,
                    rate: Some(10.into()),
                    max_size: None,
                    max_time_ms: None,
                },
            ),
        ] {
            let config = Configuration::from_value(value).unwrap();
            let effective = config
                .with_environment(&environment.into_iter().collect())
                .unwrap();
            let mut configured = Automatic {
                config: Default::default(),
                clocks: Arc::new(ae_sync::chain::pow::group::SystemClocks::default()),
            };
            configured.config.workers.gc_scan.limits = ae_sync::jobs::Limits {
                active: 3,
                waiting: 7,
            };
            let mut settings = if automatic {
                Settings::OnDemandAutomatic(Box::new(configured))
            } else {
                Settings::Cuckoo(Box::new(configured))
            };
            settings
                .configure_gc_regulator(&effective.resolve(&context).unwrap())
                .unwrap();
            let workers = match settings {
                Settings::Cuckoo(s) | Settings::OnDemandAutomatic(s) => s.config.workers,
                _ => unreachable!(),
            };
            assert_eq!(workers.gc_scan.policy, expected);
            assert_eq!(
                (
                    workers.gc_scan.limits.active,
                    workers.gc_scan.limits.waiting
                ),
                (3, 7)
            );
        }
    }
    assert!(Configuration::from_value(json!({"regulators":{"gc_scan":{"max_size":1}}})).is_err());
}
