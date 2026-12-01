use super::*;

#[test]
fn application_failure_source_overrides_start_and_recovery_inputs_atomically() {
    use crate::pool::{ConfigurationError, ConfigurationSource};
    use std::sync::atomic::{AtomicBool, Ordering};
    struct Source {
        policy: Arc<policy::Config>,
        failures: Arc<policy::FailureSettings>,
        closed: AtomicBool,
    }
    impl ConfigurationSource for Source {
        fn read(&self) -> Result<Arc<policy::Config>, ConfigurationError> {
            Ok(self.policy.clone())
        }
        fn failure_settings(
            &self,
        ) -> Result<Option<Arc<policy::FailureSettings>>, ConfigurationError> {
            if self.closed.load(Ordering::SeqCst) {
                Err(ConfigurationError::Closed)
            } else {
                Ok(Some(self.failures.clone()))
            }
        }
        fn set_miner_gas_price(&self, _: ae_types::Unsigned) -> Result<u64, ConfigurationError> {
            Err(ConfigurationError::Invalid)
        }
    }
    let temp = Temp::new();
    let db = database(&temp);
    let source = Arc::new(Source {
        policy: Arc::new(config().policy),
        failures: Arc::new(policy::FailureSettings {
            enabled: true,
            common: [("fallback".into(), 2.into())].into(),
            transactions: Default::default(),
        }),
        closed: AtomicBool::new(false),
    });
    db.bind_pool_configuration(source.clone()).unwrap();
    let mut supplied = config();
    supplied.failures.enabled = false;
    let worker = Worker::spawn(
        db.clone(),
        NetworkProfile::mainnet(),
        supplied.clone(),
        settings(),
    )
    .unwrap();
    let client = worker.client();
    client.force_push(tx()).unwrap().wait().unwrap();
    assert!(
        !client
            .record_failure(tx().hash(), "unknown".into(), false)
            .unwrap()
            .wait()
            .unwrap()
    );
    client.recover(supplied.clone()).unwrap().wait().unwrap();
    assert!(
        !client
            .record_failure(tx().hash(), "unknown".into(), false)
            .unwrap()
            .wait()
            .unwrap()
    );
    let revision = db.pool_view().unwrap().revision;
    source.closed.store(true, Ordering::SeqCst);
    assert_eq!(
        client.recover(supplied.clone()).unwrap().wait(),
        Err(Error::Service(crate::pool::Failure::Configuration(
            ConfigurationError::Closed
        )))
    );
    assert_eq!(db.pool_view().unwrap().revision, revision);
    source.closed.store(false, Ordering::SeqCst);
    assert!(
        client
            .record_failure(tx().hash(), "unknown".into(), false)
            .unwrap()
            .wait()
            .unwrap()
    );
    worker.shutdown().unwrap();
    let worker = Worker::spawn(db, NetworkProfile::mainnet(), supplied, settings()).unwrap();
    let client = worker.client();
    client.force_push(tx()).unwrap().wait().unwrap();
    assert!(
        !client
            .record_failure(tx().hash(), "unknown".into(), false)
            .unwrap()
            .wait()
            .unwrap()
    );
    assert!(
        client
            .record_failure(tx().hash(), "unknown".into(), false)
            .unwrap()
            .wait()
            .unwrap()
    );
    worker.shutdown().unwrap();
}

#[test]
fn failure_threshold_magnitudes_are_charged_before_queue_admission() {
    let temp = Temp::new();
    let db = database(&temp);
    let limits = Settings {
        single_request_bytes: 4096,
        ..settings()
    };
    let worker = Worker::spawn(db, NetworkProfile::mainnet(), config(), limits).unwrap();
    let client = worker.client();
    let mut failures = policy::FailureSettings {
        enabled: true,
        common: Default::default(),
        transactions: Default::default(),
    };
    let threshold = num_bigint::BigInt::from(1) << 4096usize;
    failures
        .common
        .insert("wide".into(), threshold.clone().into());
    failures.transactions.insert(
        "spend_tx".into(),
        [("specific".into(), (-threshold.clone()).into())].into(),
    );
    let mut cfg = config().policy;
    cfg.nonce_baseline = -threshold.clone();
    cfg.nonce_offset = threshold.clone();
    let expected = BASE_WEIGHT
        + policy::integer_bytes(&cfg.nonce_baseline)
        + policy::integer_bytes(&cfg.nonce_offset)
        + cfg.maximum_auth_gas.as_bytes().len()
        + cfg.minimum_miner_gas_price.as_bytes().len()
        + policy::integer_bytes(&cfg.tx_ttl)
        + policy::integer_bytes(&cfg.future_nonce_ttl)
        + policy::integer_bytes(&cfg.invalid_tx_ttl)
        + 3 * 64
        + 2 * std::mem::size_of::<policy::FailureThreshold>()
        + failures.common.keys().next().unwrap().capacity()
        + failures.transactions.keys().next().unwrap().capacity()
        + failures.transactions["spend_tx"]
            .keys()
            .next()
            .unwrap()
            .capacity()
        + 2 * policy::integer_bytes(&threshold);
    let (release, first) = gate(&client);
    let second = client.reconfigure(cfg.clone(), failures.clone()).unwrap();
    assert_eq!(client.info().retained_request_bytes, BASE_WEIGHT + expected);
    let submitted = client.info().submitted;
    for baseline in [false, true] {
        let mut oversized = cfg.clone();
        let value = -(num_bigint::BigInt::from(1) << 65536usize);
        if baseline {
            oversized.nonce_baseline = value;
        } else {
            oversized.nonce_offset = value;
        }
        assert_eq!(
            client.reconfigure(oversized, failures.clone()).err(),
            Some(Error::RequestTooLarge)
        );
    }
    failures.common.insert(
        "wide".into(),
        (num_bigint::BigInt::from(1) << 65536usize).into(),
    );
    assert_eq!(
        client.reconfigure(cfg, failures).err(),
        Some(Error::RequestTooLarge)
    );
    assert_eq!(client.info().submitted, submitted);
    assert_eq!(client.info().retained_request_bytes, BASE_WEIGHT + expected);
    release.send(()).unwrap();
    first.wait().unwrap();
    second.wait().unwrap();
    until(&client, |i| i.retained_request_bytes == 0);
    worker.shutdown().unwrap();
}

#[test]
fn signed_nonce_setting_replies_are_bounded_and_retain_credits_after_retirement() {
    let temp = Temp::new();
    let db = database(&temp);
    let worker = spawn(db);
    let client = worker.client();
    let mut config = config();
    let offset = -(num_bigint::BigInt::from(1) << 4096usize);
    config.policy.nonce_offset = offset.clone();
    client
        .reconfigure(config.policy, config.failures)
        .unwrap()
        .wait()
        .unwrap();
    assert!(matches!(
        client.policy_settings(512).unwrap().wait(),
        Err(Error::Service(crate::pool::Failure::Policy(
            policy::Error::ResourceLimit
        )))
    ));
    let reply = client.policy_settings(4096).unwrap().wait().unwrap();
    assert_eq!(reply.value.nonce_offset, offset);
    assert_eq!(client.account_query_usage().0, 1);
    worker.shutdown().unwrap();
    assert_eq!(client.account_query_usage().0, 1);
    drop(reply);
    assert_eq!(client.account_query_usage(), (0, 0));
}

#[test]
fn float_threshold_ceiling_storage_is_charged_to_queued_policy_updates() {
    let temp = Temp::new();
    let worker = spawn(database(&temp));
    let client = worker.client();
    let mut failures = policy::FailureSettings {
        enabled: true,
        common: [("limit".into(), 0.into())].into(),
        transactions: Default::default(),
    };
    let (release, first) = gate(&client);
    let integer = client
        .reconfigure(config().policy, failures.clone())
        .unwrap();
    let integer_bytes = client.info().retained_request_bytes - BASE_WEIGHT;
    failures.common.insert(
        "limit".into(),
        policy::FailureThreshold::float(f64::MAX).unwrap(),
    );
    let floating = client.reconfigure(config().policy, failures).unwrap();
    let float_bytes = client.info().retained_request_bytes - BASE_WEIGHT - integer_bytes;
    assert_eq!(float_bytes - integer_bytes, 8 + 128);
    release.send(()).unwrap();
    first.wait().unwrap();
    integer.wait().unwrap();
    floating.wait().unwrap();
    until(&client, |i| i.retained_request_bytes == 0);
    worker.shutdown().unwrap();
}

#[test]
fn settings_reads_follow_committed_reconfiguration_and_recovery_without_writes() {
    let temp = Temp::new();
    let db = database(&temp);
    let worker = spawn(db.clone());
    let client = worker.client();
    until(&client, |i| i.background_runs > 0 && !i.in_flight);
    client.force_push(tx()).unwrap().wait().unwrap();
    let original = client.policy_settings(1024).unwrap().wait().unwrap();
    let revision = db.pool_view().unwrap().revision;
    assert_eq!(
        client.policy_settings(1024).unwrap().wait().unwrap().value,
        original.value
    );
    assert_eq!(db.pool_view().unwrap().revision, revision);
    assert!(matches!(
        client.policy_settings(1).unwrap().wait(),
        Err(Error::Service(crate::pool::Failure::Policy(
            policy::Error::ResourceLimit
        )))
    ));
    let mut updated = config();
    updated.policy.minimum_miner_gas_price = 7.into();
    updated.policy.maximum_auth_gas = 89.into();
    updated.policy.nonce_offset = 13.into();
    updated.policy.tx_ttl = 123.into();
    client
        .reconfigure(updated.policy.clone(), updated.failures.clone())
        .unwrap()
        .wait()
        .unwrap();
    let read = client.policy_settings(1024).unwrap().wait().unwrap();
    assert_eq!(
        read.value,
        crate::pool::PolicySettings {
            minimum_miner_gas_price: 7.into(),
            maximum_auth_gas: 89.into(),
            nonce_offset: 13.into(),
            tx_ttl: 123.into()
        }
    );
    // Failed recovery must not publish an unapplied policy snapshot.
    updated.limits.record_bytes = 1;
    updated.policy.tx_ttl = 456.into();
    assert!(client.recover(updated).unwrap().wait().is_err());
    assert_eq!(
        client.policy_settings(1024).unwrap().wait().unwrap().value,
        read.value
    );
    client.recover(config()).unwrap().wait().unwrap();
    assert_eq!(
        client.policy_settings(1024).unwrap().wait().unwrap().value,
        original.value
    );
    drop((original, read));
    assert_eq!(client.account_query_usage(), (0, 0));
    worker.shutdown().unwrap();
}

#[test]
fn settings_and_account_reads_share_retained_credits_across_worker_retirement() {
    let temp = Temp::new();
    let db = database(&temp);
    let worker = Worker::spawn(
        db.clone(),
        NetworkProfile::mainnet(),
        config(),
        Settings {
            requests: 2,
            ..settings()
        },
    )
    .unwrap();
    let client = worker.client();
    until(&client, |i| i.background_runs > 0 && !i.in_flight);
    let held = client.policy_settings(1024).unwrap().wait().unwrap();
    let owner = tx().transaction().view().origin().unwrap();
    let account = client
        .pending_account(owner, Default::default())
        .unwrap()
        .wait()
        .unwrap();
    assert_eq!(client.policy_settings(1024).err(), Some(Error::Saturated));
    drop(account);
    let (release, gate) = gate(&client);
    let queued = client.policy_settings(1024).unwrap();
    drop(queued);
    assert_eq!(client.account_query_usage().0, 2);
    worker.request_shutdown();
    assert_eq!(client.policy_settings(1024).err(), Some(Error::Saturated));
    release.send(()).unwrap();
    gate.wait().unwrap();
    worker.shutdown().unwrap();
    assert_eq!(client.account_query_usage().0, 1);
    assert_eq!(client.policy_settings(1024).err(), Some(Error::Stopped));
    let replacement = spawn(db);
    assert!(!client.same_worker(&replacement.client()));
    assert_eq!(replacement.client().account_query_usage(), (0, 0));
    drop(held);
    assert_eq!(client.account_query_usage(), (0, 0));
    replacement.shutdown().unwrap();
}

#[test]
fn wide_expiry_replies_are_bounded_and_retain_credits_after_retirement() {
    let temp = Temp::new();
    let db = database(&temp);
    let worker = spawn(db.clone());
    let client = worker.client();
    let wide = num_bigint::BigInt::from(1) << 256usize;
    let mut updated = config();
    updated.policy.tx_ttl = wide.clone();
    client
        .reconfigure(updated.policy.clone(), updated.failures.clone())
        .unwrap()
        .wait()
        .unwrap();
    client.force_push(tx()).unwrap().wait().unwrap();
    let revision = db.pool_view().unwrap().revision;
    assert!(matches!(
        client.bounded_inspect(tx().hash(), 8).unwrap().wait(),
        Err(Error::Service(crate::pool::Failure::Policy(
            policy::Error::ResourceLimit
        )))
    ));
    assert_eq!(client.account_query_usage(), (0, 0));
    assert_eq!(db.pool_view().unwrap().revision, revision);
    let held = client.inspect(tx().hash()).unwrap().wait().unwrap();
    assert_eq!(
        held.value.expires,
        wide.clone() + client.info().pool.gc_height
    );
    let read = client.ttl(tx().hash()).unwrap().wait().unwrap();
    assert_eq!(read.value, held.value.expires);
    assert_eq!(client.account_query_usage().0, 2);
    let changed = client
        .shorten_ttl(tx().hash(), -wide.clone())
        .unwrap()
        .wait()
        .unwrap();
    assert_eq!(changed.value, -wide);
    assert_eq!(client.account_query_usage().0, 3);
    drop(changed);
    worker.shutdown().unwrap();
    assert_eq!(client.account_query_usage().0, 2);
    drop((held, read));
    assert_eq!(client.account_query_usage(), (0, 0));
}
