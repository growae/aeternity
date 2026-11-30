use super::*;
use ae_types::Unsigned;

#[test]
fn gas_price_override_survives_recovery_reconfiguration_and_replacement_but_not_reopen() {
    let temp = Temp::new();
    let db = database(&temp);
    let worker = spawn(db.clone());
    let client = worker.client();
    until(&client, |i| i.background_runs > 0 && !i.in_flight);
    client.force_push(tx()).unwrap().wait().unwrap();
    let before = client.inspect(tx().hash()).unwrap().wait().unwrap().value;
    let revision = db.pool_view().unwrap().revision;
    let chain = db.view().unwrap().status();
    assert_eq!(
        client
            .set_minimum_miner_gas_price(3_000_000.into())
            .unwrap()
            .wait()
            .unwrap(),
        1
    );
    assert_eq!(db.pool_view().unwrap().revision, revision);
    assert_eq!(db.view().unwrap().status(), chain);
    assert_eq!(
        client.inspect(tx().hash()).unwrap().wait().unwrap().value,
        before
    );
    let mut updated = config();
    updated.policy.minimum_miner_gas_price = 99.into();
    updated.policy.nonce_offset = 13.into();
    updated.policy.maximum_auth_gas = 89.into();
    updated.policy.tx_ttl = 123.into();
    client
        .reconfigure(updated.policy.clone(), updated.failures.clone())
        .unwrap()
        .wait()
        .unwrap();
    let read = client.policy_settings(1024).unwrap().wait().unwrap();
    assert_eq!(read.value.minimum_miner_gas_price, 3_000_000.into());
    assert_eq!(
        (
            read.value.nonce_offset.clone(),
            read.value.maximum_auth_gas.clone(),
            read.value.tx_ttl.clone()
        ),
        (13.into(), 89.into(), 123.into())
    );
    drop(read);
    client.recover(config()).unwrap().wait().unwrap();
    assert_eq!(
        client.minimum_miner_gas_price().unwrap().wait().unwrap(),
        3_000_000.into()
    );
    worker.shutdown().unwrap();
    assert_eq!(
        client.set_minimum_miner_gas_price(4_000_000.into()).err(),
        Some(Error::Stopped)
    );
    let replacement = spawn(db.clone());
    assert_eq!(
        replacement
            .client()
            .minimum_miner_gas_price()
            .unwrap()
            .wait()
            .unwrap(),
        3_000_000.into()
    );
    assert_eq!(
        replacement
            .client()
            .set_minimum_miner_gas_price(4_000_000.into())
            .unwrap()
            .wait()
            .unwrap(),
        2
    );
    replacement.shutdown().unwrap();
    drop((client, db));
    let reopened = spawn(database(&temp));
    assert_eq!(
        reopened
            .client()
            .minimum_miner_gas_price()
            .unwrap()
            .wait()
            .unwrap(),
        config().policy.minimum_miner_gas_price
    );
    assert_eq!(
        reopened
            .client()
            .set_minimum_miner_gas_price(5_000_000.into())
            .unwrap()
            .wait()
            .unwrap(),
        1
    );
    reopened.shutdown().unwrap();
}

#[test]
fn gas_price_reads_are_bounded_independently_of_unrelated_policy_and_retain_credit() {
    let temp = Temp::new();
    let mut cfg = config();
    cfg.policy.maximum_auth_gas = Unsigned::from_field_bytes(&[1; 4096]).unwrap();
    let worker = Worker::spawn(
        database(&temp),
        NetworkProfile::mainnet(),
        cfg,
        Settings {
            requests: 2,
            ..settings()
        },
    )
    .unwrap();
    let c = worker.client();
    let maximum =
        Unsigned::from_field_bytes(&[255; crate::pool::MAX_MINER_GAS_PRICE_BYTES]).unwrap();
    c.set_minimum_miner_gas_price(maximum.clone())
        .unwrap()
        .wait()
        .unwrap();
    assert!(c.policy_settings(1024).unwrap().wait().is_err());
    assert!(c.bounded_miner_gas_price(1023).unwrap().wait().is_err());
    assert!(c.bounded_miner_gas_price(usize::MAX).is_err());
    let before = c.info().submitted;
    for price in [
        999_999.into(),
        Unsigned::from_field_bytes(&[1; 1025]).unwrap(),
    ] {
        assert!(c.set_minimum_miner_gas_price(price).is_err());
    }
    assert_eq!(c.info().submitted, before);
    let first = c.bounded_miner_gas_price(1024).unwrap().wait().unwrap();
    let second = c.bounded_miner_gas_price(1024).unwrap().wait().unwrap();
    assert_eq!(first.value, maximum);
    assert_eq!(second.value, maximum);
    assert_eq!(
        c.bounded_miner_gas_price(1024).err(),
        Some(Error::Saturated)
    );
    worker.shutdown().unwrap();
    assert_eq!(c.account_query_usage().0, 2);
    drop((first, second));
    assert_eq!(c.account_query_usage(), (0, 0));
}

#[test]
fn accepted_gas_price_updates_are_ordered_and_survive_timeout_drop_and_shutdown() {
    let temp = Temp::new();
    let db = database(&temp);
    let worker = spawn(db.clone());
    let c = worker.client();
    let (release, held) = gate(&c);
    let first = c.set_minimum_miner_gas_price(3_000_000.into()).unwrap();
    let second = c.set_minimum_miner_gas_price(4_000_000.into()).unwrap();
    assert_eq!(
        first.wait_timeout(Duration::from_millis(1)),
        Err(Error::Timeout)
    );
    drop(first);
    worker.request_shutdown();
    release.send(()).unwrap();
    held.wait().unwrap();
    assert_eq!(second.wait().unwrap(), 2);
    worker.shutdown().unwrap();
    let replacement = spawn(db);
    assert_eq!(
        replacement
            .client()
            .bounded_miner_gas_price(1024)
            .unwrap()
            .wait()
            .unwrap()
            .value,
        4_000_000.into()
    );
    replacement.shutdown().unwrap();
}
