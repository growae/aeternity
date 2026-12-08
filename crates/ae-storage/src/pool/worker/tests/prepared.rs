use super::*;
fn captured(client: &Client) -> PreparedReceived {
    let Received::Miss(miss) = client.prepare_received(tx()).unwrap() else {
        panic!("new cache miss")
    };
    miss.prepare_call().unwrap()
}
#[test]
fn prepared_call_runs_outside_worker_and_late_receipt_commits_once_after_timeout() {
    let temp = Temp::new();
    let db = database(&temp);
    let worker = spawn(db.clone());
    let client = worker.client();
    until(&client, |i| i.background_runs > 0 && !i.in_flight);
    let cursor = client.event_cursor();
    let (release, gate) = gate(&client);
    let prepared = captured(&client);
    // Preparation completed with the server still held; none of its read or
    // configuration guards survive into the immutable queued admission.
    assert_eq!(client.info().queued, 0);
    let mut changed = config();
    changed.policy.tx_ttl = 1.into();
    changed.policy.minimum_miner_gas_price = u64::MAX.into();
    let config_reply = client
        .reconfigure(changed.policy, changed.failures)
        .unwrap();
    let target = client.sync_target(100).unwrap();
    let accepted = prepared.submit().unwrap();
    assert_eq!(client.info().queued, 3);
    assert_eq!(
        accepted.wait_timeout(Duration::from_millis(1)),
        Err(Error::Timeout)
    );
    assert_eq!(
        db.pool_view().unwrap().location(tx().hash()).unwrap(),
        Location::Unknown
    );
    release.send(()).unwrap();
    gate.wait().unwrap();
    config_reply.wait().unwrap();
    target.wait().unwrap();
    assert!(matches!(
        accepted.wait().unwrap().outcome,
        PushOutcome::Accepted {
            inserted: true,
            event: Event::Received,
            ..
        }
    ));
    assert_eq!(
        client
            .inspect(tx().hash())
            .unwrap()
            .wait()
            .unwrap()
            .value
            .expires,
        120.into()
    );
    assert_eq!(client.gossip_cache().stats().unwrap().miss, 1.into());
    assert_eq!(client.gossip_cache().stats().unwrap().hit, 0.into());
    let events = client.events_after(&cursor, 2).unwrap().events;
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].transaction, tx());
    assert_eq!(events[0].event, Event::Received);
    client.delete(tx().hash()).unwrap().wait().unwrap();
    client.gossip_cache().reset().unwrap();
    let mut reentry = config();
    reentry.policy.allow_reentry = true;
    reentry.policy.tx_ttl = 7.into();
    client
        .reconfigure(reentry.policy, reentry.failures)
        .unwrap()
        .wait()
        .unwrap();
    // The fallback snapshot was published by reconfigure before its receipt.
    let prepared = captured(&client);
    let mut recovered = config();
    recovered.policy.tx_ttl = 2.into();
    client.recover(recovered).unwrap().wait().unwrap();
    prepared.submit().unwrap().wait().unwrap();
    assert_eq!(
        client
            .inspect(tx().hash())
            .unwrap()
            .wait()
            .unwrap()
            .value
            .expires,
        7.into()
    );
    assert!(worker.shutdown().unwrap().joined);
    drop(client);
    drop(db);
    let db = database(&temp);
    assert_eq!(
        db.pool_view().unwrap().members(2).unwrap(),
        vec![tx().hash()]
    );
    let worker = spawn(db.clone());
    assert_eq!(
        worker.client().peek(2, None, None).unwrap().wait().unwrap(),
        vec![tx()]
    );
    assert!(worker.shutdown().unwrap().joined);
    db.view().unwrap().verify_tip().unwrap();
}
