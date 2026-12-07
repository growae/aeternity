use super::staging::{stage, stop};
use super::*;
use ae_node::{application, configuration::Configuration, monitor};
use ae_storage::pool::worker;
use ae_tx::{CanonicalTransaction, SignedTransaction, Spend, Transaction, TransactionLeaf};
use ae_types::Hash256;

const A: u8 = 93;
const B: u8 = 94;
const FEE: u64 = 100_000_000_000_000;
fn key(seed: u8) -> ae_crypto::Ed25519SecretKey {
    ae_crypto::Ed25519SecretKey::from_seed(&[seed; 32])
}
fn public(seed: u8) -> String {
    ae_codec::api::encode(
        ae_codec::api::ApiType::AccountPubkey,
        &key(seed).public_key().0,
    )
}
fn private(seed: u8) -> String {
    let mut bytes = vec![seed; 32];
    bytes.extend(key(seed).public_key().0);
    ae_codec::api::encode(ae_codec::api::ApiType::Signature, &bytes)
}
fn lab(persist: bool, signing: bool) -> Lab {
    let lab = Lab::new("on_demand", false);
    lab.write(
        "alloc.json",
        &json!({
            public(A):1_000_000_000_000_000_000u64,
            public(B):1_000_000_000_000_000_000u64
        }),
    );
    let mut config = lab.config();
    config["system"]["dev_mode"] = json!(false);
    config["system"]["offline_mode"] = json!(true);
    config["mining"]["strictly_follow_top"] = json!(true);
    config["chain"]["persist"] = json!(persist);
    config["mining"]["min_miner_gas_price"] = json!(1_000_000_000u64);
    config["monitoring"] = json!({"active":true,"publisher":{
        "pubkey":public(A),"privkey":if signing {private(A)} else {String::new()},
        "autostart":false,"amount":20_000,"fee":FEE,"ttl":2,"interval":3_600_000
    }});
    lab.write("node.json", &config);
    lab
}
async fn within<T>(future: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(10), future)
        .await
        .unwrap()
}
async fn until(mut condition: impl FnMut() -> bool) {
    within(async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
}
async fn launch(lab: &Lab) -> application::Running {
    let mut running = stage(lab).unwrap().open().unwrap().launch().unwrap();
    within(running.start_http()).await.unwrap();
    let monitor = running.handle().monitoring().unwrap();
    until(|| monitor.status().revision.is_some()).await;
    running
}
fn pool(running: &application::Running) -> worker::Client {
    running
        .handle()
        .pow()
        .unwrap()
        .workers()
        .unwrap()
        .bindings()
        .admission
        .current()
        .unwrap()
        .client
}
fn patch(running: &application::Running, publisher: Value) {
    patch_config(running, json!({"monitoring":{"publisher":publisher}}));
}
fn patch_config(running: &application::Running, value: Value) {
    running
        .storage()
        .configuration()
        .update(
            Configuration::from_value(value).unwrap(),
            false,
            None,
            || true,
        )
        .unwrap();
}
fn rotate(running: &application::Running, seed: u8) {
    patch(
        running,
        json!({"pubkey":public(seed),"privkey":private(seed)}),
    );
}
async fn transaction(
    running: &application::Running,
    hash: Hash256,
    seed: u8,
    nonce: u64,
) -> SignedTransaction<Transaction> {
    let pool = pool(running);
    let txs = within(pool.peek(16, None, None).unwrap()).await.unwrap();
    let signed = txs
        .iter()
        .find(|tx| tx.hash() == hash)
        .expect("real accepted spend");
    let spend = spend(signed.as_ref());
    assert_eq!(spend.sender(), key(seed).public_key());
    assert_eq!(spend.recipient().value, key(seed).public_key().0);
    assert_eq!(spend.nonce(), &nonce.into());
    let mut message = b"ae_application_tests".to_vec();
    message.extend(signed.transaction().encode());
    assert_eq!(signed.signatures().len(), 1);
    assert!(ae_crypto::verify_ed25519(
        &key(seed).public_key(),
        &message,
        &signed.signatures()[0]
    ));
    signed.as_ref().clone()
}
fn spend(signed: &SignedTransaction<Transaction>) -> &Spend {
    let TransactionLeaf::Spend(spend) = signed.transaction().leaf() else {
        panic!("spend")
    };
    spend
}
async fn publish(running: &application::Running, seed: u8, nonce: u64) -> Hash256 {
    let hash = within(running.handle().monitoring().unwrap().single_transaction())
        .await
        .unwrap();
    transaction(running, hash, seed, nonce).await;
    hash
}

#[tokio::test]
async fn live_publisher_identity_changes_between_jobs_and_mixed_pair_errors_remain_visible() {
    use ae_node::configuration::{
        resolution::Error as Field,
        updates::{CacheError, PublishError},
    };
    for persist in [false, true] {
        let lab = lab(persist, true);
        let running = launch(&lab).await;
        let monitor = running.handle().monitoring().unwrap();
        publish(&running, A, 1).await;
        let before = running
            .storage()
            .configuration()
            .snapshot()
            .unwrap()
            .revision;
        // General cache updates accept intermediate fields. The next job must
        // report the inconsistent pair, not silently publish with stale A.
        patch(&running, json!({"pubkey":public(B)}));
        let snapshot = running.storage().configuration().snapshot().unwrap();
        assert!(snapshot.revision > before);
        assert_eq!(
            snapshot.configuration.user_map()["monitoring"]["publisher"]["pubkey"],
            json!(public(B))
        );
        assert_eq!(
            within(monitor.single_transaction()).await,
            Err(monitor::Error::Configuration(CacheError::Publication(
                PublishError::Resolution(Field::Field("monitoring_publisher_key_pair"))
            )))
        );
        assert_eq!(monitor.status().publication_attempts, 1);
        patch(&running, json!({"privkey":private(B)}));
        publish(&running, B, 1).await;
        assert_eq!(monitor.status().submitted, 2);
        assert_eq!(monitor.status().queued, 2);
        assert_eq!(monitor.status().publication_attempts, 2);
        assert_eq!(monitor.status().publisher_restarts, 0);
        stop(running).await;
    }
}

#[tokio::test]
async fn public_only_monitor_gains_signing_identity_and_key_clear_stops_future_jobs() {
    let lab = lab(false, false);
    let running = launch(&lab).await;
    let monitor = running.handle().monitoring().unwrap();
    assert_eq!(
        within(monitor.single_transaction()).await,
        Err(monitor::Error::NoSigningKey)
    );
    patch(&running, json!({"privkey":private(A)}));
    publish(&running, A, 1).await;
    patch(&running, json!({"privkey":""}));
    assert_eq!(
        within(monitor.single_transaction()).await,
        Err(monitor::Error::NoSigningKey)
    );
    assert_eq!(monitor.status().publication_attempts, 1);
    assert_eq!(monitor.status().queued, 1);
    assert_eq!(monitor.status().publisher_restarts, 0);
    assert!(running.handle().status().ready);
    stop(running).await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn dispatched_identity_survives_preparation_signing_and_receipt_recovery() {
    use monitor::test_support::PublicationPoint;
    for point in [
        PublicationPoint::BeforePreparation,
        PublicationPoint::BeforeAdmission,
        PublicationPoint::BeforeReceipt,
    ] {
        let lab = lab(false, true);
        let running = launch(&lab).await;
        let monitor = running.handle().monitoring().unwrap();
        let probe = monitor.publication_probe();
        let mut held = probe.hold_next(point);
        let caller = monitor.clone();
        let result = tokio::spawn(async move { caller.single_transaction().await });
        within(held.entered()).await.unwrap();
        let original = if point == PublicationPoint::BeforeReceipt {
            let txs = within(pool(&running).peek(16, None, None).unwrap())
                .await
                .unwrap();
            assert_eq!(txs.len(), 1);
            Some(txs[0].encode())
        } else {
            None
        };
        rotate(&running, B);
        if point == PublicationPoint::BeforeReceipt {
            // Real panic/unwind uses production stable-phase custody recovery.
            probe.exit_next(point);
        }
        held.release().unwrap();
        let hash = within(result).await.unwrap().unwrap();
        let signed = transaction(&running, hash, A, 1).await;
        if let Some(original) = original {
            assert_eq!(signed.encode(), original);
        }
        publish(&running, B, 1).await;
        assert_eq!(monitor.status().submitted, 2);
        assert_eq!(monitor.status().publication_attempts, 2);
        assert_eq!(
            monitor.status().publisher_restarts,
            u64::from(point == PublicationPoint::BeforeReceipt)
        );
        stop(running).await;
    }
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn fee_retry_retains_dispatched_identity_while_numeric_policy_changes() {
    use monitor::test_support::PublicationPoint;
    let lab = lab(false, true);
    let running = launch(&lab).await;
    let monitor = running.handle().monitoring().unwrap();
    let mut held = monitor
        .publication_probe()
        .hold_next(PublicationPoint::BeforeAdmission);
    let caller = monitor.clone();
    let result = tokio::spawn(async move { caller.single_transaction().await });
    within(held.entered()).await.unwrap();
    let fee = 1_000_000_000_000_000u64;
    // The previous candidate has floor 1e14. Raising actual gas price to
    // 1e10 rejects it once; the new configured fee comfortably admits retry.
    patch_config(
        &running,
        json!({
            "mining":{"min_miner_gas_price":10_000_000_000u64},
            "monitoring":{"publisher":{"pubkey":public(B),"privkey":private(B),"amount":37,"fee":fee,"ttl":17}}
        }),
    );
    held.release().unwrap();
    let hash = within(result).await.unwrap().unwrap();
    let signed = transaction(&running, hash, A, 1).await;
    let tx = spend(&signed);
    assert_eq!(tx.amount(), &37.into());
    assert_eq!(tx.fee(), &fee.into());
    assert_eq!(tx.ttl(), &17.into());
    assert!(
        std::str::from_utf8(tx.payload())
            .unwrap()
            .starts_with("0:kh_")
    );
    assert_eq!(monitor.status().publication_attempts, 2);
    publish(&running, B, 1).await;
    assert_eq!(monitor.status().publication_attempts, 3);
    assert_eq!(monitor.status().submitted, 2);
    stop(running).await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn cleared_key_does_not_cancel_owned_receipt_or_shutdown_transfer() {
    use monitor::test_support::PublicationPoint;
    let lab = lab(true, true);
    let running = launch(&lab).await;
    let monitor = running.handle().monitoring().unwrap();
    let mut held = monitor
        .publication_probe()
        .hold_next(PublicationPoint::BeforeReceipt);
    let caller = monitor.clone();
    let result = tokio::spawn(async move { caller.single_transaction().await });
    within(held.entered()).await.unwrap();
    let txs = within(pool(&running).peek(16, None, None).unwrap())
        .await
        .unwrap();
    assert_eq!(txs.len(), 1);
    let original = txs[0].encode();
    let hash = txs[0].hash();
    transaction(&running, hash, A, 1).await;
    patch(&running, json!({"privkey":""}));
    let unchanged = within(pool(&running).peek(16, None, None).unwrap())
        .await
        .unwrap();
    assert_eq!(unchanged[0].encode(), original);
    drop((txs, unchanged));
    running.handle().request_shutdown();
    assert_eq!(monitor.stop_publishing(), Err(monitor::Error::Closed));
    let closing = tokio::spawn(running.shutdown());
    held.release().unwrap();
    assert_eq!(within(result).await.unwrap().unwrap(), hash);
    assert!(within(closing).await.unwrap().unwrap().status().joined);
    assert_eq!(monitor.status().submitted, 1);
    assert_eq!(monitor.status().queued, 1);
    assert_eq!(monitor.status().publication_attempts, 1);
    assert!(monitor.status().publisher_joined && monitor.status().joined);
    assert_eq!(monitor.status().last_transaction, Some(hash));
}

async fn blocks(
    running: &application::Running,
    count: i64,
    kind: ae_sync::chain::on_demand::control::Kind,
) {
    use ae_sync::chain::on_demand::control::Command;
    let h = running.handle();
    let request = h
        .commands()
        .unwrap()
        .client
        .submit(Command::Blocks { count, kind })
        .unwrap();
    // Ordinary production reports retain bounded output credits. Consume them
    // while the real command runs so a long batch can advance its producer.
    let done = within(async {
        let waiting = request.wait();
        tokio::pin!(waiting);
        loop {
            tokio::select! {
                result = &mut waiting => break result.unwrap(),
                _ = tokio::time::sleep(Duration::from_millis(2)) => {
                    while h.try_output().is_some() {}
                }
            }
        }
    })
    .await;
    assert!(done.result.as_ref().unwrap().command.result.is_ok());
}
fn metric_max(running: &application::Running, suffix: &str) -> num_bigint::BigInt {
    use ae_sync::{
        observe::{
            registry::{Reading, Value},
            reporter::Points,
        },
        routing::Part,
    };
    let name = ["ae", "epoch", "aemon"]
        .into_iter()
        .chain(suffix.split('.'))
        .map(Part::atom)
        .collect();
    let Reading::Values(values) = running
        .handle()
        .metrics()
        .unwrap()
        .registry()
        .unwrap()
        .get_value(&name, &Points::default_points())
        .unwrap()
    else {
        panic!("metric values")
    };
    let Value::Integer(max) = &values
        .iter()
        .find(|(name, _)| *name == Part::atom("max"))
        .unwrap()
        .1
    else {
        panic!("integer max")
    };
    max.clone()
}
#[tokio::test]
async fn publisher_rotation_keeps_observer_launch_identity_and_strict_ttl_disposition() {
    use ae_sync::chain::on_demand::control::Kind;
    let lab = lab(false, true);
    let running = launch(&lab).await;
    let monitor = running.handle().monitoring().unwrap();
    let a = publish(&running, A, 1).await;
    rotate(&running, B);
    let b = publish(&running, B, 1).await;
    blocks(&running, 2, Kind::Any).await;
    blocks(&running, 1, Kind::Key).await;
    until(|| {
        monitor.status().revision
            == Some(
                running
                    .storage()
                    .database()
                    .view()
                    .unwrap()
                    .status()
                    .revision,
            )
    })
    .await;
    let view = running.storage().database().view().unwrap();
    assert!(view.location(a).unwrap().is_some());
    assert!(view.location(b).unwrap().is_some());
    drop(view);
    assert_eq!(monitor.status().confirmed, 1);
    assert_eq!(monitor.status().queued, 1);
    assert_eq!(monitor.status().expired, 0);
    assert_eq!(metric_max(&running, "gen_stats.tx.total"), 2.into());
    assert_eq!(metric_max(&running, "gen_stats.tx.monitoring"), 1.into());
    // B is on chain but its account does not match the unchanged observer A.
    // Its existing TTL2 entry is removed only by completed generation 3.
    blocks(&running, 1, Kind::Key).await;
    until(|| {
        monitor.status().revision
            == Some(
                running
                    .storage()
                    .database()
                    .view()
                    .unwrap()
                    .status()
                    .revision,
            )
    })
    .await;
    assert_eq!(monitor.status().expired, 0);
    blocks(&running, 1, Kind::Key).await;
    until(|| monitor.status().expired == 1).await;
    assert_eq!(monitor.status().confirmed, 1);
    assert_eq!(monitor.status().queued, 0);
    stop(running).await;
}

#[cfg(feature = "test-support")]
async fn poll_pending<F: std::future::Future>(mut future: std::pin::Pin<&mut F>) {
    std::future::poll_fn(|cx| {
        assert!(
            future.as_mut().poll(cx).is_pending(),
            "caller completed out of order"
        );
        std::task::Poll::Ready(())
    })
    .await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn repeated_start_during_periodic_job_keeps_one_completion_relative_schedule() {
    use monitor::test_support::PublicationPoint;
    let lab = lab(false, false);
    let running = launch(&lab).await;
    let monitor = running.handle().monitoring().unwrap();
    // The Start eligibility read must see a signing key added after launch.
    patch(&running, json!({"privkey":private(A)}));
    let probe = monitor.publication_probe();
    let mut current = probe.hold_next(PublicationPoint::BeforeAdmission);
    let mut observing = monitor.observation_probe().hold_next();
    within(observing.entered()).await.unwrap();
    for _ in 0..3 {
        monitor.start_publishing().unwrap();
    }
    observing.release().unwrap();
    within(current.entered()).await.unwrap();
    until(|| monitor.status().publishing && monitor.status().outstanding_commands == 0).await;
    // Repeated Starts during the actual periodic job remain one intent. The
    // completion replaces their due deadline with the current one-hour period.
    for _ in 0..3 {
        monitor.start_publishing().unwrap();
    }
    let mut first = Box::pin(monitor.single_transaction());
    let mut second = Box::pin(monitor.single_transaction());
    poll_pending(first.as_mut()).await;
    poll_pending(second.as_mut()).await;
    until(|| monitor.status().outstanding_commands == 2 && monitor.status().publishing).await;
    let mut next = probe.hold_next(PublicationPoint::BeforeAdmission);
    current.release().unwrap();
    within(next.entered()).await.unwrap();
    assert_eq!(monitor.status().submitted, 1);
    let periodic_hash = monitor.status().last_transaction.unwrap();
    transaction(&running, periodic_hash, A, 1).await;
    poll_pending(first.as_mut()).await;
    poll_pending(second.as_mut()).await;
    current = probe.hold_next(PublicationPoint::BeforeAdmission);
    next.release().unwrap();
    within(current.entered()).await.unwrap();
    let first_hash = within(first).await.unwrap();
    transaction(&running, first_hash, A, 2).await;
    assert_eq!(monitor.status().submitted, 2);
    poll_pending(second.as_mut()).await;
    // If a pending immediate periodic trigger survived, fairness would select
    // it ahead of this second Single. Exact accepted hashes/nonces/count expose
    // that extra work; the Stop fence leaves the dispatched job intact.
    monitor.stop_publishing().unwrap();
    until(|| !monitor.status().publishing && monitor.status().outstanding_commands == 1).await;
    current.release().unwrap();
    let second_hash = within(second).await.unwrap();
    transaction(&running, second_hash, A, 3).await;
    until(|| !monitor.status().publication_in_flight && monitor.status().outstanding_commands == 0)
        .await;
    assert_eq!(monitor.status().submitted, 3);
    assert_eq!(monitor.status().publication_attempts, 3);
    assert_eq!(
        within(pool(&running).peek(16, None, None).unwrap())
            .await
            .unwrap()
            .len(),
        3
    );
    stop(running).await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn repeated_start_during_single_keeps_one_due_periodic_job_without_rescheduling_single() {
    use monitor::test_support::PublicationPoint;
    let lab = lab(false, true);
    let running = launch(&lab).await;
    let monitor = running.handle().monitoring().unwrap();
    let probe = monitor.publication_probe();
    let mut current = probe.hold_next(PublicationPoint::BeforeAdmission);
    let mut first = Box::pin(monitor.single_transaction());
    poll_pending(first.as_mut()).await;
    within(current.entered()).await.unwrap();
    for _ in 0..3 {
        monitor.start_publishing().unwrap();
    }
    until(|| monitor.status().publishing && monitor.status().outstanding_commands == 1).await;
    let mut periodic = probe.hold_next(PublicationPoint::BeforeAdmission);
    current.release().unwrap();
    within(periodic.entered()).await.unwrap();
    let first_hash = within(first).await.unwrap();
    transaction(&running, first_hash, A, 1).await;
    assert_eq!(monitor.status().submitted, 1);
    // No Single owns this second job: a Single completion did not overwrite
    // the pending Start deadline. Stop suppresses future periodic intent only.
    assert_eq!(monitor.status().outstanding_commands, 0);
    monitor.stop_publishing().unwrap();
    until(|| !monitor.status().publishing && monitor.status().outstanding_commands == 0).await;
    periodic.release().unwrap();
    until(|| monitor.status().submitted == 2 && !monitor.status().publication_in_flight).await;
    let periodic_hash = monitor.status().last_transaction.unwrap();
    transaction(&running, periodic_hash, A, 2).await;
    assert_ne!(periodic_hash, first_hash);
    assert_eq!(monitor.status().publication_attempts, 2);
    assert_eq!(
        within(pool(&running).peek(16, None, None).unwrap())
            .await
            .unwrap()
            .len(),
        2
    );
    stop(running).await;
}

#[cfg(feature = "test-support")]
#[path = "monitoring_identity/activation.rs"]
mod activation;

#[cfg(feature = "test-support")]
#[path = "monitoring_identity/continuity.rs"]
mod continuity;

#[path = "monitoring_identity/cold_restart.rs"]
mod cold_restart;
