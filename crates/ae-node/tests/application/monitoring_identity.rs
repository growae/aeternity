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
async fn statistics_observed(running: &application::Running) -> monitor::Status {
    let revision = running
        .storage()
        .database()
        .view()
        .unwrap()
        .status()
        .revision;
    let monitor = running.handle().monitoring().unwrap();
    until(|| monitor.status().revision == Some(revision)).await;
    monitor.status()
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn statistics_retirement_drops_only_the_interrupted_generation() {
    use ae_sync::chain::on_demand::control::Kind;
    use monitor::test_support::StatisticsPoint;
    let lab = lab(false, true);
    let running = launch(&lab).await;
    let monitor = running.handle().monitoring().unwrap();
    let first = publish(&running, A, 1).await;
    blocks(&running, 2, Kind::Any).await;
    let initial = statistics_observed(&running).await;
    assert!(
        running
            .storage()
            .database()
            .view()
            .unwrap()
            .location(first)
            .unwrap()
            .is_some()
    );
    let stats = monitor.statistics_probe();
    let mut held = stats.hold_next(StatisticsPoint::BeforeAcquisition);
    stats.retire_next(StatisticsPoint::BeforeAcquisition);
    blocks(&running, 1, Kind::Key).await;
    within(held.entered()).await.unwrap();
    held.release().unwrap();
    let state = statistics_observed(&running).await;
    assert_eq!(state.statistics.restarts, 1);
    assert_eq!(
        state.statistics.requests,
        initial.statistics.requests + 1,
        "retired cast was sent twice"
    );
    assert_eq!(state.statistics.completed, initial.statistics.completed);
    assert_eq!(state.generations, initial.generations + 1);
    assert_eq!((state.confirmed, state.queued), (1, 0));
    assert_eq!(metric_max(&running, "gen_stats.tx.total"), 0.into());
    assert_eq!(metric_max(&running, "gen_stats.tx.monitoring"), 0.into());
    let next = publish(&running, A, 2).await;
    blocks(&running, 1, Kind::Micro).await;
    blocks(&running, 1, Kind::Key).await;
    let status = statistics_observed(&running).await;
    assert!(
        running
            .storage()
            .database()
            .view()
            .unwrap()
            .location(next)
            .unwrap()
            .is_some()
    );
    assert_eq!(status.statistics.requests, initial.statistics.requests + 2);
    assert_eq!(
        status.statistics.completed,
        initial.statistics.completed + 1
    );
    assert_eq!((status.confirmed, status.queued), (2, 0));
    assert_eq!(metric_max(&running, "gen_stats.tx.total"), 1.into());
    assert_eq!(metric_max(&running, "gen_stats.tx.monitoring"), 1.into());
    stop(running).await;
    assert!(monitor.status().statistics.joined && monitor.status().joined);
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn statistics_retirement_captures_the_public_account_once_on_restart() {
    restarted_statistics_filter(true).await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn statistics_retirement_excludes_launch_account_from_restarted_statistics() {
    restarted_statistics_filter(false).await;
}

#[cfg(feature = "test-support")]
async fn restarted_statistics_filter(include_b: bool) {
    use ae_sync::chain::on_demand::control::Kind;
    use monitor::test_support::StatisticsPoint;
    let lab = lab(include_b, true);
    let running = launch(&lab).await;
    let monitor = running.handle().monitoring().unwrap();
    let stats = monitor.statistics_probe();
    let mut held = stats.hold_next(StatisticsPoint::AfterReply);
    stats.retire_next(StatisticsPoint::AfterReply);
    blocks(&running, 1, Kind::Key).await;
    within(held.entered()).await.unwrap();
    let initial = statistics_observed(&running).await;
    assert_eq!(initial.statistics.completed, 1);
    // Only the observer's public setting changes. It is independent of the
    // signing configuration and is read once when this subscriber restarts.
    patch(&running, json!({"pubkey":public(B)}));
    held.release().unwrap();
    until(|| {
        let state = monitor.status();
        state.statistics.restarts == 1 && !state.statistics.registering
    })
    .await;
    let mut barrier = monitor.observation_probe().hold_next();
    within(barrier.entered()).await.unwrap();
    assert_eq!(monitor.status().statistics.completed, 1);
    assert_eq!(monitor.status().statistics.generation, 1);
    // Restore A before the replacement receives a generation. Reading the
    // current configuration on each generation would count just one spend.
    rotate(&running, A);
    barrier.release().unwrap();
    if include_b {
        rotate(&running, B);
        publish(&running, B, 1).await;
        publish(&running, B, 2).await;
        rotate(&running, A);
    }
    publish(&running, A, 1).await;
    blocks(&running, 1, Kind::Micro).await;
    blocks(&running, 1, Kind::Key).await;
    let status = statistics_observed(&running).await;
    assert_eq!(
        (
            status.statistics.generation,
            status.statistics.restarts,
            status.statistics.completed
        ),
        (2, 1, 2)
    );
    assert_eq!(status.confirmed, 1);
    assert_eq!(status.queued, if include_b { 2 } else { 0 });
    assert_eq!(
        metric_max(&running, "gen_stats.tx.total"),
        num_bigint::BigInt::from(if include_b { 3 } else { 1 })
    );
    let expected = if include_b { 2u64 } else { 0 };
    assert_eq!(
        metric_max(&running, "gen_stats.tx.monitoring"),
        expected.into()
    );
    assert!(status.failure.is_none());
    stop(running).await;
    assert!(monitor.status().statistics.joined && monitor.status().joined);
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn statistics_initialization_exhausts_five_permanent_child_attempts() {
    statistics_initialization_failure(false).await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn statistics_initialization_shares_the_publisher_restart_limit() {
    statistics_initialization_failure(true).await;
}

#[cfg(feature = "test-support")]
async fn statistics_initialization_failure(restart_publisher: bool) {
    use ae_sync::chain::on_demand::control::Kind;
    use monitor::test_support::{PublicationPoint, StatisticsPoint};
    let lab = lab(restart_publisher, true);
    let running = launch(&lab).await;
    let monitor = running.handle().monitoring().unwrap();
    if restart_publisher {
        monitor
            .publication_probe()
            .exit_next(PublicationPoint::BeforeReceipt);
        publish(&running, A, 1).await;
        assert_eq!(monitor.status().publisher_restarts, 1);
    }
    let stats = monitor.statistics_probe();
    let mut held = stats.hold_next(StatisticsPoint::AfterReply);
    stats.retire_next(StatisticsPoint::AfterReply);
    blocks(&running, 1, Kind::Key).await;
    within(held.entered()).await.unwrap();
    let first = statistics_observed(&running).await;
    assert_eq!(first.statistics.completed, 1);
    // The schema accepts this partial setting. Initialization is where the
    // observer resolves it. The previous observer has already replied.
    patch(&running, json!({"pubkey":"ak_1"}));
    assert!(monitor.status().failure.is_none());
    held.release().unwrap();
    until(|| monitor.status().failure.is_some()).await;
    assert!(within(running.shutdown()).await.is_err());
    let state = monitor.status();
    assert!(state.joined && state.publisher_joined && state.statistics.joined);
    assert_eq!(state.publisher_restarts, u64::from(restart_publisher));
    assert_eq!(state.statistics.restarts, 5 - state.publisher_restarts);
    assert_eq!(state.failure, Some(monitor::Error::RestartExhausted));
    assert_eq!(
        state.statistics.initialization_failures,
        state.statistics.restarts
    );
    assert_eq!(state.statistics.requests, 1);
    assert_eq!(state.statistics.completed, 1);
    assert_eq!(state.statistics.interrupted, 0);
    assert_eq!(state.statistics.generation, 1);
    assert!(!state.statistics.registering);
    assert_eq!(state.generations, 1);
    assert_eq!(state.metric_errors, first.metric_errors);
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn statistics_initialization_repeats_registration_and_reads_the_corrected_setting() {
    use ae_node::configuration::{
        resolution::Error as Field,
        updates::{CacheError, PublishError},
    };
    use ae_sync::{chain::on_demand::control::Kind, observe::registry, routing::Part};
    use monitor::test_support::StatisticsPoint;
    let lab = lab(false, true);
    let running = launch(&lab).await;
    let monitor = running.handle().monitoring().unwrap();
    let probe = monitor.statistics_probe();
    let mut held = probe.hold_next(StatisticsPoint::AfterReply);
    probe.retire_next(StatisticsPoint::AfterReply);
    blocks(&running, 1, Kind::Key).await;
    within(held.entered()).await.unwrap();
    let first = statistics_observed(&running).await;
    assert_eq!(first.statistics.completed, 1);
    patch(&running, json!({"pubkey":"ak_1"}));
    let registry = running.handle().metrics().unwrap().registry().unwrap();
    let name = ["ae", "epoch", "aemon", "gen_stats", "tx", "monitoring"]
        .into_iter()
        .map(Part::atom)
        .collect();
    let expected = registry.histogram_options(&name).unwrap();
    let mut next = Some(held);
    // Each attempt must restore this histogram BEFORE resolving its filter.
    // Repair the partial setting only on the third attempt.
    for attempt in 1..=3 {
        within(registry.delete(&name).unwrap()).await.unwrap();
        assert_eq!(
            registry.histogram_options(&name),
            Err(registry::Error::NotFound)
        );
        let mut pending = monitor.hold_next_statistics_initialization();
        next.take().unwrap().release().unwrap();
        within(pending.entered()).await.unwrap();
        assert_eq!(registry.histogram_options(&name), Ok(expected.clone()));
        let state = monitor.status();
        assert!(state.failure.is_none());
        assert!(state.statistics.joined && state.statistics.registering);
        assert_eq!(state.statistics.restarts, attempt);
        assert_eq!(state.statistics.initialization_failures, attempt - 1);
        assert_eq!(state.statistics.requests, 1);
        assert_eq!(state.statistics.completed, 1);
        assert_eq!(state.generations, 1);
        if attempt > 1 {
            assert_eq!(
                state.last_error,
                Some(monitor::Error::Configuration(CacheError::Publication(
                    PublishError::Resolution(Field::Field("monitoring_publisher_pubkey"))
                )))
            );
        }
        next = Some(pending);
    }
    patch(&running, json!({"pubkey":public(B)}));
    next.take().unwrap().release().unwrap();
    until(|| !monitor.status().statistics.registering).await;
    assert!(monitor.status().failure.is_none());
    // Manual publication does not start the publisher metric group. Check
    // registration errors separately, before any single-transaction jobs.
    assert_eq!(monitor.status().metric_errors, first.metric_errors);
    rotate(&running, B);
    publish(&running, B, 1).await;
    publish(&running, B, 2).await;
    rotate(&running, A);
    publish(&running, A, 1).await;
    blocks(&running, 1, Kind::Micro).await;
    blocks(&running, 1, Kind::Key).await;
    let state = statistics_observed(&running).await;
    assert_eq!(state.statistics.restarts, 3);
    assert_eq!(state.statistics.initialization_failures, 2);
    assert_eq!(state.statistics.requests, 2);
    assert_eq!(state.statistics.completed, 2);
    assert_eq!(state.statistics.generation, 2);
    assert_eq!(state.statistics.interrupted, 0);
    assert_eq!(state.generations, 2);
    assert_eq!((state.confirmed, state.queued), (1, 2));
    assert_eq!(metric_max(&running, "gen_stats.tx.total"), 3.into());
    assert_eq!(metric_max(&running, "gen_stats.tx.monitoring"), 2.into());
    stop(running).await;
    assert!(monitor.status().statistics.joined && monitor.status().joined);
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn statistics_initialization_shutdown_does_not_spend_another_restart() {
    use ae_sync::chain::on_demand::control::Kind;
    use monitor::test_support::StatisticsPoint;
    let lab = lab(false, true);
    let running = launch(&lab).await;
    let monitor = running.handle().monitoring().unwrap();
    let probe = monitor.statistics_probe();
    let mut held = probe.hold_next(StatisticsPoint::AfterReply);
    probe.retire_next(StatisticsPoint::AfterReply);
    blocks(&running, 1, Kind::Key).await;
    within(held.entered()).await.unwrap();
    statistics_observed(&running).await;
    patch(&running, json!({"pubkey":"ak_1"}));
    let mut first = monitor.hold_next_statistics_initialization();
    held.release().unwrap();
    within(first.entered()).await.unwrap();
    let mut second = monitor.hold_next_statistics_initialization();
    first.release().unwrap();
    within(second.entered()).await.unwrap();
    let closing = tokio::spawn(running.shutdown());
    until(|| monitor.status().joining).await;
    assert!(!closing.is_finished());
    second.release().unwrap();
    assert!(within(closing).await.unwrap().unwrap().status().joined);
    let state = monitor.status();
    assert!(state.failure.is_none());
    assert!(state.joined && state.statistics.joined && state.publisher_joined);
    assert!(!state.statistics.registering);
    assert_eq!(state.statistics.restarts, 2);
    assert_eq!(state.statistics.initialization_failures, 1);
    assert_eq!(state.statistics.generation, 1);
    assert_eq!(state.statistics.completed, 1);
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn statistics_conflict_stops_at_the_failed_metric_and_recovers_on_repair() {
    statistics_conflict_case(true).await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn statistics_conflict_exhausts_the_permanent_worker_without_overwriting_the_counter() {
    statistics_conflict_case(false).await;
}

#[cfg(feature = "test-support")]
async fn statistics_conflict_case(repair: bool) {
    use ae_sync::{
        chain::on_demand::control::Kind,
        observe::{
            registry::{self, Reading, Value as MetricValue},
            reporter::Points,
        },
        routing::{Name, Part},
    };
    use monitor::test_support::StatisticsPoint;
    let lab = lab(!repair, true);
    let running = launch(&lab).await;
    let monitor = running.handle().monitoring().unwrap();
    let probe = monitor.statistics_probe();
    let mut held = probe.hold_next(StatisticsPoint::AfterReply);
    probe.retire_next(StatisticsPoint::AfterReply);
    blocks(&running, 1, Kind::Key).await;
    within(held.entered()).await.unwrap();
    let first = statistics_observed(&running).await;
    assert_eq!(first.statistics.completed, 1);
    let registry = running.handle().metrics().unwrap().registry().unwrap();
    let [prefix, conflict, suffix] =
        ["tx.total", "tx.monitoring", "microblocks.total"].map(|suffix| -> Name {
            ["ae", "epoch", "aemon", "gen_stats"]
                .into_iter()
                .chain(suffix.split('.'))
                .map(Part::atom)
                .collect()
        });
    let expected = registry.histogram_options(&prefix).unwrap();
    for name in [&prefix, &conflict, &suffix] {
        within(registry.delete(name).unwrap()).await.unwrap();
    }
    within(
        registry
            .create(&conflict, registry::Kind::Counter, true)
            .unwrap(),
    )
    .await
    .unwrap();
    registry
        .update(&conflict, &MetricValue::Integer(73.into()))
        .unwrap();
    let failures = if repair { 2 } else { 5 };
    let mut gate = Some(held);
    for attempt in 1..=failures {
        let mut pending = monitor.hold_next_statistics_initialization();
        gate.take().unwrap().release().unwrap();
        within(pending.entered()).await.unwrap();
        assert_eq!(registry.histogram_options(&prefix), Ok(expected.clone()));
        let Reading::Values(values) = registry
            .get_value(&conflict, &Points::default_points())
            .unwrap()
        else {
            panic!("counter still enabled")
        };
        assert_eq!(values[0].1, MetricValue::Integer(73.into()));
        assert_eq!(
            registry.histogram_options(&suffix),
            Err(registry::Error::NotFound),
            "initialization must stop at the conflicting metric"
        );
        let state = monitor.status();
        assert!(state.failure.is_none());
        assert!(state.statistics.registering && state.statistics.joined);
        assert_eq!(state.statistics.restarts, attempt);
        assert_eq!(state.statistics.initialization_failures, attempt - 1);
        if attempt > 1 {
            assert_eq!(
                state.last_error,
                Some(monitor::Error::StatisticsMetricConflict(
                    "gen_stats.tx.monitoring"
                ))
            );
        }
        assert_eq!(state.statistics.completed, 1);
        assert_eq!(state.statistics.requests, 1);
        assert_eq!(state.generations, 1);
        within(registry.delete(&prefix).unwrap()).await.unwrap();
        gate = Some(pending);
    }
    if !repair {
        gate.take().unwrap().release().unwrap();
        until(|| monitor.status().failure.is_some()).await;
        assert!(within(running.shutdown()).await.is_err());
        let state = monitor.status();
        assert!(state.joined && state.publisher_joined && state.statistics.joined);
        assert_eq!(state.failure, Some(monitor::Error::RestartExhausted));
        assert_eq!(
            state.last_error,
            Some(monitor::Error::StatisticsMetricConflict(
                "gen_stats.tx.monitoring"
            ))
        );
        assert_eq!(state.statistics.restarts, 5);
        assert_eq!(state.statistics.initialization_failures, 5);
        assert_eq!(state.statistics.requests, 1);
        assert_eq!(state.statistics.generation, 1);
        assert_eq!(state.metric_errors, first.metric_errors + 5);
        return;
    }
    within(registry.delete(&conflict).unwrap()).await.unwrap();
    gate.take().unwrap().release().unwrap();
    until(|| !monitor.status().statistics.registering).await;
    let state = monitor.status();
    assert!(state.failure.is_none());
    assert_eq!(state.statistics.restarts, 3);
    assert_eq!(state.statistics.initialization_failures, 2);
    assert_eq!(state.statistics.completed, 1);
    assert_eq!(state.metric_errors, first.metric_errors + 2);
    for name in [&prefix, &conflict, &suffix] {
        assert_eq!(registry.histogram_options(name), Ok(expected.clone()));
    }
    publish(&running, A, 1).await;
    blocks(&running, 1, Kind::Micro).await;
    blocks(&running, 1, Kind::Key).await;
    let state = statistics_observed(&running).await;
    assert_eq!(
        (
            state.statistics.generation,
            state.statistics.requests,
            state.statistics.completed
        ),
        (2, 2, 2)
    );
    assert_eq!((state.confirmed, state.queued), (1, 0));
    for suffix in [
        "gen_stats.tx.total",
        "gen_stats.tx.monitoring",
        "gen_stats.microblocks.total",
    ] {
        assert_eq!(metric_max(&running, suffix), 1.into());
    }
    stop(running).await;
    assert!(monitor.status().statistics.joined && monitor.status().joined);
}

#[cfg(feature = "test-support")]
const PUBLISHER_METRICS: [&str; 5] = [
    "publisher.balance",
    "publisher.post_tx.success",
    "publisher.post_tx.max_adjustment",
    "publisher.post_tx.nonce_too_low",
    "publisher.post_tx.nonce_too_high",
];
#[cfg(feature = "test-support")]
fn publisher_metric(index: usize) -> ae_sync::routing::Name {
    ["ae", "epoch", "aemon"]
        .into_iter()
        .chain(PUBLISHER_METRICS[index].split('.'))
        .map(ae_sync::routing::Part::atom)
        .collect()
}

#[cfg(feature = "test-support")]
async fn conflicting_publisher_metric(
    running: &application::Running,
    index: usize,
) -> ae_sync::observe::registry::Client {
    use ae_sync::observe::registry::{Kind, Value};
    let registry = running.handle().metrics().unwrap().registry().unwrap();
    let wrong = if index == 0 {
        Kind::Counter
    } else {
        Kind::Gauge
    };
    let name = publisher_metric(index);
    within(registry.create(&name, wrong, true).unwrap())
        .await
        .unwrap();
    registry.update(&name, &Value::Integer(73.into())).unwrap();
    registry
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn publisher_conflict_stops_at_each_wrong_type_and_requires_a_fresh_manual_start() {
    use ae_sync::observe::{
        registry::{self, Reading, Value as MetricValue},
        reporter::Points,
    };
    for index in 0..PUBLISHER_METRICS.len() {
        let lab = lab(false, true);
        let running = launch(&lab).await;
        let monitor = running.handle().monitoring().unwrap();
        let registry = conflicting_publisher_metric(&running, index).await;
        monitor.start_publishing().unwrap();
        until(|| {
            let state = monitor.status();
            state.publisher_restarts > 0 || state.submitted > 0 || state.failure.is_some()
        })
        .await;
        let state = monitor.status();
        assert_eq!(state.submitted, 0, "failed registration sent a post");
        assert_eq!(state.publisher_restarts, 1);
        let state = publisher_frontier(&monitor, 0).await;
        assert_eq!(
            (
                state.publication_attempts,
                state.outstanding_commands,
                state.queued
            ),
            (0, 0, 0)
        );
        assert!(!state.publishing && !state.publication_in_flight);
        assert!(state.failure.is_none() && state.publisher_joined);
        assert_eq!(state.metric_errors, 1);
        assert_eq!(
            state.last_error,
            Some(monitor::Error::PublisherMetricConflict(
                PUBLISHER_METRICS[index]
            ))
        );
        for pos in 0..PUBLISHER_METRICS.len() {
            let info = registry.metric_info(&publisher_metric(pos));
            if pos <= index {
                assert!(info.is_ok());
            } else {
                assert_eq!(info, Err(registry::Error::NotFound));
            }
        }
        let name = publisher_metric(index);
        let Reading::Values(values) = registry
            .get_value(&name, &Points::default_points())
            .unwrap()
        else {
            panic!("conflicting scalar disabled")
        };
        assert_eq!(values[0].1, MetricValue::Integer(73.into()));
        within(registry.delete(&name).unwrap()).await.unwrap();
        // Clearing the collision leaves the replacement idle until Start.
        let state = publisher_frontier(&monitor, 0).await;
        assert_eq!(state.publication_attempts, 0);
        monitor.start_publishing().unwrap();
        until(|| monitor.status().submitted == 1).await;
        monitor.stop_publishing().unwrap();
        until(|| !monitor.status().publishing).await;
        for pos in 0..PUBLISHER_METRICS.len() {
            assert!(registry.metric_info(&publisher_metric(pos)).is_ok());
        }
        let state = monitor.status();
        assert_eq!(
            (
                state.publisher_restarts,
                state.publication_attempts,
                state.queued
            ),
            (1, 1, 1)
        );
        transaction(&running, state.last_transaction.unwrap(), A, 1).await;
        stop(running).await;
        assert!(monitor.status().joined);
    }
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn publisher_conflict_honors_the_prior_receipt_and_rejects_queued_work() {
    use monitor::test_support::PublicationPoint;
    let lab = lab(true, true);
    let running = launch(&lab).await;
    let monitor = running.handle().monitoring().unwrap();
    let registry = conflicting_publisher_metric(&running, 2).await;
    let mut held = monitor
        .publication_probe()
        .hold_next(PublicationPoint::BeforeReceipt);
    let client = monitor.clone();
    let first = tokio::spawn(async move { client.single_transaction().await });
    within(held.entered()).await.unwrap();
    monitor.start_publishing().unwrap();
    let mut pending = Box::pin(monitor.single_transaction());
    poll_pending(pending.as_mut()).await;
    monitor.start_publishing().unwrap();
    until(|| monitor.status().outstanding_commands == 2).await;
    held.release().unwrap();
    let hash = within(first).await.unwrap().unwrap();
    let result = within(pending).await;
    assert_eq!(
        result,
        Err(monitor::Error::PublisherMetricConflict(
            PUBLISHER_METRICS[2]
        ))
    );
    transaction(&running, hash, A, 1).await;
    let state = publisher_frontier(&monitor, 1).await;
    assert_eq!(
        (
            state.publisher_restarts,
            state.publication_attempts,
            state.queued
        ),
        (1, 1, 1)
    );
    assert_eq!(state.outstanding_commands, 0);
    assert!(!state.publishing && !state.publication_in_flight);
    within(registry.delete(&publisher_metric(2)).unwrap())
        .await
        .unwrap();
    publish(&running, A, 2).await;
    assert_eq!(monitor.status().submitted, 2);
    stop(running).await;
    assert!(monitor.status().publisher_joined && monitor.status().joined);
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn publisher_conflict_reads_live_autostart_and_exhausts_the_restart_limit() {
    let lab = lab(false, true);
    let running = launch(&lab).await;
    let monitor = running.handle().monitoring().unwrap();
    let _registry = conflicting_publisher_metric(&running, 2).await;
    patch(&running, json!({"autostart":true}));
    monitor.start_publishing().unwrap();
    until(|| {
        let state = monitor.status();
        state.failure.is_some() || state.submitted > 0
    })
    .await;
    let state = monitor.status();
    assert_eq!(
        state.submitted, 0,
        "automatic restart published through conflicting metrics"
    );
    assert_eq!(state.failure, Some(monitor::Error::RestartExhausted));
    assert!(within(running.shutdown()).await.is_err());
    let state = monitor.status();
    assert_eq!(state.metric_errors, 6);
    assert_eq!(state.publisher_restarts, 5);
    assert_eq!(state.outstanding_commands, 0);
    assert_eq!(state.publication_attempts, 0);
    assert!(state.publisher_joined && state.joined);
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn publisher_conflict_repair_allows_one_automatic_post_on_the_next_replacement() {
    let lab = lab(false, true);
    let running = launch(&lab).await;
    let monitor = running.handle().monitoring().unwrap();
    let registry = conflicting_publisher_metric(&running, 2).await;
    let mut first = monitor.hold_next_publisher_replacement();
    monitor.start_publishing().unwrap();
    within(first.entered()).await.unwrap();
    patch(&running, json!({"autostart":true}));
    let mut second = monitor.hold_next_publisher_replacement();
    first.release().unwrap();
    within(second.entered()).await.unwrap();
    assert_eq!(monitor.status().publisher_restarts, 1);
    assert_eq!(monitor.status().publication_attempts, 0);
    within(registry.delete(&publisher_metric(2)).unwrap())
        .await
        .unwrap();
    second.release().unwrap();
    let state = publisher_frontier(&monitor, 1).await;
    assert_eq!(
        (
            state.publisher_restarts,
            state.publication_attempts,
            state.queued
        ),
        (2, 1, 1)
    );
    assert_eq!(state.metric_errors, 2);
    assert!(state.publishing && !state.publication_in_flight);
    monitor.stop_publishing().unwrap();
    until(|| !monitor.status().publishing).await;
    transaction(&running, state.last_transaction.unwrap(), A, 1).await;
    stop(running).await;
    assert!(monitor.status().joined);
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn publisher_conflict_stop_during_registration_cancels_prior_and_automatic_posts() {
    let lab = lab(false, true);
    let running = launch(&lab).await;
    let monitor = running.handle().monitoring().unwrap();
    monitor.start_publishing().unwrap();
    let prior = publisher_frontier(&monitor, 1).await;
    assert!(prior.publishing);
    let registry = running.handle().metrics().unwrap().registry().unwrap();
    within(registry.delete(&publisher_metric(2)).unwrap())
        .await
        .unwrap();
    conflicting_publisher_metric(&running, 2).await;
    patch(&running, json!({"autostart":true}));
    let mut held = monitor.hold_next_publisher_replacement();
    monitor.start_publishing().unwrap();
    within(held.entered()).await.unwrap();
    let mut queued = Box::pin(monitor.single_transaction());
    poll_pending(queued.as_mut()).await;
    monitor.start_publishing().unwrap();
    monitor.stop_publishing().unwrap();
    assert_eq!(monitor.status().outstanding_commands, 3);
    held.release().unwrap();
    assert_eq!(
        within(queued).await,
        Err(monitor::Error::PublisherMetricConflict(
            PUBLISHER_METRICS[2]
        ))
    );
    let state = publisher_frontier(&monitor, 1).await;
    assert_eq!(state.publisher_restarts, 1);
    assert_eq!(state.publication_attempts, 1);
    assert_eq!(state.outstanding_commands, 0);
    assert!(!state.publishing && !state.publication_in_flight);
    assert!(state.failure.is_none());
    stop(running).await;
    assert!(monitor.status().joined);
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn publisher_conflict_shutdown_keeps_closed_precedence_for_accepted_callers() {
    let lab = lab(false, true);
    let running = launch(&lab).await;
    let monitor = running.handle().monitoring().unwrap();
    let _registry = conflicting_publisher_metric(&running, 0).await;
    let mut held = monitor.hold_next_publisher_replacement();
    monitor.start_publishing().unwrap();
    within(held.entered()).await.unwrap();
    let mut queued = Box::pin(monitor.single_transaction());
    poll_pending(queued.as_mut()).await;
    let closing = tokio::spawn(running.shutdown());
    until(|| monitor.status().joining).await;
    held.release().unwrap();
    assert_eq!(within(queued).await, Err(monitor::Error::Closed));
    assert!(within(closing).await.unwrap().unwrap().status().joined);
    let state = monitor.status();
    assert_eq!(
        (
            state.publisher_restarts,
            state.publication_attempts,
            state.outstanding_commands
        ),
        (0, 0, 0)
    );
    assert!(state.joined && state.publisher_joined && !state.publishing);
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn publisher_registration_appends_the_post_after_a_waiting_single() {
    registration_arrivals(false).await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn publisher_registration_keeps_both_posts_behind_a_queued_start_and_single() {
    registration_arrivals(true).await;
}

#[cfg(feature = "test-support")]
async fn registration_arrivals(repeat: bool) {
    let lab = lab(false, true);
    let running = launch(&lab).await;
    let monitor = running.handle().monitoring().unwrap();
    let mut registration = monitor.hold_next_publisher_registration();
    monitor.start_publishing().unwrap();
    within(registration.entered()).await.unwrap();
    if repeat {
        monitor.start_publishing().unwrap();
    }
    let mut single = Box::pin(monitor.single_transaction());
    poll_pending(single.as_mut()).await;
    registration.release().unwrap();

    // OTP self-sends only after the entire publisher metric group exists.
    // The caller already in the mailbox owns the first receipt.
    let hash = within(single).await.unwrap();
    let count = if repeat { 3 } else { 2 };
    let state = publisher_frontier(&monitor, count).await;
    monitor.stop_publishing().unwrap();
    until(|| !monitor.status().publishing).await;
    assert_eq!(
        (state.publication_attempts, state.submitted),
        (count, count)
    );
    assert_eq!(state.outstanding_commands, 0);
    assert!(state.publishing && !state.publication_in_flight);
    transaction(&running, hash, A, 1).await;
    transaction(&running, state.last_transaction.unwrap(), A, count).await;
    stop(running).await;
    assert!(monitor.status().joined);
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn publisher_registration_waits_for_an_earlier_single_before_the_next_start() {
    let lab = lab(false, true);
    let running = launch(&lab).await;
    let monitor = running.handle().monitoring().unwrap();
    let mut first = monitor.hold_next_publisher_registration();
    monitor.start_publishing().unwrap();
    within(first.entered()).await.unwrap();
    let mut single = Box::pin(monitor.single_transaction());
    poll_pending(single.as_mut()).await;
    monitor.start_publishing().unwrap();
    let mut second = monitor.hold_next_publisher_registration();
    first.release().unwrap();
    within(second.entered()).await.unwrap();
    assert_eq!(monitor.status().submitted, 1);
    let hash = within(single).await.unwrap();
    transaction(&running, hash, A, 1).await;
    // The first self-post is already queued, ahead of this later caller.
    let mut late = Box::pin(monitor.single_transaction());
    poll_pending(late.as_mut()).await;
    second.release().unwrap();
    let later = within(late).await.unwrap();
    let state = publisher_frontier(&monitor, 4).await;
    assert_eq!(
        (state.publication_attempts, state.outstanding_commands),
        (4, 0)
    );
    transaction(&running, later, A, 3).await;
    transaction(&running, state.last_transaction.unwrap(), A, 4).await;
    stop(running).await;
    assert!(monitor.status().joined);
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn publisher_registration_allows_observation_and_stop_without_a_registry_reply() {
    use ae_sync::chain::on_demand::control::Kind;
    let lab = lab(false, true);
    let running = launch(&lab).await;
    let monitor = running.handle().monitoring().unwrap();
    let previous = monitor.status().revision;
    let mut registration = monitor.hold_next_publisher_registration();
    monitor.start_publishing().unwrap();
    within(registration.entered()).await.unwrap();
    blocks(&running, 1, Kind::Key).await;
    let state = statistics_observed(&running).await;
    assert!(state.revision > previous);
    assert!(state.publishing && state.publisher_registering && !state.publication_in_flight);
    assert_eq!(state.publication_attempts, 0);
    let mut single = Box::pin(monitor.single_transaction());
    poll_pending(single.as_mut()).await;
    monitor.stop_publishing().unwrap();
    let hash = within(single).await.unwrap();
    transaction(&running, hash, A, 1).await;
    let state = publisher_frontier(&monitor, 1).await;
    assert!(!state.publishing && !state.publisher_registering && !state.publication_in_flight);
    assert_eq!(state.outstanding_commands, 0);
    assert!(registration.release().is_err());
    monitor.start_publishing().unwrap();
    let state = publisher_frontier(&monitor, 2).await;
    transaction(&running, state.last_transaction.unwrap(), A, 2).await;
    assert_eq!(
        (state.publisher_restarts, state.publication_attempts),
        (0, 2)
    );
    stop(running).await;
    assert!(monitor.status().joined);
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn publisher_registration_shutdown_closes_pending_callers_without_dispatch() {
    let lab = lab(false, true);
    let running = launch(&lab).await;
    let monitor = running.handle().monitoring().unwrap();
    let mut registration = monitor.hold_next_publisher_registration();
    monitor.start_publishing().unwrap();
    within(registration.entered()).await.unwrap();
    let mut single = Box::pin(monitor.single_transaction());
    poll_pending(single.as_mut()).await;
    let closing = tokio::spawn(running.shutdown());
    assert_eq!(within(single).await, Err(monitor::Error::Closed));
    assert!(within(closing).await.unwrap().unwrap().status().joined);
    assert!(registration.release().is_err());
    let state = monitor.status();
    assert!(
        state.joined && state.publisher_joined && !state.publishing && !state.publisher_registering
    );
    assert_eq!(
        (state.publication_attempts, state.outstanding_commands),
        (0, 0)
    );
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

// Wait for a whole owner iteration after the receipt, including the next
// dispatch decision. The successor is held, so a missing immediate post
// is observable without racing task startup or waiting for a timer to expire.
#[cfg(feature = "test-support")]
async fn publisher_frontier(monitor: &monitor::Handle, submitted: u64) -> monitor::Status {
    until(|| monitor.status().submitted == submitted).await;
    let mut before = monitor.observation_probe().hold_next();
    within(before.entered()).await.unwrap();
    let mut after = monitor.observation_probe().hold_next();
    before.release().unwrap();
    within(after.entered()).await.unwrap();
    after.release().unwrap();
    // A pending registration now spans observation ticks. Wait for its
    // dispatch decision while retaining the same successor barrier.
    until(|| !monitor.status().publisher_registering).await;
    monitor.status()
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn zero_interval_newly_arrived_single_precedes_renewal_after_command_drain() {
    use monitor::test_support::PublicationPoint;
    let lab = lab(false, true);
    let running = launch(&lab).await;
    let monitor = running.handle().monitoring().unwrap();
    patch(&running, json!({"interval":0}));
    // The owner already drained the channel and joined the first child.
    // The receipt is real but its timer has not yet been scheduled.
    let mut joined = monitor.hold_next_publisher_completion();
    monitor.start_publishing().unwrap();
    within(joined.entered()).await.unwrap();
    assert_eq!(monitor.status().publication_attempts, 1);
    assert_eq!(monitor.status().submitted, 0);
    let mut single = Box::pin(monitor.single_transaction());
    poll_pending(single.as_mut()).await;
    assert_eq!(monitor.status().outstanding_commands, 1);
    let probe = monitor.publication_probe();
    let mut second = probe.hold_next(PublicationPoint::BeforeAdmission);
    joined.release().unwrap();
    within(second.entered()).await.unwrap();
    let first = monitor.status().last_transaction.unwrap();
    transaction(&running, first, A, 1).await;
    poll_pending(single.as_mut()).await;
    // Only the next periodic receipt uses the long interval. The zero
    // renewal is already queued and must follow this earlier caller.
    patch(&running, json!({"interval":3_600_000}));
    let mut third = probe.hold_next(PublicationPoint::BeforeAdmission);
    second.release().unwrap();
    within(third.entered()).await.unwrap();
    let status = monitor.status();
    assert_eq!(status.submitted, 2);
    assert_eq!(status.outstanding_commands, 0, "Single must own nonce 2");
    let hash = within(single).await.unwrap();
    assert_eq!(status.last_transaction, Some(hash));
    assert_ne!(first, hash);
    transaction(&running, hash, A, 2).await;
    third.release().unwrap();
    let status = publisher_frontier(&monitor, 3).await;
    assert_eq!(
        (status.publication_attempts, status.submitted, status.queued),
        (3, 3, 3)
    );
    assert!(status.publishing && !status.publication_in_flight && status.failure.is_none());
    let last = status.last_transaction.unwrap();
    assert!(last != first && last != hash);
    transaction(&running, last, A, 3).await;
    monitor.stop_publishing().unwrap();
    until(|| !monitor.status().publishing && monitor.status().outstanding_commands == 0).await;
    stop(running).await;
    assert!(monitor.status().joined && monitor.status().publisher_joined);
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn zero_interval_at_launch_does_not_prioritize_new_starts_after_a_live_update() {
    ordered_renewals(IntervalChange::LaunchZero).await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn zero_interval_live_renewal_stays_between_earlier_and_later_singles() {
    ordered_renewals(IntervalChange::LiveZero).await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn zero_interval_full_fifo_advances_both_classes_while_singles_are_replenished() {
    ordered_renewals(IntervalChange::FullQueue).await;
}

#[cfg(feature = "test-support")]
#[derive(Clone, Copy)]
enum IntervalChange {
    LaunchZero,
    LiveZero,
    FullQueue,
}

#[cfg(feature = "test-support")]
async fn ordered_renewals(case: IntervalChange) {
    use monitor::test_support::PublicationPoint;
    use std::collections::VecDeque;
    const LONG: u64 = 3_600_000;
    let (initial, periodic, total): (u64, &[u64], u64) = match case {
        IntervalChange::LaunchZero => (0, &[1, 5, 6], 6),
        IntervalChange::LiveZero => (LONG, &[1, 5], 6),
        IntervalChange::FullQueue => (0, &[1, 10], 16),
    };
    let lab = lab(false, true);
    let mut config = lab.config();
    config["monitoring"]["publisher"]["interval"] = json!(initial);
    config["mempool"] = json!({"nonce_offset":32});
    lab.write("node.json", &config);
    let running = launch(&lab).await;
    let monitor = running.handle().monitoring().unwrap();
    let probe = monitor.publication_probe();
    let mut held = Some(probe.hold_next(PublicationPoint::BeforeReceipt));
    monitor.start_publishing().unwrap();
    within(held.as_mut().unwrap().entered()).await.unwrap();
    if matches!(case, IntervalChange::LaunchZero) {
        monitor.start_publishing().unwrap();
        monitor.start_publishing().unwrap();
    }
    until(|| monitor.status().outstanding_commands == 0 && monitor.status().publishing).await;
    let mut singles = VecDeque::new();
    let mut accepted = Vec::new();
    for nonce in 1..=total {
        // Hold the first receipt and each later admission. A zero renewal
        // belongs behind queued callers and ahead of subsequent arrivals.
        let arrivals = match (case, nonce) {
            (IntervalChange::FullQueue, 1) => 8,
            (_, 1) => 3,
            (IntervalChange::LiveZero, 2) | (IntervalChange::FullQueue, 3..=8) => 1,
            _ => 0,
        };
        for _ in 0..arrivals {
            let mut single = Box::pin(monitor.single_transaction());
            poll_pending(single.as_mut()).await;
            singles.push_back(single);
        }
        assert_eq!(monitor.status().outstanding_commands, singles.len());
        if singles.len() == 8 {
            assert_eq!(
                within(monitor.single_transaction()).await,
                Err(monitor::Error::Busy)
            );
            assert_eq!(monitor.start_publishing(), Err(monitor::Error::Busy));
        }
        let interval = match (case, nonce) {
            (IntervalChange::LiveZero, 1) => Some(0),
            (IntervalChange::LiveZero, 2)
            | (IntervalChange::LaunchZero, 1)
            | (IntervalChange::FullQueue, 10) => Some(LONG),
            _ => None,
        };
        if let Some(value) = interval {
            patch(&running, json!({"interval":value}));
        }
        let mut next = (nonce < total).then(|| probe.hold_next(PublicationPoint::BeforeAdmission));
        held.take().unwrap().release().unwrap();
        let status = publisher_frontier(&monitor, nonce).await;
        assert_eq!(
            status.publication_in_flight,
            nonce < total,
            "successor after nonce {nonce}"
        );
        assert_eq!(
            (status.publication_attempts, status.submitted, status.queued),
            (nonce, nonce, nonce as usize)
        );
        assert!(status.publishing && status.failure.is_none());
        let hash = status.last_transaction.unwrap();
        transaction(&running, hash, A, nonce).await;
        assert!(!accepted.contains(&hash));
        accepted.push(hash);
        let is_single = !periodic.contains(&nonce);
        assert_eq!(
            status.outstanding_commands,
            singles.len() - usize::from(is_single),
            "Single receipts after nonce {nonce}"
        );
        if is_single {
            assert_eq!(within(singles.pop_front().unwrap()).await.unwrap(), hash);
        }
        for single in &mut singles {
            poll_pending(single.as_mut()).await;
        }
        if let Some(next) = &mut next {
            within(next.entered()).await.unwrap();
        }
        held = next;
    }
    assert!(singles.is_empty());
    assert_eq!(
        within(pool(&running).peek(16, None, None).unwrap())
            .await
            .unwrap()
            .len(),
        accepted.len()
    );
    monitor.stop_publishing().unwrap();
    until(|| !monitor.status().publishing && monitor.status().outstanding_commands == 0).await;
    stop(running).await;
    assert!(monitor.status().joined && monitor.status().publisher_joined);
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn repeated_start_during_periodic_job_follows_mailbox_order_for_queued_starts_and_singles() {
    mixed_publisher_receipts(1).await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn repeated_start_during_older_posts_keeps_later_singles_ahead_of_new_self_posts() {
    mixed_publisher_receipts(2).await;
}

#[cfg(feature = "test-support")]
async fn mixed_publisher_receipts(single_arrival: u64) {
    use monitor::test_support::PublicationPoint;
    let lab = lab(false, false);
    // Six periodic posts and two Singles can all be pending in the pool.
    let mut config = lab.config();
    config["mempool"] = json!({"nonce_offset":16});
    lab.write("node.json", &config);
    let running = launch(&lab).await;
    let monitor = running.handle().monitoring().unwrap();
    patch(&running, json!({"privkey":private(A)}));
    let probe = monitor.publication_probe();
    let mut current = Some(probe.hold_next(PublicationPoint::BeforeAdmission));
    let mut observing = monitor.observation_probe().hold_next();
    within(observing.entered()).await.unwrap();
    for _ in 0..3 {
        monitor.start_publishing().unwrap();
    }
    observing.release().unwrap();
    within(current.as_mut().unwrap().entered()).await.unwrap();
    until(|| monitor.status().publishing && monitor.status().outstanding_commands == 0).await;
    for _ in 0..3 {
        monitor.start_publishing().unwrap();
    }
    let mut first = Box::pin(monitor.single_transaction());
    let mut second = Box::pin(monitor.single_transaction());
    until(|| monitor.status().outstanding_commands == 0 && monitor.status().publishing).await;
    let mut accepted = vec![];
    for nonce in 1..=8u64 {
        // The admission at this nonce is held. For arrival 2 the second
        // Start batch was accepted a whole dispatch earlier. Its self-posts
        // still belong behind both Singles because post 3 is still pending.
        if nonce == single_arrival {
            poll_pending(first.as_mut()).await;
            poll_pending(second.as_mut()).await;
            until(|| monitor.status().outstanding_commands == 2 && monitor.status().publishing)
                .await;
        }
        let mut next = (nonce < 8).then(|| probe.hold_next(PublicationPoint::BeforeAdmission));
        current.take().unwrap().release().unwrap();
        let status = publisher_frontier(&monitor, nonce).await;
        assert_eq!(
            status.publication_in_flight,
            nonce < 8,
            "post after nonce {nonce}"
        );
        assert_eq!(status.publication_attempts, nonce);
        assert_eq!(status.submitted, nonce);
        assert!(status.publishing && status.failure.is_none());
        let hash = status.last_transaction.unwrap();
        transaction(&running, hash, A, nonce).await;
        assert!(!accepted.contains(&hash));
        accepted.push(hash);
        // The first three Starts already queued their posts. The next three
        // Starts run with both Singles waiting, so their self-posts come last.
        let outstanding = if nonce < single_arrival {
            0
        } else {
            usize::from(nonce < 4) + usize::from(nonce < 5)
        };
        assert_eq!(
            status.outstanding_commands, outstanding,
            "Single receipts after nonce {nonce}"
        );
        if (single_arrival..4).contains(&nonce) {
            poll_pending(first.as_mut()).await;
        } else if nonce == 4 {
            assert_eq!(within(first.as_mut()).await.unwrap(), hash);
        }
        if (single_arrival..5).contains(&nonce) {
            poll_pending(second.as_mut()).await;
        } else if nonce == 5 {
            assert_eq!(within(second.as_mut()).await.unwrap(), hash);
        }
        if let Some(held) = &mut next {
            within(held.entered()).await.unwrap();
        }
        current = next;
    }
    assert_eq!(monitor.status().outstanding_commands, 0);
    assert_eq!(
        within(pool(&running).peek(16, None, None).unwrap())
            .await
            .unwrap()
            .len(),
        8
    );
    monitor.stop_publishing().unwrap();
    until(|| !monitor.status().publishing).await;
    stop(running).await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn repeated_start_during_receipt_keeps_an_earlier_due_timer_across_interval_changes() {
    use monitor::test_support::PublicationPoint;
    let lab = lab(true, true);
    let running = launch(&lab).await;
    let monitor = running.handle().monitoring().unwrap();
    let probe = monitor.publication_probe();
    let mut first = probe.hold_next(PublicationPoint::BeforeReceipt);
    monitor.start_publishing().unwrap();
    within(first.entered()).await.unwrap();
    monitor.start_publishing().unwrap();
    until(|| monitor.status().outstanding_commands == 0).await;
    // The first post was dispatched at a one-hour interval. Its actual
    // completion reads zero. Two immediate posts must now be eligible.
    patch(&running, json!({"interval":0}));
    let mut second = probe.hold_next(PublicationPoint::BeforeAdmission);
    first.release().unwrap();
    let status = publisher_frontier(&monitor, 1).await;
    assert!(status.publication_in_flight);
    transaction(&running, status.last_transaction.unwrap(), A, 1).await;
    within(second.entered()).await.unwrap();
    // Delay only this successor. The other already-due post must survive.
    patch(&running, json!({"interval":3_600_000}));
    let mut third = probe.hold_next(PublicationPoint::BeforeAdmission);
    second.release().unwrap();
    let status = publisher_frontier(&monitor, 2).await;
    assert!(status.publication_in_flight, "second timer overwritten");
    transaction(&running, status.last_transaction.unwrap(), A, 2).await;
    within(third.entered()).await.unwrap();
    third.release().unwrap();
    let status = publisher_frontier(&monitor, 3).await;
    assert!(status.publishing && !status.publication_in_flight);
    assert_eq!(
        (status.submitted, status.publication_attempts, status.queued),
        (3, 3, 3)
    );
    transaction(&running, status.last_transaction.unwrap(), A, 3).await;
    monitor.stop_publishing().unwrap();
    until(|| !monitor.status().publishing).await;
    stop(running).await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn repeated_start_during_held_job_rejects_overload_and_reclaims_stopped_timers() {
    use monitor::test_support::PublicationPoint;
    let lab = lab(false, true);
    let running = launch(&lab).await;
    let monitor = running.handle().monitoring().unwrap();
    let mut held = monitor
        .publication_probe()
        .hold_next(PublicationPoint::BeforeReceipt);
    monitor.start_publishing().unwrap();
    within(held.entered()).await.unwrap();
    until(|| monitor.status().outstanding_commands == 0).await;
    // One in flight and 63 queued periodic starts. Stop remains admissible.
    for _ in 1..64 {
        monitor.start_publishing().unwrap();
        until(|| monitor.status().outstanding_commands == 0).await;
    }
    assert_eq!(monitor.start_publishing(), Err(monitor::Error::Capacity));
    assert_eq!(monitor.status().publication_attempts, 1);
    monitor.stop_publishing().unwrap();
    until(|| !monitor.status().publishing && monitor.status().outstanding_commands == 0).await;
    monitor.start_publishing().unwrap();
    until(|| monitor.status().publishing).await;
    monitor.stop_publishing().unwrap();
    until(|| !monitor.status().publishing).await;
    held.release().unwrap();
    let status = publisher_frontier(&monitor, 1).await;
    assert!(!status.publishing && !status.publication_in_flight);
    assert_eq!(status.publication_attempts, 1);
    transaction(&running, status.last_transaction.unwrap(), A, 1).await;
    stop(running).await;
    assert_eq!(monitor.start_publishing(), Err(monitor::Error::Closed));
    assert_eq!(monitor.status().outstanding_commands, 0);
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn repeated_start_during_single_stop_cancels_all_undispatched_periodic_posts() {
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
