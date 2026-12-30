use super::staging::{stage, stop};
use super::*;
use ae_node::{application, configuration::Configuration};
use ae_storage::pool::worker;
use ae_tx::{Spend, TransactionLeaf};
use ae_types::Hash256;

const INITIAL_FEE: u64 = 100_000_000_000_000;
const UPDATED_FEE: u64 = 200_000_000_000_000;

fn lab(persist: bool) -> Lab {
    let lab = Lab::new("on_demand", false);
    let key = ae_crypto::Ed25519SecretKey::from_seed(&[93; 32]);
    let mut private = vec![93; 32];
    private.extend(key.public_key().0);
    let account = ae_codec::api::encode(ae_codec::api::ApiType::AccountPubkey, &key.public_key().0);
    lab.write(
        "alloc.json",
        &json!({account.clone():1_000_000_000_000_000_000u64}),
    );
    let mut config = lab.config();
    config["system"]["dev_mode"] = json!(false);
    config["system"]["offline_mode"] = json!(true);
    config["mining"]["strictly_follow_top"] = json!(true);
    config["chain"]["persist"] = json!(persist);
    config["mining"]["min_miner_gas_price"] = json!(1_000_000_000u64);
    config["monitoring"] = json!({"active":true,"publisher":{
        "pubkey":account,
        "privkey":ae_codec::api::encode(ae_codec::api::ApiType::Signature,&private),
        "autostart":false,"amount":20_000,"fee":INITIAL_FEE,"ttl":10,"interval":3_600_000
    }});
    lab.write("node.json", &config);
    lab
}
async fn launch(plan: &application::Plan) -> application::Running {
    let mut running = plan.clone().open().unwrap().launch().unwrap();
    within(running.start_http()).await.unwrap();
    running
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
fn patch(running: &application::Running, value: Value) {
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
async fn spend(running: &application::Running, hash: Hash256) -> Spend {
    let txs = within(pool(running).peek(100, None, None).unwrap())
        .await
        .unwrap();
    let signed = txs
        .iter()
        .find(|tx| tx.hash() == hash)
        .expect("actual accepted pool transaction");
    let TransactionLeaf::Spend(tx) = signed.transaction().leaf() else {
        panic!("monitor self spend")
    };
    let key = ae_crypto::Ed25519SecretKey::from_seed(&[93; 32]).public_key();
    assert_eq!(tx.sender(), key);
    assert_eq!(tx.recipient().value, key.0);
    tx.clone()
}
fn fields(tx: &Spend, amount: u64, fee: u64, ttl: u64, nonce: u64) {
    assert_eq!(tx.amount(), &amount.into());
    assert_eq!(tx.fee(), &fee.into());
    assert_eq!(tx.ttl(), &ttl.into());
    assert_eq!(tx.nonce(), &nonce.into());
}
async fn publish(running: &application::Running) -> Spend {
    let hash = within(running.handle().monitoring().unwrap().single_transaction())
        .await
        .unwrap();
    spend(running, hash).await
}

#[tokio::test]
async fn effective_mode_selects_the_monitor_without_disabling_metrics() {
    use ae_node::configuration::resolution::ApplicationMode::*;
    use ae_sync::{
        observe::{registry, reporter::Points},
        routing::Part,
    };

    let posted = ["ae", "epoch", "aemon", "publisher", "post_tx", "success"]
        .into_iter()
        .map(Part::atom)
        .collect();
    let point = Part::atom("value");
    let points = Points::One(point.clone());
    for (mode, dev, offline, maintenance) in [
        (Normal, false, false, false),
        (Development, true, false, false),
        (Offline, false, true, false),
        (Offline, true, true, false),
        (Maintenance, false, false, true),
        (Maintenance, true, false, true),
        (Maintenance, false, true, true),
        (Maintenance, true, true, true),
    ] {
        let lab = lab(false);
        let mut config = lab.config();
        config["system"]["dev_mode"] = json!(dev);
        config["system"]["offline_mode"] = json!(offline);
        config["system"]["maintenance_mode"] = json!(maintenance);
        let selected = matches!(mode, Normal | Offline);
        config["monitoring"]["publisher"]["autostart"] = json!(!selected);
        lab.write("node.json", &config);

        let running = stage(&lab).unwrap().open().unwrap().launch().unwrap();
        let handle = running.handle();
        until(|| handle.status().ready).await;
        assert_eq!(handle.mode(), mode);
        assert_eq!(handle.development_emitter().is_some(), mode == Development);
        let registry = handle.metrics().unwrap().registry().unwrap();
        assert!(registry.info().running);
        assert!(matches!(
            registry.get_value(&registry::predefined::name("tx_pool.push"), &points),
            Ok(registry::Reading::Values(_))
        ));
        let monitor = handle.monitoring();
        assert_eq!(monitor.is_some(), selected);
        if let Some(monitor) = &monitor {
            until(|| monitor.status().revision.is_some()).await;
            // A manual single uses the pool without starting the periodic
            // publisher or installing its counters.
            assert_eq!(
                registry.get_value(&posted, &points),
                Err(registry::Error::NotFound)
            );
            fields(&publish(&running).await, 20_000, INITIAL_FEE, 10, 1);
            assert_eq!(monitor.status().submitted, 1);
            assert_eq!(
                registry.get_value(&posted, &points),
                Err(registry::Error::NotFound)
            );
            monitor.start_publishing().unwrap();
            until(|| monitor.status().submitted == 2).await;
            monitor.stop_publishing().unwrap();
            assert_eq!(
                registry.get_value(&posted, &points),
                Ok(registry::Reading::Values(vec![(
                    point.clone(),
                    registry::Value::Integer(1.into())
                )]))
            );
        } else {
            patch(&running, json!({"monitoring":{"publisher":{"amount":37}}}));
            let state = running.storage().configuration().snapshot().unwrap();
            let monitoring = &state.configuration.user_map()["monitoring"];
            assert_eq!(monitoring["active"], true);
            assert_eq!(monitoring["publisher"]["amount"], 37);
            assert!(handle.monitoring().is_none());
            assert_eq!(
                registry.get_value(&posted, &points),
                Err(registry::Error::NotFound)
            );
            // A concurrent commit can invalidate the view used by peek. Only
            // retry a conflicted read, never a nonempty result.
            let mut retries = 0;
            let pending = loop {
                match within(pool(&running).peek(10, None, None).unwrap()).await {
                    Err(worker::Error::Service(ae_storage::pool::Failure::Repository(
                        ae_chain::repository::Error::Conflict,
                    ))) if retries < 4 => {
                        retries += 1;
                        tokio::task::yield_now().await;
                    }
                    result => break result.unwrap(),
                }
            };
            assert!(pending.is_empty());
        }
        stop(running).await;
        assert!(registry.info().joined);
        if let Some(monitor) = monitor {
            assert!(monitor.status().joined);
        }
    }
}

#[tokio::test]
async fn dormant_monitor_skips_the_publisher_timer_until_its_role_is_selected() {
    for (dev, offline, maintenance) in [
        (true, false, false),
        (true, true, true),
        (true, true, false),
        (false, false, false),
    ] {
        let lab = lab(false);
        let mut config = lab.config();
        config["system"]["dev_mode"] = json!(dev);
        config["system"]["offline_mode"] = json!(offline);
        config["system"]["maintenance_mode"] = json!(maintenance);
        // A valid configuration integer outside the publisher timer's u64 domain.
        config["monitoring"]["publisher"]["interval"] =
            serde_json::from_str("18446744073709551616").unwrap();
        lab.write("node.json", &config);
        let result = stage(&lab).unwrap().open().unwrap().launch();
        if maintenance || (dev && !offline) {
            let running = result.unwrap();
            until(|| running.handle().status().ready).await;
            assert!(running.handle().monitoring().is_none());
            stop(running).await;
        } else {
            let error = result.err().unwrap();
            assert_eq!(error.phase, "runtime launch");
            assert!(error.detail().contains("monitoring_publisher_interval"));
        }
    }
}

#[tokio::test]
async fn joined_maintenance_resets_monitor_tracking_and_keeps_the_pool_entry() {
    use ae_node::monitor::Continuity;
    let lab = lab(false);
    let original = stage(&lab).unwrap();
    let running = launch(&original).await;
    let storage = running.storage().clone();
    let monitor = running.handle().monitoring().unwrap();
    let hash = within(monitor.single_transaction()).await.unwrap();
    assert_eq!(monitor.status().queued, 1);
    let mut config = lab.config();
    config["system"]["maintenance_mode"] = json!(true);
    lab.write("node.json", &config);
    let bound = stage(&lab).unwrap().bind(&storage).unwrap();
    stop(running).await;
    let mut dormant = bound.activate().unwrap().launch().unwrap();
    until(|| dormant.handle().status().ready).await;
    assert!(within(dormant.settle_configuration()).await.is_err());
    assert!(within(dormant.start_http()).await.unwrap().is_empty());
    within(dormant.settle_configuration()).await.unwrap();
    assert!(dormant.handle().monitoring().is_none());
    stop(dormant).await;
    let mut resumed = original
        .bind(&storage)
        .unwrap()
        .activate()
        .unwrap()
        .launch()
        .unwrap();
    within(resumed.start_http()).await.unwrap();
    let monitor = resumed.handle().monitoring().unwrap();
    until(|| monitor.status().revision.is_some()).await;
    assert_eq!(
        monitor.status().continuity,
        Continuity::ResetDisabled { discarded: 1 }
    );
    assert_eq!(monitor.status().queued, 0);
    fields(&spend(&resumed, hash).await, 20_000, INITIAL_FEE, 10, 1);
    stop(resumed).await;
}

#[tokio::test]
async fn monitoring_configuration_notify_false_updates_next_spend_without_starting_periodic_posts()
{
    for persist in [false, true] {
        let lab = lab(persist);
        let running = launch(&stage(&lab).unwrap()).await;
        let monitor = running.handle().monitoring().unwrap();
        let original_chain = running.storage().database().view().unwrap().status();
        fields(&publish(&running).await, 20_000, INITIAL_FEE, 10, 1);
        patch(
            &running,
            json!({"monitoring":{"publisher":{
                "amount":37,"fee":UPDATED_FEE,"ttl":17,"interval":0
            }}}),
        );
        fields(&publish(&running).await, 37, UPDATED_FEE, 17, 2);
        assert_eq!(monitor.status().submitted, 2);
        assert!(!monitor.status().publishing);
        assert_eq!(monitor.status().last_error, None);
        assert_eq!(
            running.storage().database().view().unwrap().status(),
            original_chain
        );
        stop(running).await;
    }
}

#[tokio::test]
async fn monitoring_configuration_survives_joined_replacement_and_failed_candidate_recovery() {
    use ae_node::monitor::{Error as MonitorError, PublicationState};
    for persist in [false, true] {
        for commit_candidate in [false, true] {
            let lab = lab(persist);
            let original = stage(&lab).unwrap();
            let running = launch(&original).await;
            let storage = running.storage().clone();
            let cache = storage.configuration();
            patch(
                &running,
                json!({"monitoring":{"publisher":{"amount":37,"fee":UPDATED_FEE,"ttl":17,"interval":1234}}}),
            );
            fields(&publish(&running).await, 37, UPDATED_FEE, 17, 1);
            let mut guard = cache.begin_transition().unwrap();
            let mut config = lab.config();
            config["monitoring"]["publisher"]["ttl"] = json!(23);
            lab.write("node.json", &config);
            let candidate = stage(&lab).unwrap();
            let bound = candidate.clone().bind_reload(&storage, &guard).unwrap();
            stop(running).await;
            let mut running = bound.activate().unwrap().launch().unwrap();
            within(running.start_http()).await.unwrap();
            let monitor = running.handle().monitoring().unwrap();
            assert_eq!(monitor.status().publication, PublicationState::Pending);
            assert_eq!(
                within(monitor.single_transaction()).await,
                Err(MonitorError::Unavailable)
            );
            within(running.apply_reload(&original, &candidate, &mut guard))
                .await
                .unwrap();
            assert_eq!(monitor.status().publication, PublicationState::Ready);
            assert_eq!(
                within(monitor.single_transaction()).await,
                Err(MonitorError::Unavailable)
            );
            assert_eq!(monitor.status().publication_attempts, 0);
            assert_eq!(
                cache.snapshot().unwrap().configuration.user_map()["monitoring"]["publisher"]["interval"],
                json!(1234)
            );
            if commit_candidate {
                guard.commit().unwrap();
                fields(&publish(&running).await, 37, UPDATED_FEE, 23, 2);
                stop(running).await;
            } else {
                stop(running).await;
                guard.prepare_rollback().unwrap();
                let mut recovered = original
                    .clone()
                    .bind_reload(&storage, &guard)
                    .unwrap()
                    .activate()
                    .unwrap()
                    .launch()
                    .unwrap();
                within(recovered.start_http()).await.unwrap();
                within(recovered.recover_reload(&mut guard)).await.unwrap();
                let monitor = recovered.handle().monitoring().unwrap();
                assert_eq!(monitor.status().publication, PublicationState::Ready);
                assert_eq!(
                    within(monitor.single_transaction()).await,
                    Err(MonitorError::Unavailable)
                );
                guard.commit().unwrap();
                fields(&publish(&recovered).await, 37, UPDATED_FEE, 17, 2);
                assert_eq!(
                    cache.snapshot().unwrap().configuration.user_map()["monitoring"]["publisher"]["interval"],
                    json!(1234)
                );
                stop(recovered).await;
            }
        }
    }
}

#[tokio::test]
async fn monitoring_configuration_new_ttl_does_not_extend_an_already_published_queue_entry() {
    use ae_sync::chain::on_demand::control::{Command, Kind};
    let lab = lab(false);
    let running = launch(&stage(&lab).unwrap()).await;
    let monitor = running.handle().monitoring().unwrap();
    patch(&running, json!({"monitoring":{"publisher":{"ttl":1}}}));
    fields(&publish(&running).await, 20_000, INITIAL_FEE, 1, 1);
    patch(&running, json!({"monitoring":{"publisher":{"ttl":100}}}));
    let h = running.handle();
    let request = h
        .commands()
        .unwrap()
        .client
        .submit(Command::Blocks {
            // The third key closes generation two. Native expiry compares
            // the completed generation height, so TTL1 is not expired at one.
            count: 3,
            kind: Kind::Key,
        })
        .unwrap();
    let done = within(request.wait()).await.unwrap();
    assert!(done.result.as_ref().unwrap().command.result.is_ok());
    until(|| monitor.status().expired == 1).await;
    assert_eq!(monitor.status().queued, 0);
    assert_eq!(monitor.status().confirmed, 0);
    let next = publish(&running).await;
    assert_eq!(next.ttl(), &103.into());
    stop(running).await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn monitoring_configuration_keeps_admitted_bytes_until_receipt_observation_even_during_shutdown()
 {
    use ae_node::monitor::test_support::PublicationPoint;
    for shutdown in [false, true] {
        let lab = lab(true);
        let running = launch(&stage(&lab).unwrap()).await;
        let monitor = running.handle().monitoring().unwrap();
        let mut held = monitor
            .publication_probe()
            .hold_next(PublicationPoint::BeforeReceipt);
        let client = monitor.clone();
        let submitted = tokio::spawn(async move { client.single_transaction().await });
        within(held.entered()).await.unwrap();
        // The real pool is free to finish while its publisher has not observed
        // the accepted ticket. Querying the same worker establishes completion.
        let txs = within(pool(&running).peek(10, None, None).unwrap())
            .await
            .unwrap();
        assert_eq!(txs.len(), 1);
        let old_hash = txs[0].hash();
        let old_bytes = txs[0].encode();
        fields(&spend(&running, old_hash).await, 20_000, INITIAL_FEE, 10, 1);
        assert_eq!(monitor.status().submitted, 0);
        assert!(!submitted.is_finished());
        patch(
            &running,
            json!({"monitoring":{"publisher":{
                "amount":37,"fee":UPDATED_FEE,"ttl":17,"interval":0
            }}}),
        );
        if shutdown {
            running.handle().request_shutdown();
        }
        held.release().unwrap();
        assert_eq!(within(submitted).await.unwrap().unwrap(), old_hash);
        assert_eq!(monitor.status().submitted, 1);
        assert_eq!(monitor.status().queued, 1);
        assert_eq!(monitor.status().last_transaction, Some(old_hash));
        if !shutdown {
            let txs = within(pool(&running).peek(10, None, None).unwrap())
                .await
                .unwrap();
            assert_eq!(txs.len(), 1);
            assert_eq!(txs[0].encode(), old_bytes);
            fields(&publish(&running).await, 37, UPDATED_FEE, 17, 2);
        }
        stop(running).await;
        assert!(monitor.status().joined);
        assert_eq!(monitor.status().failure, None);
    }
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn monitoring_configuration_fee_retry_reads_new_amount_fee_ttl_and_miner_price() {
    use ae_node::monitor::test_support::PublicationPoint;
    let lab = lab(false);
    let mut config = lab.config();
    config["monitoring"]["publisher"]["fee"] = json!(0);
    lab.write("node.json", &config);
    let running = launch(&stage(&lab).unwrap()).await;
    let monitor = running.handle().monitoring().unwrap();
    let mut held = monitor
        .publication_probe()
        .hold_next(PublicationPoint::BeforeAdmission);
    let client = monitor.clone();
    let submitted = tokio::spawn(async move { client.single_transaction().await });
    within(held.entered()).await.unwrap();
    // This constructed candidate used the original 1e9 gas-price floor. Raising the
    // actual pool policy tenfold requires a real terminal fee rejection; no
    // test hook supplies or replaces the pool result.
    let retry_fee = 1_000_000_000_000_000u64;
    patch(
        &running,
        json!({
            "mining":{"min_miner_gas_price":10_000_000_000u64},
            "monitoring":{"publisher":{"amount":37,"fee":retry_fee,"ttl":17}}
        }),
    );
    held.release().unwrap();
    let hash = within(submitted).await.unwrap().unwrap();
    let tx = spend(&running, hash).await;
    fields(&tx, 37, retry_fee, 17, 1);
    assert!(
        std::str::from_utf8(tx.payload())
            .unwrap()
            .starts_with("0:kh_")
    );
    assert_eq!(
        within(pool(&running).peek(10, None, None).unwrap())
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(monitor.status().submitted, 1);
    assert_eq!(monitor.status().last_error, None);
    stop(running).await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn monitoring_configuration_interval_is_read_after_periodic_receipt_completion() {
    use ae_node::monitor::test_support::PublicationPoint;
    let lab = lab(false);
    let running = launch(&stage(&lab).unwrap()).await;
    let monitor = running.handle().monitoring().unwrap();
    let mut held = monitor
        .publication_probe()
        .hold_next(PublicationPoint::BeforeReceipt);
    monitor.start_publishing().unwrap();
    within(held.entered()).await.unwrap();
    assert_eq!(monitor.status().submitted, 0);
    patch(
        &running,
        json!({"monitoring":{"publisher":{"interval":20}}}),
    );
    held.release().unwrap();
    // The old one-hour interval must not have been captured before the post.
    until(|| monitor.status().submitted >= 2).await;
    monitor.stop_publishing().unwrap();
    until(|| !monitor.status().publishing).await;
    assert_eq!(monitor.status().last_error, None);
    stop(running).await;
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn monitoring_configuration_exhausts_five_real_fee_rejections_without_admission_or_replay() {
    use ae_node::monitor::{Error, test_support::PublicationPoint};
    use ae_sync::{
        observe::{
            registry::{Reading, Value, predefined},
            reporter::Points,
        },
        routing::Part,
    };
    let lab = lab(false);
    let mut config = lab.config();
    config["monitoring"]["publisher"]["fee"] = json!(0);
    lab.write("node.json", &config);
    let running = launch(&stage(&lab).unwrap()).await;
    let monitor = running.handle().monitoring().unwrap();
    let db = running.storage().database();
    let initial = db.view().unwrap().status();
    // The application already owns the instrumentation feed. Read its actual
    // policy counters without replacing or adding another listener.
    let metrics = running.handle().metrics().unwrap();
    let registry = metrics.registry().unwrap();
    let point = Part::atom("value");
    let points = Points::One(point.clone());
    let counts = |rejected: u64, accepted: u64| {
        for (suffix, value) in [("tx_pool.push.error", rejected), ("tx_pool.push", accepted)] {
            assert_eq!(
                registry
                    .get_value(&predefined::name(suffix), &points)
                    .unwrap(),
                Reading::Values(vec![(point.clone(), Value::Integer(value.into()))])
            );
        }
        assert_eq!(metrics.predefined().unwrap().info().rejected, 0);
    };
    let probe = monitor.publication_probe();
    let mut held = Some(probe.hold_next(PublicationPoint::BeforeAdmission));
    let client = monitor.clone();
    let submitted = tokio::spawn(async move { client.single_transaction().await });
    let mut gas_price = 1_000_000_000u64;
    for attempt in 0..5 {
        let mut current = held.take().unwrap();
        within(current.entered()).await.unwrap();
        counts(attempt, 0);
        // Each already constructed candidate faces a new actual pool fee floor.
        // The probe neither replaces its bytes nor supplies a rejection.
        gas_price *= 10;
        patch(
            &running,
            json!({"mining":{"min_miner_gas_price":gas_price}}),
        );
        if attempt < 4 {
            held = Some(probe.hold_next(PublicationPoint::BeforeAdmission));
        }
        current.release().unwrap();
    }
    assert_eq!(
        within(submitted).await.unwrap(),
        Err(Error::MaximumFeeAdjustments)
    );
    counts(5, 0);
    assert!(
        within(pool(&running).peek(10, None, None).unwrap())
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(db.view().unwrap().status(), initial);
    let status = monitor.status();
    assert_eq!((status.submitted, status.queued), (0, 0));
    assert_eq!(status.last_error, Some(Error::MaximumFeeAdjustments));
    // A later ordinary request remains usable and starts at the unspent nonce.
    patch(
        &running,
        json!({
            "mining":{"min_miner_gas_price":1_000_000_000u64},
            "monitoring":{"publisher":{"fee":INITIAL_FEE}}
        }),
    );
    let tx = publish(&running).await;
    assert_eq!(tx.nonce(), &1.into());
    counts(5, 1);
    assert_eq!(monitor.status().submitted, 1);
    assert_eq!(monitor.status().queued, 1);
    stop(running).await;
}
