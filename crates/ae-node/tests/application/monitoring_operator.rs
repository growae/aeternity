use super::staging::stop;
use super::*;
use ae_node::{
    application::{self, command::Command as OperatorCommand},
    configuration::{Configuration, application_input::Snapshot},
    monitor,
};
use ae_storage::pool::worker;
use ae_tx::{CanonicalTransaction, SignedTransaction, Transaction, TransactionLeaf};
use ae_types::Hash256;
use std::{collections::BTreeMap, ffi::OsString, path::Path};

const FEE: u64 = 100_000_000_000_000;
fn key() -> ae_crypto::Ed25519SecretKey {
    ae_crypto::Ed25519SecretKey::from_seed(&[95; 32])
}
fn public() -> String {
    ae_codec::api::encode(ae_codec::api::ApiType::AccountPubkey, &key().public_key().0)
}
fn private() -> String {
    let mut bytes = vec![95; 32];
    bytes.extend(key().public_key().0);
    ae_codec::api::encode(ae_codec::api::ApiType::Signature, &bytes)
}
fn lab(persist: bool) -> Lab {
    let lab = Lab::new("on_demand", false);
    lab.write(
        "alloc.json",
        &json!({public():1_000_000_000_000_000_000u64}),
    );
    let mut config = lab.config();
    config["system"]["dev_mode"] = json!(false);
    config["system"]["offline_mode"] = json!(true);
    config["mining"]["strictly_follow_top"] = json!(true);
    config["mining"]["min_miner_gas_price"] = json!(1_000_000_000u64);
    config["chain"]["persist"] = json!(persist);
    lab.write("node.json", &config);
    lab
}
fn operator(lab: &Lab, signing: bool, amount: &str, ttl: &str, interval: &str) {
    std::fs::write(lab.0.join("monitor.config"),format!(
        r#"[{{aemon,[{{publisher_pubkey,<<"{}">>}},{{publisher_privkey,<<"{}">>}},{{active,true}},{{publisher_autostart,false}},{{publisher_spend_amount,{amount}}},{{publisher_fee,{FEE}}},{{publisher_spend_ttl,{ttl}}},{{publisher_interval,{interval}}}]}}]."#,
        public(),if signing { private() } else { String::new() }
    )).unwrap();
}
fn environment(lab: &Lab) -> BTreeMap<OsString, OsString> {
    BTreeMap::from([(OsString::from("HOME"), lab.0.as_os_str().into())])
}
fn capture(lab: &Lab) -> Snapshot {
    let arguments = lab
        .command()
        .get_args()
        .map(ToOwned::to_owned)
        .chain([OsString::from("-config"), OsString::from("monitor")])
        .collect::<Vec<_>>();
    let OperatorCommand::Run(args) = OperatorCommand::parse(arguments).unwrap() else {
        panic!("run expected")
    };
    args.capture_operator(
        &lab.0,
        &environment(lab),
        Path::new(env!("CARGO_BIN_EXE_ae-node")),
    )
    .unwrap()
}
fn stage(lab: &Lab, snapshot: &Snapshot) -> application::Plan {
    let arguments = lab
        .command()
        .get_args()
        .map(ToOwned::to_owned)
        .chain([OsString::from("-config"), OsString::from("monitor")])
        .collect::<Vec<_>>();
    let OperatorCommand::Run(args) = OperatorCommand::parse(arguments).unwrap() else {
        panic!("run expected")
    };
    args.stage_with_operator(
        &lab.0,
        &environment(lab),
        Path::new(env!("CARGO_BIN_EXE_ae-node")),
        snapshot,
    )
    .unwrap()
}
async fn within<T>(future: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(10), future)
        .await
        .unwrap()
}
async fn launch(plan: &application::Plan) -> application::Running {
    let mut running = plan.clone().open().unwrap().launch().unwrap();
    within(running.start_http()).await.unwrap();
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
    running
        .storage()
        .configuration()
        .update(
            Configuration::from_value(json!({"monitoring":{"publisher":publisher}})).unwrap(),
            false,
            None,
            || true,
        )
        .unwrap();
}
async fn transaction(
    running: &application::Running,
    hash: Hash256,
) -> SignedTransaction<Transaction> {
    let txs = within(pool(running).peek(10, None, None).unwrap())
        .await
        .unwrap();
    txs.into_iter()
        .find(|tx| tx.hash() == hash)
        .expect("real accepted pool transaction")
        .as_ref()
        .clone()
}
fn fields(tx: &SignedTransaction<Transaction>, amount: u64, ttl: u64, nonce: u64) {
    let TransactionLeaf::Spend(spend) = tx.transaction().leaf() else {
        panic!("self spend expected")
    };
    assert_eq!(spend.sender(), key().public_key());
    assert_eq!(spend.recipient().value, key().public_key().0);
    assert_eq!(spend.amount(), &amount.into());
    assert_eq!(spend.fee(), &FEE.into());
    assert_eq!(spend.ttl(), &ttl.into());
    assert_eq!(spend.nonce(), &nonce.into());
    let mut message = b"ae_application_tests".to_vec();
    message.extend(tx.transaction().encode());
    assert_eq!(tx.signatures().len(), 1);
    assert!(ae_crypto::verify_ed25519(
        &key().public_key(),
        &message,
        &tx.signatures()[0]
    ));
}
async fn publish(running: &application::Running) -> SignedTransaction<Transaction> {
    let hash = within(running.handle().monitoring().unwrap().single_transaction())
        .await
        .unwrap();
    transaction(running, hash).await
}

#[tokio::test]
async fn captured_monitor_operator_activation_is_optional_and_public_only_fields_stay_lazy() {
    for active in [false, true] {
        let lab = lab(false);
        operator(&lab, false, "unused", "unused", "unused");
        if !active {
            std::fs::write(lab.0.join("monitor.config"),r#"[{aemon,[{publisher_pubkey,<<>>},{active,unused},{publisher_privkey,unused}]}]."#).unwrap();
        }
        let running = launch(&stage(&lab, &capture(&lab))).await;
        assert!(running.handle().status().ready);
        assert_eq!(running.handle().monitoring().is_some(), active);
        if let Some(monitor) = running.handle().monitoring() {
            assert_eq!(monitor.status().publication_attempts, 0);
            assert_eq!(
                within(monitor.single_transaction()).await,
                Err(monitor::Error::NoSigningKey)
            );
            assert_eq!(monitor.status().publication_attempts, 0);
        }
        stop(running).await;
    }
}

#[tokio::test]
async fn captured_monitor_single_publication_ignores_unused_interval_and_reads_live_overrides() {
    for persist in [false, true] {
        let lab = lab(persist);
        operator(
            &lab,
            true,
            "37",
            "13",
            r#"{'$value',"$env(publisher_interval)"}"#,
        );
        let running = launch(&stage(&lab, &capture(&lab))).await;
        let monitor = running.handle().monitoring().unwrap();
        assert_eq!(monitor.status().publication_attempts, 0);
        fields(&publish(&running).await, 37, 13, 1);
        patch(&running, json!({"amount":41,"ttl":17}));
        fields(&publish(&running).await, 41, 17, 2);
        assert_eq!(monitor.status().submitted, 2);
        assert_eq!(monitor.status().queued, 2);
        assert!(!monitor.status().publishing);
        assert_eq!(monitor.status().last_error, None);
        stop(running).await;
        assert!(monitor.status().joined);
    }
}

#[tokio::test]
async fn captured_monitor_snapshot_survives_file_edits_and_new_root_recaptures() {
    let lab = lab(false);
    operator(&lab, true, "37", "13", "unused_interval");
    let original = capture(&lab);
    operator(&lab, true, "48", "19", "other_unused_interval");
    let running = launch(&stage(&lab, &original)).await;
    fields(&publish(&running).await, 37, 13, 1);
    patch(&running, json!({"amount":41}));
    fields(&publish(&running).await, 41, 13, 2);
    stop(running).await;
    let next = capture(&lab);
    let running = launch(&stage(&lab, &next)).await;
    fields(&publish(&running).await, 48, 19, 1);
    stop(running).await;
}

#[tokio::test]
async fn captured_monitor_joined_reload_preserves_origin_through_commit_and_compensation() {
    for persist in [false, true] {
        for commit in [false, true] {
            let lab = lab(persist);
            operator(&lab, true, "37", "13", "unused_interval");
            let captured = capture(&lab);
            let original = stage(&lab, &captured);
            let running = launch(&original).await;
            let storage = running.storage().clone();
            let cache = storage.configuration();
            patch(&running, json!({"amount":41}));
            fields(&publish(&running).await, 41, 13, 1);
            let mut guard = cache.begin_transition().unwrap();
            // JSON file reload uses the captured root, even if sys.config changed.
            operator(&lab, true, "48", "19", "new_unused_interval");
            let mut cfg = lab.config();
            cfg["monitoring"] = json!({"publisher":{"ttl":23}});
            lab.write("node.json", &cfg);
            let candidate = stage(&lab, &captured);
            let bound = candidate.clone().bind_reload(&storage, &guard).unwrap();
            stop(running).await;
            let mut running = bound.activate().unwrap().launch().unwrap();
            within(running.start_http()).await.unwrap();
            let monitor = running.handle().monitoring().unwrap();
            assert_eq!(
                monitor.status().publication,
                monitor::PublicationState::Pending
            );
            assert_eq!(
                within(monitor.single_transaction()).await,
                Err(monitor::Error::Unavailable)
            );
            within(running.apply_reload(&original, &candidate, &mut guard))
                .await
                .unwrap();
            assert_eq!(
                within(monitor.single_transaction()).await,
                Err(monitor::Error::Unavailable)
            );
            assert!(
                cache.snapshot().unwrap().configuration.user_map()["monitoring"]["publisher"]
                    .get("interval")
                    .is_none()
            );
            if commit {
                guard.commit().unwrap();
                fields(&publish(&running).await, 41, 23, 2);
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
                guard.commit().unwrap();
                fields(&publish(&recovered).await, 41, 13, 2);
                stop(recovered).await;
            }
        }
    }
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn captured_monitor_receipt_keeps_admitted_bytes_across_update_and_shutdown() {
    use ae_node::monitor::test_support::PublicationPoint;
    for shutdown in [false, true] {
        let lab = lab(true);
        operator(&lab, true, "37", "13", "unused_interval");
        let running = launch(&stage(&lab, &capture(&lab))).await;
        let monitor = running.handle().monitoring().unwrap();
        let mut held = monitor
            .publication_probe()
            .hold_next(PublicationPoint::BeforeReceipt);
        let client = monitor.clone();
        let submitted = tokio::spawn(async move { client.single_transaction().await });
        within(held.entered()).await.unwrap();
        let txs = within(pool(&running).peek(10, None, None).unwrap())
            .await
            .unwrap();
        assert_eq!(txs.len(), 1);
        let accepted = txs[0].clone();
        let hash = accepted.hash();
        let bytes = accepted.encode();
        fields(&accepted, 37, 13, 1);
        assert!(!submitted.is_finished());
        assert!(running.handle().status().ready);
        patch(&running, json!({"amount":41,"ttl":17}));
        if shutdown {
            running.handle().request_shutdown();
        }
        held.release().unwrap();
        assert_eq!(within(submitted).await.unwrap().unwrap(), hash);
        assert_eq!(monitor.status().submitted, 1);
        assert_eq!(monitor.status().last_transaction, Some(hash));
        if !shutdown {
            assert_eq!(transaction(&running, hash).await.encode(), bytes);
            fields(&publish(&running).await, 41, 17, 2);
        }
        stop(running).await;
        assert!(monitor.status().joined);
        assert_eq!(monitor.status().failure, None);
    }
}

#[tokio::test]
async fn captured_monitor_incompatible_context_rejects_candidate_and_recovers_owned_service() {
    for persist in [false, true] {
        let lab = lab(persist);
        operator(&lab, true, "37", "13", "unused_interval");
        let original = stage(&lab, &capture(&lab));
        let running = launch(&original).await;
        let storage = running.storage().clone();
        let cache = storage.configuration();
        fields(&publish(&running).await, 37, 13, 1);
        let before = cache.snapshot().unwrap();
        let previous_monitor = running.handle().monitoring().unwrap();
        stop(running).await;
        assert!(previous_monitor.status().joined);
        operator(&lab, true, "48", "19", "other_unused_interval");
        let candidate = stage(&lab, &capture(&lab));
        let mut failed = candidate
            .bind(&storage)
            .unwrap()
            .activate()
            .unwrap()
            .launch()
            .unwrap();
        let failed_parent = failed.handle();
        let failed_monitor = failed_parent.monitoring().unwrap();
        let error = within(failed.start_http())
            .await
            .err()
            .expect("incompatible captured context refused");
        assert_eq!(error.phase, "configuration publication");
        assert!(
            error
                .detail()
                .contains("monitoring input requires coherent context replacement")
        );
        let after = cache.snapshot().unwrap();
        assert_eq!(after.revision, before.revision);
        assert_eq!(
            after.configuration.user_map(),
            before.configuration.user_map()
        );
        assert_eq!(after.source, before.source);
        assert_eq!(failed_monitor.status().publication_attempts, 0);
        stop(failed).await;
        assert!(failed_parent.status().joined);
        assert!(failed_monitor.status().joined);
        let mut recovered = original
            .bind(&storage)
            .unwrap()
            .activate()
            .unwrap()
            .launch()
            .unwrap();
        let listeners = within(recovered.start_http()).await.unwrap();
        let recovered_monitor = recovered.handle().monitoring().unwrap();
        within(async {
            while recovered_monitor.status().queued != 1 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        assert_eq!(recovered_monitor.status().queued, 1);
        // A real next transaction proves the old captured source survived the
        // rejected context; unchanged JSON alone is not that evidence.
        fields(&publish(&recovered).await, 37, 13, 2);
        within(async {
            while recovered_monitor.status().queued != 2 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        assert_eq!(recovered_monitor.status().queued, 2);
        stop(recovered).await;
        assert!(recovered_monitor.status().joined);
        assert!(listeners.iter().all(|listener| listener.status().joined));
    }
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn captured_monitor_periodic_interval_failure_occurs_after_owned_receipt() {
    use ae_node::configuration::resolution::Error as FieldError;
    use ae_node::monitor::test_support::PublicationPoint;
    let lab = lab(false);
    operator(&lab, true, "37", "13", "unused_interval");
    let running = launch(&stage(&lab, &capture(&lab))).await;
    let monitor = running.handle().monitoring().unwrap();
    let mut held = monitor
        .publication_probe()
        .hold_next(PublicationPoint::BeforeReceipt);
    monitor.start_publishing().unwrap();
    within(held.entered()).await.unwrap();
    let accepted = within(pool(&running).peek(10, None, None).unwrap())
        .await
        .unwrap();
    assert_eq!(accepted.len(), 1);
    fields(&accepted[0], 37, 13, 1);
    assert_eq!(monitor.status().submitted, 0);
    assert_eq!(monitor.status().last_error, None);
    assert!(running.handle().status().ready);
    held.release().unwrap();
    within(async {
        loop {
            let status = monitor.status();
            if status.submitted == 1
                && status.queued == 1
                && !status.publishing
                && status.last_error.is_some()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    assert_eq!(
        monitor.status().last_error,
        Some(monitor::Error::Settings(FieldError::Field(
            "monitoring_publisher_integer"
        )))
    );
    assert_eq!(monitor.status().publication_attempts, 1);
    assert_eq!(monitor.status().last_transaction, Some(accepted[0].hash()));
    assert_eq!(
        within(pool(&running).peek(10, None, None).unwrap())
            .await
            .unwrap()
            .len(),
        1
    );
    stop(running).await;
    assert!(monitor.status().joined);
}
