use super::*;
#[path = "memory/network.rs"]
mod network;

fn stop(process: &mut Process) {
    process.signal(rustix::process::Signal::TERM);
    assert_eq!(
        process.event("stopped"),
        json!({"event":"stopped","joined":true,"failed":false})
    );
    process.wait(true);
}
fn height(ready: &Value) -> u64 {
    let (code, value) = request(
        addresses(ready)[0],
        "GET /v3/key-blocks/current/height HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert_eq!(code, 200, "{value}");
    value["height"].as_u64().unwrap()
}
fn advance(ready: &Value) {
    let end = Instant::now() + Duration::from_secs(15);
    while height(ready) < 2 {
        assert!(Instant::now() < end, "memory node did not advance");
        thread::sleep(Duration::from_millis(10));
    }
}
fn autostart(config: &mut Value) {
    config["mining"]["autostart"] = json!(true);
    // On-demand production uses a configured slot but never launches its executable.
    config["mining"]["cuckoo"]["miners"] = json!([{
        "executable":"unused-on-demand-test-slot", "repeats":900000,
        "addressed_instances":[2,2]
    }]);
}

#[test]
fn foreground_memory_chain_advances_resets_and_preserves_an_existing_disk_chain() {
    let lab = Lab::new("on_demand", false);
    let mut config = lab.config();
    config["system"]["dev_mode"] = json!(false);
    config["system"]["offline_mode"] = json!(true);
    config["mining"]["strictly_follow_top"] = json!(true);
    config["chain"]["persist"] = json!(false);
    autostart(&mut config);
    lab.write("node.json", &config);
    let mut process = Process::spawn(&lab, lab.command(), "memory-new");
    advance(&process.event("ready"));
    assert!(!lab.0.join("chain").exists());
    stop(&mut process);
    assert!(!lab.0.join("chain").exists());

    config["mining"]["autostart"] = json!(false);
    lab.write("node.json", &config);
    let mut process = Process::spawn(&lab, lab.command(), "memory-fresh");
    assert_eq!(height(&process.event("ready")), 0);
    stop(&mut process);

    config["chain"]["persist"] = json!(true);
    config["mining"]["autostart"] = json!(true);
    lab.write("node.json", &config);
    let mut disk = Process::spawn(&lab, lab.command(), "disk-create");
    advance(&disk.event("ready"));
    stop(&mut disk);
    let disk_files = contents(&lab.0.join("chain"));

    config["chain"]["persist"] = json!(false);
    config["mining"]["autostart"] = json!(false);
    // A different network/genesis must not inspect or reject the disk identity.
    config["fork_management"]["network_id"] = json!("ae_memory_isolated");
    lab.write("node.json", &config);
    let mut memory = Process::spawn(&lab, lab.command(), "memory-over-disk");
    assert_eq!(height(&memory.event("ready")), 0);
    stop(&mut memory);
    assert_eq!(contents(&lab.0.join("chain")), disk_files);

    config["chain"]["persist"] = json!(true);
    config["fork_management"]["network_id"] = json!("ae_application_tests");
    lab.write("node.json", &config);
    let mut disk = Process::spawn(&lab, lab.command(), "disk-reopen");
    assert!(height(&disk.event("ready")) >= 2);
    stop(&mut disk);
}

#[test]
fn foreground_memory_includes_a_funded_transaction_and_restarts_empty_after_kill() {
    use ae_codec::api::{self, ApiType};
    use ae_tx::CanonicalTransaction;
    let lab = Lab::new("on_demand", false);
    let payer = ae_crypto::Ed25519SecretKey::from_seed(&[91; 32]);
    let account = api::encode(ApiType::AccountPubkey, &payer.public_key().0);
    lab.write(
        "alloc.json",
        &json!({account.clone():1_000_000_000_000_000_000u64}),
    );
    let mut config = lab.config();
    config["system"]["dev_mode"] = json!(false);
    config["system"]["offline_mode"] = json!(true);
    config["mining"]["strictly_follow_top"] = json!(true);
    config["chain"]["persist"] = json!(false);
    autostart(&mut config);
    lab.write("node.json", &config);
    let mut process = Process::spawn(&lab, lab.command(), "memory-funded");
    let ready = process.event("ready");
    advance(&ready);
    let address = addresses(&ready)[0];
    let mut spend = ae_tx::Spend::new(
        payer.public_key(),
        ae_types::Id::new(ae_types::IdTag::Account, [43; 32]),
    )
    .unwrap();
    spend.set_nonce(1.into());
    spend.set_amount(7.into());
    spend.set_fee(100_000_000_000_000u64.into());
    let mut bytes = b"ae_application_tests".to_vec();
    bytes.extend(spend.encode());
    let tx = ae_tx::SignedTransaction::new(
        ae_tx::Transaction::new(ae_tx::TransactionLeaf::Spend(spend)),
        vec![payer.sign(&bytes)],
    );
    let hash = api::encode(ApiType::TxHash, tx.hash().as_ref());
    let body = json!({"tx":api::encode(ApiType::Transaction, &tx.encode())}).to_string();
    let (code, result) = request(
        address,
        &format!(
            "POST /v3/transactions HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        ),
    );
    assert_eq!((code, result), (200, json!({"tx_hash":hash})));
    let lookup = format!(
        "GET /v3/transactions/{hash} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
    );
    let end = Instant::now() + Duration::from_secs(15);
    loop {
        let (code, value) = request(address, &lookup);
        assert_eq!(code, 200, "{value}");
        if value["block_height"].as_i64().unwrap() > 0 {
            break;
        }
        assert!(
            Instant::now() < end,
            "funded transaction not included: {value}"
        );
        thread::sleep(Duration::from_millis(10));
    }
    let account_lookup = format!(
        "GET /v3/accounts/{account} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
    );
    let (code, account_state) = request(address, &account_lookup);
    assert_eq!(code, 200);
    assert_eq!(account_state["nonce"], 1);
    process.signal(rustix::process::Signal::KILL);
    process.wait(false);
    assert!(!lab.0.join("chain").exists());

    config["mining"]["autostart"] = json!(false);
    lab.write("node.json", &config);
    let mut process = Process::spawn(&lab, lab.command(), "memory-after-kill");
    let ready = process.event("ready");
    assert_eq!(height(&ready), 0);
    let address = addresses(&ready)[0];
    assert_eq!(request(address, &lookup).0, 404);
    let (code, account_state) = request(address, &account_lookup);
    assert_eq!(code, 200);
    assert_eq!(account_state["nonce"], 0);
    stop(&mut process);
    assert!(!lab.0.join("chain").exists());
}

fn contents(path: &std::path::Path) -> std::collections::BTreeMap<PathBuf, Vec<u8>> {
    std::fs::read_dir(path)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            (
                PathBuf::from(entry.file_name()),
                std::fs::read(entry.path()).unwrap(),
            )
        })
        .collect()
}

#[test]
fn foreground_memory_ignores_native_markers_and_unusable_database_paths() {
    for native in [false, true] {
        let lab = Lab::new("on_demand", false);
        let mut config = lab.config();
        config["system"]["dev_mode"] = json!(false);
        config["system"]["offline_mode"] = json!(true);
        config["mining"]["strictly_follow_top"] = json!(true);
        config["chain"]["persist"] = json!(false);
        lab.write("node.json", &config);
        if native {
            std::fs::create_dir(lab.0.join("chain")).unwrap();
            std::fs::write(lab.0.join("chain/schema.DAT"), b"native-reference").unwrap();
        } else {
            std::fs::write(lab.0.join("chain"), b"not-a-directory").unwrap();
        }
        let mut process = Process::spawn(&lab, lab.command(), "memory-unused-path");
        assert_eq!(height(&process.event("ready")), 0);
        stop(&mut process);
        if native {
            assert_eq!(
                contents(&lab.0.join("chain")),
                [(PathBuf::from("schema.DAT"), b"native-reference".to_vec())].into()
            );
        } else {
            assert_eq!(
                std::fs::read(lab.0.join("chain")).unwrap(),
                b"not-a-directory"
            );
        }
    }
}
