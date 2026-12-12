use super::*;
use ae_chain::{block::Block, interchange};
use ae_codec::api::{self, ApiType};
use ae_tx::CanonicalTransaction;
use ae_types::Hash256;

#[path = "native.rs"]
mod native;

fn get(address: SocketAddr, path: &str) -> Value {
    let (code, value) = request(
        address,
        &format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"),
    );
    assert_eq!(code, 200, "{path}: {value}");
    value
}
fn stop(process: &mut Process) {
    process.signal(rustix::process::Signal::TERM);
    assert_eq!(
        process.event("stopped"),
        json!({"event":"stopped","joined":true,"failed":false})
    );
    process.wait(true);
}
fn transaction(
    payer: &ae_crypto::Ed25519SecretKey,
    nonce: u64,
) -> ae_tx::SignedTransaction<ae_tx::Transaction> {
    transaction_for_network(payer, nonce, b"ae_application_tests")
}
fn transaction_for_network(
    payer: &ae_crypto::Ed25519SecretKey,
    nonce: u64,
    network: &[u8],
) -> ae_tx::SignedTransaction<ae_tx::Transaction> {
    let mut spend = ae_tx::Spend::new(
        payer.public_key(),
        ae_types::Id::new(ae_types::IdTag::Account, [43; 32]),
    )
    .unwrap();
    spend.set_nonce(nonce.into());
    spend.set_amount(7.into());
    spend.set_fee(100_000_000_000_000u64.into());
    let mut bytes = network.to_vec();
    bytes.extend(spend.encode());
    ae_tx::SignedTransaction::new(
        ae_tx::Transaction::new(ae_tx::TransactionLeaf::Spend(spend)),
        vec![payer.sign(&bytes)],
    )
}
fn submit(address: SocketAddr, tx: &ae_tx::SignedTransaction<ae_tx::Transaction>) -> Value {
    let hash = api::encode(ApiType::TxHash, tx.hash().as_ref());
    let body = json!({"tx":api::encode(ApiType::Transaction, &tx.encode())}).to_string();
    assert_eq!(
        request(
            address,
            &format!(
                "POST /v3/transactions HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            )
        ),
        (200, json!({"tx_hash":hash}))
    );
    let end = Instant::now() + Duration::from_secs(20);
    loop {
        let value = get(address, &format!("/v3/transactions/{hash}"));
        if value["block_height"].as_i64().is_some_and(|h| h > 0) {
            assert_eq!(
                value["encoded_tx"],
                api::encode(ApiType::Transaction, &tx.encode())
            );
            return value;
        }
        assert!(Instant::now() < end, "not included: {value}");
        thread::sleep(Duration::from_millis(10));
    }
}
fn open(lab: &Lab) -> ae_node::application::Prepared {
    let command::Command::Run(args) =
        command::Command::parse(lab.command().get_args().map(OsString::from)).unwrap()
    else {
        panic!()
    };
    args.prepare(
        &lab.0,
        &BTreeMap::from([("HOME".into(), lab.0.clone().into())]),
        std::path::Path::new(env!("CARGO_BIN_EXE_ae-node")),
    )
    .unwrap()
}

// This is a compact Rust-produced custom chain, separate from the independent
// native public-chain fixtures. Its selected ancestry includes real spends.
fn archive(source: &Lab, destination: &Lab) -> (Manifest, Vec<Block>) {
    let opened = open(source);
    let view = opened.configured().chain().database().view().unwrap();
    let anchor = view.status().tip.unwrap();
    let mut hash = anchor;
    let mut blocks = vec![];
    loop {
        assert!(blocks.len() < 256, "custom chain exceeded the test bound");
        let block = view.require_block(hash).unwrap();
        let previous = Hash256(block.header().common().previous_hash);
        blocks.push(block);
        if hash == view.identity().genesis {
            break;
        }
        hash = previous;
    }
    blocks.reverse();
    assert!(
        blocks
            .iter()
            .any(|b| matches!(b, Block::Micro(m) if !m.transactions.is_empty()))
    );
    let directory = destination.0.join("archive");
    std::fs::create_dir(&directory).unwrap();
    let mut chunks = vec![];
    for (index, group) in blocks.chunks(2).enumerate() {
        let (descriptor, bytes) =
            interchange::encode_chunk(index as u64, group, view.config(), Default::default())
                .unwrap();
        std::fs::write(directory.join(format!("{index:08}.rlp")), bytes).unwrap();
        chunks.push(descriptor);
    }
    let last = blocks.last().unwrap();
    let header = last.header();
    let manifest = Manifest {
        network: view.identity().network.clone(),
        genesis: view.identity().genesis,
        source_revision: "rust-on-demand-test".into(),
        source_format: "rust-records-test".into(),
        exporter_version: "test-1".into(),
        anchor,
        anchor_key: match last {
            Block::Key(_) => anchor,
            Block::Micro(_) => Hash256(header.common().previous_key_hash),
        },
        height: header.common().height,
        protocol: header.common().version,
        roots: view.require_record(anchor).unwrap().roots,
        blocks: blocks.len() as u64,
        chunks,
    };
    manifest.validate(Default::default()).unwrap();
    std::fs::write(directory.join("manifest.rlp"), manifest.encode()).unwrap();
    (manifest, blocks)
}

#[test]
fn foreground_funded_on_demand_import_resumes_reopens_and_continues_production() {
    let producer = Lab::new("on_demand", true);
    let destination = Lab::new("on_demand", true);
    let payer = ae_crypto::Ed25519SecretKey::from_seed(&[95; 32]);
    let account = api::encode(ApiType::AccountPubkey, &payer.public_key().0);
    for lab in [&producer, &destination] {
        lab.write(
            "alloc.json",
            &json!({account.clone():1_000_000_000_000_000_000u64}),
        );
    }
    let mut config = producer.config();
    config["mining"]["autostart"] = json!(true);
    config["mining"]["cuckoo"]["miners"] = json!([{"executable":"unused-on-demand-slot","repeats":900000,"addressed_instances":[2,2]}]);
    producer.write("node.json", &config);
    let mut process = Process::spawn(&producer, producer.command(), "archive-producer");
    let ready = process.event("ready");
    let address = addresses(&ready)[0];
    let mut transactions = vec![];
    for nonce in 1..=3 {
        let tx = transaction(&payer, nonce);
        let included = submit(address, &tx);
        transactions.push((tx, included));
    }
    let account_path = format!("/v3/accounts/{account}");
    let expected_account = get(address, &account_path);
    assert_eq!(expected_account["nonce"], 3);
    stop(&mut process);
    config["mining"]["autostart"] = json!(false);
    producer.write("node.json", &config);
    destination.write("node.json", &config);
    let (manifest, blocks) = archive(&producer, &destination);
    let original = source(&destination);
    let mut import = prepare(&destination, Default::default())
        .unwrap()
        .start()
        .unwrap();
    import.step(1, now()).unwrap();
    assert_eq!(import.progress().blocks, 1);
    drop(import);
    let mut process = Process::spawn(&destination, import_command(&destination), "archive-import");
    assert_eq!(process.event("import_started")["blocks"], 1);
    assert_eq!(terminal(&process)["event"], "import_complete");
    process.wait(true);
    assert!(!destination.0.join("keys").exists());
    {
        let opened = open(&destination);
        let view = opened.configured().chain().database().view().unwrap();
        assert_eq!(view.status().tip, Some(manifest.anchor));
        assert_eq!(
            view.require_record(manifest.anchor).unwrap().roots,
            manifest.roots
        );
        for block in &blocks {
            assert_eq!(view.require_block(block.hash().unwrap()).unwrap(), *block);
        }
        for (tx, _) in &transactions {
            assert_eq!(view.transaction(tx.hash()).unwrap().as_ref(), Some(tx));
        }
    }
    let mut process = Process::spawn(&destination, destination.command(), "imported-stopped");
    let ready = process.event("ready");
    let address = addresses(&ready)[0];
    assert_eq!(ready["family"], "OnDemand");
    assert_eq!(get(address, &account_path), expected_account);
    for (tx, expected) in &transactions {
        assert_eq!(
            &get(
                address,
                &format!(
                    "/v3/transactions/{}",
                    api::encode(ApiType::TxHash, tx.hash().as_ref())
                )
            ),
            expected
        );
    }
    stop(&mut process);
    config["mining"]["autostart"] = json!(true);
    destination.write("node.json", &config);
    let mut process = Process::spawn(&destination, destination.command(), "imported-producing");
    let ready = process.event("ready");
    let address = addresses(&ready)[0];
    let next = transaction(&payer, 4);
    let included = submit(address, &next);
    assert!(included["block_height"].as_u64().unwrap() > manifest.height);
    let expected_account = get(address, &account_path);
    assert_eq!(expected_account["nonce"], 4);
    assert_eq!(
        expected_account["balance"],
        1_000_000_000_000_000_000u64 - 4 * (100_000_000_000_000u64 + 7)
    );
    assert_eq!(
        get(
            address,
            &format!(
                "/v3/accounts/{}",
                api::encode(ApiType::AccountPubkey, &[43; 32])
            )
        )["balance"],
        28
    );
    stop(&mut process);
    config["mining"]["autostart"] = json!(false);
    destination.write("node.json", &config);
    let mut process = Process::spawn(&destination, destination.command(), "imported-restarted");
    let ready = process.event("ready");
    let address = addresses(&ready)[0];
    assert_eq!(get(address, &account_path), expected_account);
    assert_eq!(
        get(
            address,
            &format!(
                "/v3/transactions/{}",
                api::encode(ApiType::TxHash, next.hash().as_ref())
            )
        ),
        included
    );
    stop(&mut process);
    assert_eq!(source(&destination), original);
}
