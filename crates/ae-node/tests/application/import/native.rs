use super::*;
use ae_chain::repository::Roots;
use ae_node::release::{self, Binary};
use ae_trie::{NodeReader, Trie, Value as Leaf};
use std::path::Path;

#[path = "rollback.rs"]
mod rollback;
#[path = "whitelist.rs"]
mod whitelist;

static EXPORTS: LazyLock<Value> = LazyLock::new(|| {
    serde_json::from_str(include_str!("../../fixtures/erlang_whitelist.json")).unwrap()
});

fn bytes(value: &Value) -> Vec<u8> {
    hex::decode(value.as_str().unwrap()).unwrap()
}
fn hash(value: &Value) -> Hash256 {
    Hash256(bytes(value).try_into().unwrap())
}
fn roots(snapshot: &Value) -> Roots {
    let values: Vec<_> = snapshot["roots"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| (!v.as_str().unwrap().is_empty()).then(|| hash(v)))
        .collect();
    let [
        accounts,
        calls,
        channels,
        contracts,
        names,
        oracles,
        name_cache,
        oracle_cache,
    ] = values.try_into().unwrap();
    let roots = Roots {
        state: ae_state::StateRoots {
            accounts,
            calls,
            channels,
            contracts,
            names,
            oracles,
        },
        names: name_cache,
        oracles: oracle_cache,
    };
    assert_eq!(roots.state.hash(), hash(&snapshot["root"]));
    roots
}
fn entries<S: NodeReader>(tree: &Trie<S>) -> Value {
    let mut entries: Vec<_> = tree
        .iter()
        .map(|entry| {
            let (key, value) = entry.unwrap();
            assert_eq!(key.as_slice().len() % 2, 0);
            let key: Vec<_> = key
                .as_slice()
                .chunks_exact(2)
                .map(|n| n[0] << 4 | n[1])
                .collect();
            let Leaf::Bytes(value) = value else {
                panic!("raw native leaf")
            };
            (hex::encode(key), hex::encode(value))
        })
        .collect();
    entries.sort();
    json!(
        entries
            .into_iter()
            .map(|(key, value)| json!({"key":key,"value":value}))
            .collect::<Vec<_>>()
    )
}
fn records(lab: &Lab, expected: &[&Value]) {
    let opened = open(lab);
    let view = opened.configured().chain().database().view().unwrap();
    for row in expected {
        let id = hash(&row["hash"]);
        assert_eq!(
            view.require_block(id).unwrap().encode().unwrap(),
            bytes(&row["block"])
        );
        let record = view.require_record(id).unwrap();
        assert_eq!(record.roots, roots(&row["snapshot"]));
        assert_eq!(
            record.fees,
            ae_types::Unsigned::from_decimal(row["fees"].as_str().unwrap()).unwrap()
        );
        assert_eq!(
            record.difficulty,
            ae_types::Unsigned::from_decimal(row["cumulative_work"].as_str().unwrap()).unwrap()
        );
        assert_eq!(record.fraud, row["fraud"].as_bool().unwrap());
        let trees = view.trees(id, Default::default()).unwrap();
        for (name, tree) in [
            ("accounts", trees.accounts.tree()),
            ("calls", trees.calls.tree()),
            ("channels", trees.channels.tree()),
            ("contracts", trees.contracts.tree()),
            ("names", trees.names.tree()),
            ("oracles", trees.oracles.tree()),
            ("name_expiry", trees.names.cache()),
            ("oracle_expiry", trees.oracles.cache()),
        ] {
            assert_eq!(
                entries(tree),
                row["snapshot"]["collections"][name],
                "{name}"
            );
        }
    }
}
fn relocated(lab: &Lab) -> PathBuf {
    let staging = lab.0.join("staged bundle/bin");
    std::fs::create_dir_all(&staging).unwrap();
    for (binary, source) in [
        (Binary::Node, env!("CARGO_BIN_EXE_ae-node")),
        (Binary::Checker, env!("CARGO_BIN_EXE_ae-check-config")),
        (Binary::DryRun, env!("CARGO_BIN_EXE_ae-dry-run-worker")),
        (Binary::SchemaFetch, env!("CARGO_BIN_EXE_ae-schema-fetch")),
    ] {
        let destination = staging.join(binary.name());
        std::fs::copy(source, &destination).unwrap();
        let result = Command::new(destination)
            .env_clear()
            .arg("--runtime-identity")
            .output()
            .unwrap();
        assert!(result.status.success() && result.stderr.is_empty());
        assert_eq!(
            serde_json::from_slice::<Value>(&result.stdout).unwrap(),
            release::identity(binary)
        );
    }
    let directory = lab.0.join("relocated bundle");
    std::fs::rename(staging.parent().unwrap(), &directory).unwrap();
    directory.join("bin/ae-node")
}
fn command(lab: &Lab, binary: &Path, importing: bool) -> Command {
    let mut command = Command::new(binary);
    command.current_dir(&lab.0).env_clear().env("HOME", &lab.0);
    if importing {
        command.args(["import", "--archive", "archive"]);
    } else {
        command.arg("foreground");
    }
    // Exercise sibling discovery with no PATH or explicit worker overrides.
    command.args([
        "--config",
        "node.json",
        "--execution-profile",
        "profile.json",
        "--database",
        "chain",
        "--resource-dir",
        "resources",
    ]);
    command
}
fn shutdown(process: &mut Process, listeners: &[SocketAddr]) {
    stop(process);
    for listener in listeners {
        drop(TcpListener::bind(listener).unwrap());
    }
}

fn native_archive(data: &Value, tip: &str) -> Lab {
    let lab = Lab::new("on_demand", true);
    let mut seed = [0; 32];
    seed[31] = 9;
    let payer = ae_crypto::Ed25519SecretKey::from_seed(&seed);
    assert_eq!(payer.public_key().0, hash(&data["signer"]).0);
    let account = api::encode(ApiType::AccountPubkey, &payer.public_key().0);
    lab.write(
        "alloc.json",
        &json!({account.clone():1_000_000_000_000_000_000u64}),
    );
    let mut config = lab.config();
    config["fork_management"]["network_id"] = data["network_id"].clone();
    config["chain"]["hard_forks"] = json!({"1":0});
    // Like the original conductor, automatic on-demand production uses the
    // configured instance count. Its seal callback never launches this path.
    config["mining"]["cuckoo"]["miners"] = json!([{"executable":"unused-on-demand-slot"}]);
    lab.write("node.json", &config);
    let archive = lab.0.join("archive");
    std::fs::create_dir(&archive).unwrap();
    let export = &EXPORTS["archives"][tip];
    let raw = bytes(&export["manifest"]);
    let manifest = Manifest::decode(&raw, Default::default()).unwrap();
    assert_eq!(
        manifest.network,
        data["network_id"].as_str().unwrap().as_bytes()
    );
    assert_eq!(manifest.genesis, hash(&data["genesis"]));
    assert_eq!(
        manifest.source_revision,
        "fa2a6d714e7f94c5edb508f9e04dc27b491968c6"
    );
    assert_eq!(manifest.source_format, "mnesia-records-v1");
    assert_eq!(manifest.exporter_version, "growae-stream-replay-1");
    assert_eq!(manifest.protocol, 1);
    let rows: Vec<_> = data["records"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["canonical"] == true)
        .take(if tip == "key" { 6 } else { 5 })
        .collect();
    assert_eq!(manifest.blocks, rows.len() as u64);
    let last = *rows.last().unwrap();
    assert_eq!(manifest.anchor, hash(&last["hash"]));
    assert_eq!(manifest.height, last["height"].as_u64().unwrap());
    assert_eq!(manifest.roots, roots(&last["snapshot"]));
    assert_eq!(
        manifest.anchor_key,
        hash(&rows[if tip == "key" { 5 } else { 3 }]["hash"])
    );
    let blocks: Vec<_> = rows
        .iter()
        .map(|row| Block::decode(&bytes(&row["block"]), Default::default()).unwrap())
        .collect();
    for pair in blocks.windows(2) {
        assert_eq!(
            pair[1].header().common().previous_hash,
            pair[0].hash().unwrap().0
        );
    }
    // Feed the CLI the actual Mnesia export. Independently check every
    // frame and signed transaction record against Rust interchange encoding.
    assert_eq!(manifest.chunks.len(), 3);
    assert_eq!(export["chunks"].as_array().unwrap().len(), 3);
    for (index, group) in blocks.chunks(2).enumerate() {
        let (chunk, encoded) =
            interchange::encode_chunk(index as u64, group, &Default::default(), Default::default())
                .unwrap();
        let original = bytes(&export["chunks"][index]);
        assert_eq!(chunk, manifest.chunks[index]);
        assert_eq!(encoded, original);
        std::fs::write(archive.join(format!("{index:08}.rlp")), original).unwrap();
    }
    assert_eq!(manifest.encode(), raw);
    std::fs::write(archive.join("manifest.rlp"), raw).unwrap();
    lab
}

#[test]
fn relocated_native_chain_import_resumes_restarts_and_continues() {
    let data: Value =
        serde_json::from_str(include_str!("../../fixtures/native_peer_recovery.json")).unwrap();
    let lab = native_archive(&data, "key");
    let mut seed = [0; 32];
    seed[31] = 9;
    let payer = ae_crypto::Ed25519SecretKey::from_seed(&seed);
    let account = api::encode(ApiType::AccountPubkey, &payer.public_key().0);
    let mut config = lab.config();
    let rows: Vec<_> = data["records"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["canonical"] == true)
        .collect();
    assert_eq!(rows.len(), 6);
    let anchor = hash(&rows.last().unwrap()["hash"]);
    let original = source(&lab);
    let binary = relocated(&lab);
    let mut partial = prepare(&lab, Default::default()).unwrap().start().unwrap();
    partial.step(2, now()).unwrap();
    assert_eq!(partial.progress().blocks, 2);
    drop(partial);
    let mut importing = Process::spawn(&lab, command(&lab, &binary, true), "native-resume");
    assert_eq!(importing.event("import_started")["blocks"], 2);
    let complete = terminal(&importing);
    assert_eq!(complete["event"], "import_complete");
    assert_eq!(complete["blocks"], 6);
    assert_eq!(complete["anchor"], hex::encode(anchor.0));
    importing.wait(true);
    assert!(!lab.0.join("keys").exists());
    records(&lab, &rows);
    let mut process = Process::spawn(&lab, command(&lab, &binary, false), "native-imported");
    let ready = process.event("ready");
    assert_eq!(ready["family"], "OnDemand");
    let listeners = addresses(&ready);
    assert_eq!(listeners.len(), 5);
    let address = listeners[0];
    assert_eq!(get(address, "/v3/status")["network_id"], data["network_id"]);
    assert_eq!(get(address, "/v3/key-blocks/current/height")["height"], 4);
    let account_path = format!("/v3/accounts/{account}");
    let initial_account = get(address, &account_path);
    assert_eq!(initial_account["nonce"], 1);
    assert_eq!(initial_account["balance"], 999_999_000_000_000_000u64);
    let transaction_path = format!(
        "/v3/transactions/{}",
        api::encode(ApiType::TxHash, &hash(&data["transaction_hash"]).0)
    );
    let original_tx = get(address, &transaction_path);
    assert_eq!(
        original_tx["encoded_tx"],
        api::encode(ApiType::Transaction, &bytes(&data["signed_wire"]))
    );
    assert_eq!(original_tx["block_height"], 3);
    let peer = get(address, "/v3/peers/pubkey");
    shutdown(&mut process, &listeners);
    config["mining"]["autostart"] = json!(true);
    lab.write("node.json", &config);
    let mut process = Process::spawn(&lab, command(&lab, &binary, false), "native-next");
    let ready = process.event("ready");
    let listeners = addresses(&ready);
    let next = transaction_for_network(&payer, 2, data["network_id"].as_str().unwrap().as_bytes());
    let included = submit(listeners[0], &next);
    assert!(included["block_height"].as_u64().unwrap() > 4);
    let expected = get(listeners[0], &account_path);
    assert_eq!(expected["nonce"], 2);
    assert_eq!(
        expected["balance"],
        999_999_000_000_000_000u64 - 100_000_000_000_000u64 - 7
    );
    assert_eq!(get(listeners[0], "/v3/peers/pubkey"), peer);
    shutdown(&mut process, &listeners);
    config["mining"]["autostart"] = json!(false);
    lab.write("node.json", &config);
    let mut process = Process::spawn(&lab, command(&lab, &binary, false), "native-restarted");
    let listeners = addresses(&process.event("ready"));
    assert_eq!(get(listeners[0], &account_path), expected);
    assert_eq!(get(listeners[0], &transaction_path), original_tx);
    let next_path = format!(
        "/v3/transactions/{}",
        api::encode(ApiType::TxHash, next.hash().as_ref())
    );
    assert_eq!(get(listeners[0], &next_path), included);
    assert_eq!(get(listeners[0], "/v3/peers/pubkey"), peer);
    shutdown(&mut process, &listeners);
    records(&lab, &rows);
    assert_eq!(source(&lab), original);
}
