use super::*;
use ae_chain::{block::Block, interchange, repository};
use ae_protocol::ConsensusAlgorithm;

#[test]
fn mixed_stratum_application_defers_manual_beneficiary_errors_and_restarts_foreground_paused() {
    use ae_sync::chain::on_demand::{control, runtime};
    let native: Value = serde_json::from_str(include_str!(
        "../../../../ae-chain/tests/fixtures/erlang_consensus_switch.json"
    ))
    .unwrap();
    let case = &native["cases"][0];
    let callbacks: Value = serde_json::from_str(include_str!(
        "../../fixtures/erlang_stratum_beneficiary.json"
    ))
    .unwrap();
    for row in callbacks["rows"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|r| r["switch"] == 2 && r["height"] == 1 && r["active"] == "on_demand")
    {
        let lab = Lab::new("pow_cuckoo", true);
        let mut config = lab.config();
        config["fork_management"]["network_id"] = case["network"].clone();
        config["chain"]["hard_forks"] = json!({"1":0});
        config["chain"]["consensus"]["2"] = json!({"type":"on_demand"});
        if row["configured"].is_null() {
            config["mining"]
                .as_object_mut()
                .unwrap()
                .remove("beneficiary");
        } else {
            config["mining"]["beneficiary"] = row["configured"].clone();
        }
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        config["stratum"] = json!({"enabled":true,"connection":{"port":port},"reward":{"keys":{"dir":"pool-keys"},"beneficiaries":[]}});
        lab.write("node.json", &config);
        std::fs::write(
            lab.0.join("alloc.json"),
            include_str!("../../../../ae-state/data/uat_accounts.json"),
        )
        .unwrap();
        // File schema validation and native application-environment values
        // are distinct boundaries. Keep file rejection, then test the raw
        // configured callback value through the actual application assembly.
        if ae_node::configuration::Configuration::from_value(config.clone()).is_err() {
            assert!(matches!(
                row["kind"].as_str().unwrap(),
                "invalid" | "prefix"
            ));
            config["mining"]
                .as_object_mut()
                .unwrap()
                .remove("beneficiary");
            lab.write("node.json", &config);
        }
        let configuration =
            ae_node::configuration::Configuration::from_value(config.clone()).unwrap();
        let mut context = ae_node::configuration::resolution::Context::new(
            ae_node::configuration::resolution::Directories {
                home: lab.0.to_str().unwrap().into(),
                data: lab.0.join("resources").to_str().unwrap().into(),
                log: lab.0.join("log").to_str().unwrap().into(),
            },
        )
        .unwrap();
        if !row["configured"].is_null() {
            context
                .set(
                    "aecore".into(),
                    "beneficiary".into(),
                    row["configured"].clone(),
                )
                .unwrap();
        }
        let prepared =
            ae_node::application::Prepared::load(
                &configuration,
                std::sync::Arc::new(context),
                &ae_node::configuration::execution::Specification::from_value(
                    &profile::default_value(),
                )
                .unwrap(),
                ae_node::application::Options::new(
                    lab.0.clone(),
                    lab.0.join("chain"),
                    ae_node::http::DryRunConfig::new(
                        PathBuf::from(env!("CARGO_BIN_EXE_ae-dry-run-worker")),
                        lab.0.join("dry-run"),
                    ),
                ),
            )
            .unwrap();
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let mut running = prepared.launch().unwrap();
                running.start_http().await.unwrap();
                let h = running.handle();
                let stratum = h.pow().unwrap().stratum().unwrap();
                assert!(stratum.signer.info().accepting);
                let pending = h.pending_key().unwrap().get().unwrap().await.unwrap();
                let reward =
                    ae_types::AccountPublicKey(pending.result.as_ref().unwrap().beneficiary);
                let first = h
                    .commands()
                    .unwrap()
                    .client
                    .submit(control::Command::Key)
                    .unwrap()
                    .wait()
                    .await
                    .unwrap();
                assert!(matches!(
                    first.result.as_ref().unwrap().command.result,
                    Err(control::Error::Host(runtime::Error::UnsupportedConsensus))
                ));
                let importer = h.importer().unwrap();
                importer
                    .import_synced_block(
                        hex::decode(case["blocks"][1]["wire"].as_str().unwrap()).unwrap(),
                        u64::MAX - 600_000,
                    )
                    .unwrap()
                    .wait()
                    .await
                    .unwrap();
                let command = h
                    .commands()
                    .unwrap()
                    .client
                    .submit(control::Command::Key)
                    .unwrap()
                    .wait()
                    .await
                    .unwrap();
                let report = command.result.as_ref().unwrap();
                assert!(!report.recovery_required);
                match &report.command.result {
                    Ok(control::Reply::Block(block)) => {
                        let Block::Key(header) = block.as_ref() else {
                            panic!()
                        };
                        assert_eq!(
                            hex::encode(header.beneficiary),
                            row["command"]["beneficiary"]
                        );
                        assert_ne!(header.beneficiary, reward.0);
                    }
                    Err(control::Error::Host(error)) => {
                        let native = match error {
                            runtime::Error::BeneficiaryNotConfigured => {
                                "{badmatch,{error,beneficiary_not_configured}}"
                            }
                            runtime::Error::BeneficiaryEncoding(
                                ae_codec::api::SafeDecodeError::InvalidEncoding,
                            ) => "{badmatch,{error,{beneficiary_error,invalid_encoding}}}",
                            runtime::Error::BeneficiaryEncoding(
                                ae_codec::api::SafeDecodeError::InvalidPrefix,
                            ) => "{badmatch,{error,{beneficiary_error,invalid_prefix}}}",
                            _ => panic!("{error:?}"),
                        };
                        assert_eq!(row["command"]["reason"], native);
                        importer
                            .import_synced_block(
                                hex::decode(case["blocks"][2]["wire"].as_str().unwrap()).unwrap(),
                                u64::MAX - 600_000,
                            )
                            .unwrap()
                            .wait()
                            .await
                            .unwrap();
                    }
                    _ => panic!(),
                }
                let pending = h.pending_key().unwrap().get().unwrap().await.unwrap();
                assert_eq!(pending.result.as_ref().unwrap().beneficiary, reward.0);
                let exit = running.shutdown().await.unwrap();
                assert!(
                    exit.status().joined && exit.status().failure.is_none(),
                    "{:?}",
                    exit.status()
                );
            });
        config["mining"]["autostart"] = json!(true);
        config["mining"]["cuckoo"]["miners"] =
            json!([{"executable":"never-launch-this-cuckoo-miner"}]);
        lab.write("node.json", &config);
        let mut process = Process::spawn(&lab, lab.command(), "mixed-stratum-paused");
        let ready = process.event("ready");
        assert_eq!(ready["family"], "Cuckoo");
        assert_eq!(ready["active_consensus"], "OnDemand");
        let address = addresses(&ready)[0];
        let transport: SocketAddr = ready["stratum"].as_str().unwrap().parse().unwrap();
        let stream = TcpStream::connect((std::net::Ipv4Addr::LOCALHOST, transport.port())).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut stream = BufReader::new(stream);
        writeln!(stream.get_mut(),"{}",json!({"jsonrpc":"2.0","id":1,"method":"mining.subscribe","params":["test/1",null,null,port]})).unwrap();
        let mut text = String::new();
        stream.read_line(&mut text).unwrap();
        let response: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(response["id"], 1);
        assert!(response["error"].is_null());
        for _ in 0..3 {
            let (code, height) = request(
                address,
                "GET /v3/key-blocks/current/height HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
            );
            assert_eq!(code, 200);
            assert_eq!(height["height"], 2);
            thread::sleep(Duration::from_millis(20));
        }
        process.signal(rustix::process::Signal::TERM);
        assert_eq!(
            process.event("stopped"),
            json!({"event":"stopped","joined":true,"failed":false})
        );
        process.wait(true);
        text.clear();
        assert_eq!(stream.read_line(&mut text).unwrap(), 0);
    }
}

fn mixed_archive(case: &Value) -> (Lab, Manifest) {
    let switch = case["switch_height"].as_u64().unwrap();
    let lab = Lab::new("pow_cuckoo", true);
    let mut config = lab.config();
    config["fork_management"]["network_id"] = case["network"].clone();
    config["chain"]["hard_forks"] = json!({"1":0});
    config["chain"]["consensus"][switch.to_string()] = json!({"type":"on_demand"});
    lab.write("node.json", &config);
    std::fs::write(
        lab.0.join("alloc.json"),
        include_str!("../../../../ae-state/data/uat_accounts.json"),
    )
    .unwrap();
    let archive = lab.0.join("archive");
    std::fs::create_dir(&archive).unwrap();
    let manifest = hex::decode(case["manifest"].as_str().unwrap()).unwrap();
    std::fs::write(archive.join("manifest.rlp"), &manifest).unwrap();
    let manifest = Manifest::decode(&manifest, Default::default()).unwrap();
    for (i, chunk) in case["chunks"].as_array().unwrap().iter().enumerate() {
        std::fs::write(
            archive.join(format!("{i:08}.rlp")),
            hex::decode(chunk.as_str().unwrap()).unwrap(),
        )
        .unwrap();
    }
    (lab, manifest)
}

#[test]
fn checkpoint_enforcement_stops_at_the_on_demand_switch() {
    use ae_codec::api::{self, ApiType};
    let native: Value = serde_json::from_str(include_str!(
        "../../../../ae-chain/tests/fixtures/erlang_consensus_switch.json"
    ))
    .unwrap();
    let case = &native["cases"][0];
    assert_eq!(case["switch_height"], 2);
    let (lab, manifest) = mixed_archive(case);
    let file = "resources/aecore/.block_whitelist_test.json";
    let key = hex::decode(case["blocks"][1]["hash"].as_str().unwrap()).unwrap();
    let good = api::encode(ApiType::KeyBlockHash, &key);
    let wrong = api::encode(ApiType::KeyBlockHash, manifest.genesis.as_ref());
    lab.write(file, &json!({"1":wrong,"2":wrong}));
    let prepared = prepare(&lab, Default::default()).unwrap();
    assert_eq!(
        prepared.identity().algorithm_at(1),
        ConsensusAlgorithm::Cuckoo
    );
    assert_eq!(
        prepared.identity().algorithm_at(2),
        ConsensusAlgorithm::OnDemand
    );
    let mut replay = prepared.start().unwrap();
    let genesis = replay.step(1, now()).unwrap();
    assert_eq!(genesis.blocks, 1);
    let mismatch = replay.step(1, now()).unwrap_err();
    assert_eq!(mismatch.phase, "import execution");
    assert!(mismatch.detail().contains("Checkpoint"), "{mismatch:?}");
    assert_eq!(replay.progress(), &genesis);
    drop(replay);

    // Correct only the Cuckoo checkpoint. The mismatched entry at the
    // first on-demand key must remain inert after the switch.
    lab.write(file, &json!({"1":good,"2":wrong}));
    let mut resumed = prepare(&lab, Default::default()).unwrap().start().unwrap();
    assert_eq!(resumed.progress(), &genesis);
    assert_eq!(resumed.step(1, now()).unwrap().blocks, 2);
    assert_eq!(resumed.step(1, now()).unwrap().blocks, 3);
    drop(resumed);
    let reopened = prepare(&lab, Default::default()).unwrap().start().unwrap();
    assert_eq!(reopened.progress().blocks, 3);
}

#[test]
fn native_mixed_archive_cli_resumes_and_rejects_changed_activation() {
    let native: Value = serde_json::from_str(include_str!(
        "../../../../ae-chain/tests/fixtures/erlang_consensus_switch.json"
    ))
    .unwrap();
    for case in native["cases"].as_array().unwrap() {
        let switch = case["switch_height"].as_u64().unwrap();
        let (lab, manifest) = mixed_archive(case);
        let mut config = lab.config();
        let original = source(&lab);
        let prepared = prepare(&lab, Default::default()).unwrap();
        let identity = prepared.identity().clone();
        assert_eq!(
            identity.algorithm_at(switch - 1),
            ConsensusAlgorithm::Cuckoo
        );
        assert_eq!(identity.algorithm_at(switch), ConsensusAlgorithm::OnDemand);
        let mut import = prepared.start().unwrap();
        while import.progress().blocks <= switch {
            import.step(1, now()).unwrap();
        }
        let progress = import.progress().clone();
        drop(import);
        let mut changed = config.clone();
        changed["chain"]["consensus"]
            .as_object_mut()
            .unwrap()
            .remove(&switch.to_string());
        changed["chain"]["consensus"][(switch + 1).to_string()] = json!({"type":"on_demand"});
        lab.write("node.json", &changed);
        assert!(prepare(&lab, Default::default()).unwrap().start().is_err());
        lab.write("node.json", &config);
        let resumed = prepare(&lab, Default::default()).unwrap().start().unwrap();
        assert_eq!(resumed.progress(), &progress);
        drop(resumed);
        let mut process = Process::spawn(&lab, import_command(&lab), "mixed-import");
        assert_eq!(process.event("import_started")["blocks"], progress.blocks);
        let completed = terminal(&process);
        assert_eq!(completed["event"], "import_complete");
        assert_eq!(completed["blocks"], manifest.blocks);
        process.wait(true);
        let db = ae_storage::Database::open(lab.0.join("chain"), identity.clone()).unwrap();
        let view = db.view().unwrap();
        assert_eq!(view.status().tip, Some(manifest.anchor));
        assert_eq!(
            view.require_record(manifest.anchor).unwrap().roots,
            manifest.roots
        );
        for (i, chunk) in case["chunks"].as_array().unwrap().iter().enumerate() {
            let decoded = interchange::decode_chunk(
                &hex::decode(chunk.as_str().unwrap()).unwrap(),
                i as u64,
                &manifest.chunks[i],
                view.config(),
                Default::default(),
            )
            .unwrap();
            for block in decoded {
                assert_eq!(view.require_block(block.hash().unwrap()).unwrap(), block);
                if let Block::Micro(micro) = block {
                    for tx in micro.transactions {
                        assert_eq!(
                            view.transaction(tx.hash()).unwrap().unwrap().encode(),
                            tx.encode()
                        );
                    }
                }
            }
        }
        view.verify_tip().unwrap();
        assert_eq!(source(&lab), original);
        assert!(!lab.0.join("keys").exists());
        assert_eq!(view.identity().consensus, ae_protocol::ConsensusType::Pow);
        assert!(
            matches!(repository::Identity::decode(&view.identity().encode()), Ok(id) if &id == view.identity())
        );
        drop(view);
        drop(db);
        // The foreground runtime reuses the complete imported identity and
        // selects the active module at the stored tip, not just at genesis.
        let mut process = Process::spawn(&lab, lab.command(), "mixed-stopped");
        let ready = process.event("ready");
        assert_eq!(ready["family"], "Cuckoo");
        assert_eq!(ready["active_consensus"], "OnDemand");
        assert!(ready["sync"].is_string());
        let address = addresses(&ready)[0];
        let (code, current) = request(
            address,
            "GET /v3/key-blocks/current HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        );
        assert_eq!(code, 200);
        assert_eq!(current["height"], manifest.height);
        assert_eq!(
            current["hash"],
            ae_codec::api::encode(
                ae_codec::api::ApiType::KeyBlockHash,
                manifest.anchor.as_ref()
            )
        );
        process.signal(rustix::process::Signal::TERM);
        assert_eq!(
            process.event("stopped"),
            json!({"event":"stopped","joined":true,"failed":false})
        );
        process.wait(true);

        config["mining"]["autostart"] = json!(true);
        config["mining"]["cuckoo"]["miners"] =
            json!([{"executable":"never-launch-this-cuckoo-miner"}]);
        lab.write("node.json", &config);
        let mut process = Process::spawn(&lab, lab.command(), "mixed-automatic");
        let ready = process.event("ready");
        assert_eq!(ready["family"], "Cuckoo");
        assert_eq!(ready["active_consensus"], "OnDemand");
        let address = addresses(&ready)[0];
        let deadline = Instant::now() + Duration::from_secs(15);
        let produced = loop {
            let (code, current) = request(
                address,
                "GET /v3/key-blocks/current HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
            );
            assert_eq!(code, 200);
            let height = current["height"].as_u64().unwrap();
            assert!(
                height < manifest.height + 64,
                "isolated production exceeded test bound"
            );
            if height >= manifest.height + 2 {
                assert_eq!(current["nonce"], 1338);
                break height;
            }
            assert!(Instant::now() < deadline, "on-demand production: {current}");
            thread::sleep(Duration::from_millis(10));
        };
        process.signal(rustix::process::Signal::INT);
        assert_eq!(
            process.event("stopped"),
            json!({"event":"stopped","joined":true,"failed":false})
        );
        process.wait(true);
        let db = ae_storage::Database::open(lab.0.join("chain"), identity).unwrap();
        let view = db.view().unwrap();
        let tip = view.require_header(view.status().tip.unwrap()).unwrap();
        assert!(tip.common().height >= produced);
        assert_eq!(
            view.require_record(manifest.anchor).unwrap().roots,
            manifest.roots
        );
        view.verify_tip().unwrap();
        assert_eq!(source(&lab), original);
    }
}
