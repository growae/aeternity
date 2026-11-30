use super::*;
use ae_chain::{block::Block, interchange, repository};
use ae_protocol::ConsensusAlgorithm;

#[test]
fn native_mixed_archive_cli_resumes_and_rejects_changed_activation() {
    let native: Value = serde_json::from_str(include_str!(
        "../../../../ae-chain/tests/fixtures/erlang_consensus_switch.json"
    ))
    .unwrap();
    for case in native["cases"].as_array().unwrap() {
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
        let db = ae_storage::Database::open(lab.0.join("chain"), identity).unwrap();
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
        // Runtime startup is a separate integration gate; import does not
        // silently start a producer that still uses only the genesis algorithm.
        assert_eq!(view.identity().consensus, ae_protocol::ConsensusType::Pow);
        assert!(
            matches!(repository::Identity::decode(&view.identity().encode()), Ok(id) if &id == view.identity())
        );
    }
}
