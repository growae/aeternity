use super::*;
use crate::test_support::consensus_switch::Fixture;

const WALL: u64 = u64::MAX - 600_000;

#[tokio::test]
async fn key_submission_rules_keep_schedule_height_and_importer_lifetime() {
    for index in 0..2 {
        let fixture = Fixture::new(index);
        let importer = Importer::new(
            fixture.db.clone(),
            fixtures::execution(&fixture.network),
            fixtures::rules(fixture.identity.genesis),
            Default::default(),
        )
        .unwrap();
        for height in [
            0,
            u128::from(fixture.switch) - 1,
            u128::from(fixture.switch),
            u128::from(u64::MAX) + 1,
        ] {
            let at = height.min(u128::from(u64::MAX)) as u64;
            let (mode, algorithm) = importer.key_block_consensus(height).unwrap();
            assert_eq!(mode, ae_codec::headers::HeaderMode::ProofOfWork);
            assert_eq!(algorithm, fixture.identity.algorithm_at(at));
            assert_eq!(
                importer.key_block_rules(height).unwrap().protocol,
                fixture.network.version_at(at).unwrap()
            );
        }
        importer.stop();
        importer.join().await;
        assert!(matches!(
            importer.key_block_consensus(1),
            Err(Error::Closed)
        ));
        assert!(matches!(importer.key_block_rules(1), Err(Error::Closed)));
    }
}

#[tokio::test]
async fn live_native_mixed_admission_uses_height_rules_and_filters_only_on_demand_checkpoints() {
    for index in 0..2 {
        let fixture = Fixture::new(index);
        let mut rules = fixtures::rules(fixture.identity.genesis);
        rules.checkpoints.insert(1, Hash256::ZERO);
        let wrong = Importer::new(
            fixture.db.clone(),
            fixtures::execution(&fixture.network),
            rules.clone(),
            Default::default(),
        )
        .unwrap();
        assert!(matches!(
            wrong
                .import_block(fixture.blocks[1].encode().unwrap(), WALL)
                .unwrap()
                .wait()
                .await,
            Err(Failure {
                error: Error::BlockedByWhitelist,
                ..
            })
        ));
        assert_eq!(fixture.db.view().unwrap().status().revision, 1);
        wrong.stop();
        wrong.join().await;
        drop(wrong);
        rules
            .checkpoints
            .insert(1, fixture.blocks[1].hash().unwrap());
        rules.checkpoints.insert(fixture.switch, Hash256::ZERO);
        rules.checkpoints.insert(185, Hash256::ZERO);
        let importer = Importer::new(
            fixture.db.clone(),
            fixtures::execution(&fixture.network),
            rules,
            Default::default(),
        )
        .unwrap();
        assert_eq!(importer.context.strategy.checkpoints().len(), 1);
        for (i, block) in fixture.blocks.iter().enumerate().skip(1) {
            if block.header().common().height == fixture.switch {
                let Block::Key(mut invalid) = block.clone() else {
                    panic!()
                };
                invalid.target = ae_consensus::target::HIGHEST_TARGET.0;
                let before = fixture.db.view().unwrap().status();
                assert!(
                    importer
                        .import_block(Block::Key(invalid).encode().unwrap(), WALL)
                        .unwrap()
                        .wait()
                        .await
                        .is_err()
                );
                assert_eq!(fixture.db.view().unwrap().status(), before);
            }
            let report = importer
                .import_block(block.encode().unwrap(), WALL)
                .unwrap()
                .wait()
                .await
                .unwrap();
            assert_eq!(report.accepted.len(), 1);
            let view = fixture.db.view().unwrap();
            let hash = block.hash().unwrap();
            assert_eq!(view.status().tip, Some(hash));
            assert_eq!(view.require_block(hash).unwrap(), *block);
            let key = importer.top_key().unwrap().wait().await.unwrap();
            assert_eq!(key.selected.top, hash);
            assert_eq!(
                key.algorithm,
                if key.header.common.height < fixture.switch {
                    ae_protocol::ConsensusAlgorithm::Cuckoo
                } else {
                    ae_protocol::ConsensusAlgorithm::OnDemand
                }
            );
            assert_eq!(key.genesis, fixture.identity.genesis);
            assert_eq!(key.network, fixture.network);
            assert_eq!(Header::Key(key.header).hash().unwrap(), key.selected.key);
            let record = view.require_record(hash).unwrap();
            assert_eq!(
                serde_json::to_value(
                    record
                        .roots
                        .array()
                        .map(|r| r.map_or_else(String::new, |h| hex::encode(h.0)))
                )
                .unwrap(),
                fixture.rows[i]["roots"]
            );
            assert_eq!(
                record.fees,
                ae_types::Unsigned::from_decimal(fixture.rows[i]["fees"].as_str().unwrap())
                    .unwrap()
            );
        }
        assert_eq!(
            fixture
                .db
                .view()
                .unwrap()
                .require_record(fixture.manifest.anchor)
                .unwrap()
                .roots,
            fixture.manifest.roots
        );
        importer.stop();
        importer.join().await;
        drop(importer);
        let restarted = fixture.importer();
        assert_eq!(
            restarted.algorithm_at(fixture.switch),
            ae_protocol::ConsensusAlgorithm::OnDemand
        );
        assert_eq!(
            restarted.top_key().unwrap().wait().await.unwrap().algorithm,
            ae_protocol::ConsensusAlgorithm::OnDemand
        );
        for height in [fixture.switch - 1, 0] {
            fixture
                .db
                .rollback(
                    repository::rollback::Target::Height(height),
                    Default::default(),
                )
                .unwrap();
            let key = restarted.top_key().unwrap().wait().await.unwrap();
            assert_eq!(key.algorithm, ae_protocol::ConsensusAlgorithm::Cuckoo);
            assert_eq!(key.header.common.height, height);
            assert_eq!(key.selected.height, height);
            assert_eq!(key.genesis, fixture.identity.genesis);
            assert_eq!(key.network, fixture.network);
        }
        restarted.stop();
        restarted.join().await;
    }
}
