use super::*;
use crate::stratum_root::{authorize, configuration_for, packet, subscribe};
use ae_codec::api::{ApiType, SafeDecodeError, decode_as};

async fn wait(h: &node::Handle, mut check: impl FnMut() -> bool) {
    within(async {
        loop {
            while h.try_output().is_some() {}
            assert!(h.status().failure.is_none(), "{:?}", h.status());
            if check() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await;
}
fn beneficiary(row: &Value) -> runtime::Beneficiary {
    row["configured"]
        .as_str()
        .map(|text| {
            decode_as(ApiType::AccountPubkey, text)
                .map(|key| AccountPublicKey(key.try_into().unwrap()))
        })
        .transpose()
}
fn check_command(report: &runtime::Report, row: &Value) {
    assert!(!report.recovery_required);
    match &report.command.result {
        Ok(control::Reply::Block(block)) => {
            let Block::Key(header) = block.as_ref() else {
                panic!()
            };
            assert_eq!(row["command"]["result"], "block");
            assert_eq!(
                hex::encode(header.beneficiary),
                row["command"]["beneficiary"]
            );
            // Native emit_kb admits the unsealed key candidate directly.
            assert_eq!(header.nonce, 0);
            assert_eq!(header.target, 1338);
        }
        Err(control::Error::Host(error)) => {
            let native = match error {
                runtime::Error::BeneficiaryNotConfigured => {
                    "{badmatch,{error,beneficiary_not_configured}}"
                }
                runtime::Error::BeneficiaryEncoding(SafeDecodeError::InvalidEncoding) => {
                    "{badmatch,{error,{beneficiary_error,invalid_encoding}}}"
                }
                runtime::Error::BeneficiaryEncoding(SafeDecodeError::InvalidPrefix) => {
                    "{badmatch,{error,{beneficiary_error,invalid_prefix}}}"
                }
                _ => panic!("unexpected command error: {error:?}"),
            };
            assert_eq!(row["command"]["reason"], native);
        }
        _ => panic!("unexpected command result"),
    }
}

#[tokio::test]
async fn mixed_stratum_runtime_keeps_tcp_payout_and_reward_owners_across_commands_restarts_and_rollback()
 {
    let native: Value = serde_json::from_str(include_str!(
        "../../../../../ae-chain/tests/fixtures/erlang_consensus_switch.json"
    ))
    .unwrap();
    let callbacks: Value = serde_json::from_str(include_str!(
        "../../../fixtures/erlang_stratum_beneficiary.json"
    ))
    .unwrap();
    for case in native["cases"].as_array().unwrap() {
        let switch = case["switch_height"].as_u64().unwrap();
        for row in callbacks["rows"].as_array().unwrap().iter().filter(|row| {
            row["switch"] == switch && row["height"] == switch - 1 && row["active"] == "on_demand"
        }) {
            let lab = Lab::new();
            let p = prepared(&lab, case);
            let blocks = blocks(case);
            let db = p.configured().chain().database().clone();
            let importer = chain::Importer::new(
                db.clone(),
                p.configured().execution().execution().clone(),
                p.pow().unwrap().rules().clone(),
                Default::default(),
            )
            .unwrap();
            for block in &blocks[1..(switch - 1) as usize] {
                importer
                    .import_synced_block(block.encode().unwrap(), u64::MAX - 600_000)
                    .unwrap()
                    .wait()
                    .await
                    .unwrap();
            }
            importer.stop();
            drop(importer);
            let mut s = configuration_for(&lab, case["network"].as_str().unwrap().as_bytes());
            s.transport.session.skip_blocks = 0;
            let reward = s.beneficiary();
            let mut config = root_config(&lab);
            config.production.command_beneficiary = Some(beneficiary(row));
            config.stratum = Some(Arc::new(s));
            let running = p
                .launch(
                    node::Settings::Cuckoo(Box::new(node::Automatic {
                        config,
                        clocks: Arc::new(group::SystemClocks::default()),
                    })),
                    || Ok(Default::default()),
                )
                .unwrap();
            let mut h = running.handle();
            ready(&mut h).await;
            let pow = h.pow().unwrap();
            let stratum = pow.stratum().unwrap();
            let mining = stratum.accounting.mining().unwrap();
            let epoch = mining.epoch();
            let payout_epoch = mining.payout_status().unwrap().epoch;
            let address = stratum.transport.address();
            let mut stream = subscribe(&stratum).await;
            authorize(&mut stream).await;
            let connection = stratum.transport.connections().pop().unwrap();
            let status = within(connection.status().unwrap()).await.unwrap().unwrap();
            let nonce = status.session.extra_nonce();
            drop(status);
            wait(&h, || mining.production_status().unwrap().published > 0).await;
            let first = mining.production_status().unwrap().last.unwrap();
            assert_eq!(first.candidate.header().beneficiary, reward.0);
            let rejected = result(
                &h,
                h.commands().unwrap().client.submit(Command::Key).unwrap(),
            )
            .await;
            assert!(matches!(
                rejected.result.as_ref().unwrap().command.result,
                Err(control::Error::Host(runtime::Error::UnsupportedConsensus))
            ));
            let importer = h.importer().unwrap();
            importer
                .import_synced_block(
                    blocks[(switch - 1) as usize].encode().unwrap(),
                    u64::MAX - 600_000,
                )
                .unwrap()
                .wait()
                .await
                .unwrap();
            active(&h, OnDemand).await;
            wait(&h, || {
                mining.production_status().unwrap().waiting_for_consensus
                    && mining.production_status().unwrap().preparing.is_none()
            })
            .await;
            assert!(mining.info().unwrap().active.is_empty());
            let pending = within(h.pending_key().unwrap().get().unwrap())
                .await
                .unwrap();
            assert_eq!(pending.result.as_ref().unwrap().beneficiary, reward.0);
            let command = result(
                &h,
                h.commands().unwrap().client.submit(Command::Key).unwrap(),
            )
            .await;
            let report = command.result.as_ref().unwrap();
            check_command(report, row);
            if report.command.result.is_err() {
                importer
                    .import_synced_block(
                        blocks[switch as usize].encode().unwrap(),
                        u64::MAX - 600_000,
                    )
                    .unwrap()
                    .wait()
                    .await
                    .unwrap();
            }
            h.set_producing(true).unwrap();
            wait(&h, || {
                pow.production()
                    .unwrap()
                    .current()
                    .unwrap()
                    .producer
                    .status()
                    .enabled
            })
            .await;
            assert!(
                pow.production()
                    .unwrap()
                    .current()
                    .unwrap()
                    .producer
                    .status()
                    .mining
                    .is_none()
            );
            h.set_producing(false).unwrap();
            wait(&h, || {
                !pow.production()
                    .unwrap()
                    .current()
                    .unwrap()
                    .producer
                    .status()
                    .enabled
            })
            .await;
            for child in [workers::Child::Admission, workers::Child::Keys] {
                let previous = h.commands().unwrap();
                let revision = db.view().unwrap().status().revision;
                within(pow.workers().unwrap().restart(child, 1).unwrap().wait())
                    .await
                    .unwrap();
                wait(&h, || {
                    h.status().ready && h.commands().is_some_and(|g| g.number > previous.number)
                })
                .await;
                assert!(previous.client.status().joined);
                assert!(previous.client.submit(Command::Key).is_err());
                assert_eq!(db.view().unwrap().status().revision, revision);
                assert_eq!(h.commands().unwrap().client.status().accepted, 0);
                assert!(stratum.signer.same_worker(&pow.stratum().unwrap().signer));
                assert_eq!(pow.stratum().unwrap().transport.address(), address);
                assert_eq!(mining.epoch(), epoch);
                assert_eq!(mining.payout_status().unwrap().epoch, payout_epoch);
                assert!(!connection.is_closed());
                active(&h, OnDemand).await;
                check_command(command.result.as_ref().unwrap(), row);
            }
            let signature = stratum
                .signer
                .sign_binary(b"mixed stratum reward owner", reward)
                .unwrap()
                .wait_timeout(Duration::from_secs(5))
                .unwrap()
                .unwrap();
            assert!(ae_crypto::verify_ed25519(
                &reward,
                b"mixed stratum reward owner",
                &signature
            ));
            let published = mining.production_status().unwrap().published;
            db.rollback(
                repository::rollback::Target::Height(switch - 2),
                Default::default(),
            )
            .unwrap();
            active(&h, Cuckoo).await;
            wait(&h, || {
                mining.production_status().unwrap().published > published
            })
            .await;
            let resumed = mining.production_status().unwrap().last.unwrap();
            assert_eq!(resumed.candidate.header().beneficiary, reward.0);
            let job = resumed.candidate.work().unwrap().id().unwrap();
            loop {
                let message = packet(&mut stream).await;
                if message["method"] == "mining.notify" && message["params"][0] == job {
                    break;
                }
            }
            let status = within(connection.status().unwrap()).await.unwrap().unwrap();
            assert_eq!(status.session.extra_nonce(), nonce);
            assert!(status.session.account().is_some());
            drop(status);
            assert_eq!(mining.epoch(), epoch);
            assert_eq!(mining.payout_status().unwrap().epoch, payout_epoch);
            let exit = running.shutdown().await.unwrap();
            let node::Exit::Cuckoo(exit) = exit else {
                panic!()
            };
            assert_root_joined(&exit);
            assert!(exit.status.failure.is_none(), "{:?}", exit.status);
            assert!(stratum.signer.info().joined && stratum.transport.is_closed());
            assert!(exit.stratum.as_ref().unwrap().report.settled());
        }
    }
}
