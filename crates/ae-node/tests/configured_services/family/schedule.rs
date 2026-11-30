use super::*;
use ae_chain::{block::Block, interchange, repository};
use ae_protocol::ConsensusAlgorithm::{Cuckoo, OnDemand};
use ae_sync::chain::{
    self,
    on_demand::{control, runtime, service},
    pow::producer::mining,
};

fn prepared(lab: &Lab, case: &Value) -> node::Prepared {
    lab.write(
        "alloc.json",
        include_str!("../../../../ae-state/data/uat_accounts.json"),
    );
    let switch = case["switch_height"].as_u64().unwrap();
    let configuration = Configuration::from_value(json!({
        "fork_management":{"network_id":case["network"]},
        "system":{"custom_prefunded_accs_file":"alloc.json"},
        "chain":{"hard_forks":{"1":0},"consensus":{
            "0":{"type":"pow_cuckoo"}, switch.to_string():{"type":"on_demand"}
        }}
    }))
    .unwrap();
    let context = Context::new(Directories {
        home: "release".into(),
        data: "data".into(),
        log: "log".into(),
    })
    .unwrap();
    let open = configured::Prepared::load(
        &configuration.resolve(&context).unwrap(),
        None,
        &lab.0,
        &empty(),
        &Specification::from_value(&profile::default_value()).unwrap(),
        Default::default(),
        &6_000_000.into(),
        Default::default(),
        Default::default(),
    )
    .unwrap()
    .open("chain", Default::default())
    .unwrap();
    node::Prepared::new(open, Default::default()).unwrap()
}
fn blocks(case: &Value) -> Vec<Block> {
    let manifest = interchange::Manifest::decode(
        &hex::decode(case["manifest"].as_str().unwrap()).unwrap(),
        Default::default(),
    )
    .unwrap();
    case["chunks"]
        .as_array()
        .unwrap()
        .iter()
        .enumerate()
        .flat_map(|(index, chunk)| {
            interchange::decode_chunk(
                &hex::decode(chunk.as_str().unwrap()).unwrap(),
                index as u64,
                &manifest.chunks[index],
                &Default::default(),
                Default::default(),
            )
            .unwrap()
        })
        .collect()
}
async fn result(h: &node::Handle, ticket: service::Ticket) -> Arc<service::Completion> {
    within(async {
        loop {
            while h.try_output().is_some() {}
            assert!(h.status().failure.is_none(), "{:?}", h.status());
            if let Some(result) = ticket.try_result().unwrap() {
                return result;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
}
async fn active(h: &node::Handle, expected: ae_protocol::ConsensusAlgorithm) {
    within(async {
        loop {
            while h.try_output().is_some() {}
            assert!(h.status().failure.is_none(), "{:?}", h.status());
            assert_eq!(h.status().family, node::Family::Cuckoo);
            if h.status().active_consensus == Some(expected) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await;
}
fn empty_command() -> Command {
    Command::Blocks {
        count: 0,
        kind: Kind::Key,
    }
}

#[tokio::test]
async fn mixed_runtime_keeps_family_and_peers_while_commands_mining_and_owners_change() {
    let native: Value = serde_json::from_str(include_str!(
        "../../../../ae-chain/tests/fixtures/erlang_consensus_switch.json"
    ))
    .unwrap();
    for case in native["cases"].as_array().unwrap() {
        let lab = Lab::new();
        let p = prepared(&lab, case);
        let switch = case["switch_height"].as_u64().unwrap();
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
        let mut config = root_config(&lab);
        config.production.mining = Some(mining::Config::new(AccountPublicKey([42; 32])));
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
        active(&h, Cuckoo).await;
        h.pow()
            .unwrap()
            .workers()
            .map(|w| w.bindings())
            .unwrap()
            .admission
            .current()
            .unwrap()
            .client
            .set_minimum_miner_gas_price(2_000_000.into())
            .unwrap()
            .await
            .unwrap();
        let connections = h.connections().unwrap();
        let network = connections.current().unwrap().number;
        let listener = connections.current().unwrap().network.status().listening;
        assert!(listener.is_some());
        let old = h.commands().unwrap();
        let rejected = result(&h, old.client.submit(empty_command()).unwrap()).await;
        assert!(matches!(
            rejected.result.as_ref().unwrap().command.result,
            Err(control::Error::Host(runtime::Error::UnsupportedConsensus))
        ));
        assert!(!rejected.result.as_ref().unwrap().recovery_required);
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
        assert_eq!(
            h.pow()
                .unwrap()
                .workers()
                .map(|w| w.bindings())
                .unwrap()
                .admission
                .current()
                .unwrap()
                .client
                .bounded_miner_gas_price(1024)
                .unwrap()
                .await
                .unwrap()
                .value,
            2_000_000.into()
        );
        assert_eq!(old.production, h.commands().unwrap().production);
        let created = result(
            &h,
            h.commands().unwrap().client.submit(Command::Key).unwrap(),
        )
        .await;
        let report = created.result.as_ref().unwrap();
        assert!(!report.recovery_required);
        let control::Reply::Block(block) = report.command.result.as_ref().unwrap() else {
            panic!()
        };
        assert_eq!(block.header().common().height, switch);
        assert_eq!(db.view().unwrap().status().tip, Some(block.hash().unwrap()));

        h.set_producing(true).unwrap();
        within(async {
            loop {
                while h.try_output().is_some() {}
                let view = db.view().unwrap();
                let height = view
                    .require_header(view.status().tip.unwrap())
                    .unwrap()
                    .common()
                    .height;
                assert!(height < 128, "isolated production exceeded test bound");
                if height >= switch + 2 {
                    break;
                }
                drop(view);
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await;
        let pow = h.pow().unwrap();
        let stopped = pow
            .production()
            .unwrap()
            .current()
            .unwrap()
            .producer
            .control(ae_sync::chain::pow::producer::control::Command::Stop)
            .unwrap();
        within(async {
            loop {
                while h.try_output().is_some() {}
                if stopped.try_result().unwrap().is_some() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await;
        assert!(stopped.try_result().unwrap().unwrap().result.is_ok());
        h.set_producing(false).unwrap();

        db.rollback(
            repository::rollback::Target::Height(switch - 2),
            Default::default(),
        )
        .unwrap();
        let rejected = result(
            &h,
            h.commands()
                .unwrap()
                .client
                .submit(empty_command())
                .unwrap(),
        )
        .await;
        assert!(matches!(
            rejected.result.as_ref().unwrap().command.result,
            Err(control::Error::Host(runtime::Error::UnsupportedConsensus))
        ));
        active(&h, Cuckoo).await;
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
        let restored = result(
            &h,
            h.commands().unwrap().client.submit(Command::Key).unwrap(),
        )
        .await;
        assert!(restored.result.as_ref().unwrap().command.result.is_ok());
        let before = db.view().unwrap().status().revision;
        let old = h.commands().unwrap();
        within(
            pow.workers()
                .unwrap()
                .restart(workers::Child::Admission, 1)
                .unwrap()
                .wait(),
        )
        .await
        .unwrap();
        within(async {
            loop {
                while h.try_output().is_some() {}
                if h.status().ready && h.commands().is_some_and(|g| g.number > old.number) {
                    break;
                }
                assert!(h.status().failure.is_none(), "{:?}", h.status());
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await;
        assert!(old.client.status().joined && old.client.submit(Command::Key).is_err());
        assert_eq!(h.commands().unwrap().client.status().accepted, 0);
        assert_eq!(
            h.pow()
                .unwrap()
                .workers()
                .map(|w| w.bindings())
                .unwrap()
                .admission
                .current()
                .unwrap()
                .client
                .bounded_miner_gas_price(1024)
                .unwrap()
                .await
                .unwrap()
                .value,
            2_000_000.into()
        );
        assert_eq!(db.view().unwrap().status().revision, before);
        assert!(Arc::ptr_eq(&importer, &h.importer().unwrap()));
        active(&h, OnDemand).await;
        assert_eq!(connections.current().unwrap().number, network);
        assert_eq!(
            connections.current().unwrap().network.status().listening,
            listener
        );
        let final_result = result(
            &h,
            h.commands().unwrap().client.submit(Command::Key).unwrap(),
        )
        .await;
        assert!(final_result.result.as_ref().unwrap().command.result.is_ok());
        let exit = running.shutdown().await.unwrap();
        let node::Exit::Cuckoo(exit) = exit else {
            panic!()
        };
        assert_root_joined(&exit);
        assert!(exit.status.failure.is_none(), "{:?}", exit.status);
        assert_eq!(exit.status.active_consensus, None);
        let tip = db.view().unwrap().status().tip;
        drop((h, pow, connections, importer, db, exit));
        let reopened = prepared(&lab, case);
        assert_eq!(reopened.family(), node::Family::Cuckoo);
        assert_eq!(
            reopened
                .configured()
                .chain()
                .database()
                .view()
                .unwrap()
                .status()
                .tip,
            tip
        );
    }
}

#[path = "schedule/stratum.rs"]
mod stratum;
