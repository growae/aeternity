use super::*;
use ae_chain::gossip::height::{Binding, ReadError};
use ae_node::{application::Plan, configuration::application_input::Snapshot};
use std::collections::BTreeMap;
#[tokio::test]
async fn captured_height_reaches_parent_and_direct_hyperchain_with_one_identity() {
    let parent = Parent::start();
    for development in [false, true] {
        let lab = Hc::new(
            8,
            json!({"dev_mode":development,"offline_mode":false}),
            &parent,
        );
        let (config, options) = application_inputs(&lab, false);
        let config = config
            .update(
                Configuration::from_value(json!({
                    "sync":{"max_outbound":0},
                    "mining":{"autostart":false},
                    "dev_mode":{"keyblock_interval":0,"microblock_interval":0,"auto_emit_microblocks":false}
                })).unwrap(),
                false,
            )
            .unwrap()
            .into_configuration();
        let path=lab.temp.write("height.config",r#"[{aecore,[{sync_max_tcp_probes,0},{gossip_allowed_height_from_top,{'$value',"$env(loop)"}},{loop,{'$value',"$env(loop)"}}]}]."#);
        let snapshot =
            Snapshot::capture(&[path], &lab.temp.0, &lab.temp.0, &BTreeMap::new()).unwrap();
        let mut context = lab.temp.context();
        snapshot.apply(&mut context).unwrap();
        let plan = Plan::load(&config, Arc::new(context), &lab.profile, options).unwrap();
        let (prepared, transition) = if development {
            // Native development init emits a key only at height zero, while
            // HC deliberately does not implement the emitter's command API.
            // Start this live getter case from an actually produced HC key.
            let (original, storage) = nonzero_storage(&lab, &config).await;
            let guard = storage.configuration().begin_transition().unwrap();
            let prepared = plan
                .clone()
                .bind_reload(&storage, &guard)
                .unwrap()
                .activate()
                .unwrap();
            (prepared, Some((original, guard)))
        } else {
            (plan.clone().open().unwrap(), None)
        };
        let mut running = prepared.launch().unwrap();
        let servers = tokio::time::timeout(Duration::from_secs(20), running.start_http())
            .await
            .unwrap()
            .unwrap();
        let mut handle = running.handle();
        ready(&mut handle).await;
        if let Some((original, mut guard)) = transition {
            // Ordinary rebinding retains the database-lifetime height source.
            // Publish the changed captured policy through the coherent reload.
            tokio::time::timeout(
                Duration::from_secs(20),
                running.apply_reload(&original, &plan, &mut guard),
            )
            .await
            .unwrap()
            .unwrap();
            guard.commit().unwrap();
        }
        let emitter = handle.development_emitter();
        assert_eq!(emitter.is_some(), development);
        if let Some(emitter) = &emitter {
            tokio::time::timeout(Duration::from_secs(20), async {
                loop {
                    let status = emitter.status();
                    assert!(
                        status.failure.is_none(),
                        "{status:?}; {:?}",
                        handle.status()
                    );
                    if status.initialized {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
            })
            .await
            .unwrap();
            assert_eq!(emitter.status().bootstrap_commands, 0);
        }
        let connection = handle.hyperchain().unwrap().connections();
        // Development mode retains the direct importer but does not start the
        // normal-network connection owner.
        assert_eq!(connection.is_some(), !development);
        if let Some(connection) = &connection {
            assert_eq!(connection.status().restart_attempts, 0);
        }
        let client = running.storage().configuration();
        let source = client.gossip_height().unwrap();
        let importer = handle.importer().unwrap();
        assert!(Binding::same(Some(&source), importer.gossip_height()));
        assert!(matches!(
            source.allows(10, 10),
            Err(ReadError::Expansion(_))
        ));
        client
            .update(
                Configuration::from_value(json!({"sync":{"gossip_allowed_height_from_top":0}}))
                    .unwrap(),
                false,
                None,
                || true,
            )
            .unwrap();
        assert!(!source.allows(9, 10).unwrap());
        assert!(!importer.gossip_height().unwrap().allows(9, 10).unwrap());
        drop(importer);
        let exit = tokio::time::timeout(Duration::from_secs(20), running.shutdown())
            .await
            .unwrap()
            .unwrap();
        assert!(exit.status().joined && !exit.status().running);
        if let Some(connection) = &connection {
            assert!(connection.status().joined);
        }
        assert!(servers.iter().all(|s| s.status().joined));
        if let Some(emitter) = &emitter {
            let status = emitter.status();
            assert!(
                status.joined && !status.running && status.failure.is_none(),
                "{status:?}"
            );
            assert_eq!(status.outstanding_controls, 0);
        }
    }
}

async fn nonzero_storage(
    lab: &Hc,
    config: &Configuration,
) -> (Plan, ae_node::application::Storage) {
    let offline = config
        .update(
            Configuration::from_value(json!({"system":{"offline_mode":true}})).unwrap(),
            false,
        )
        .unwrap()
        .into_configuration();
    let (_, mut options) = application_inputs(lab, false);
    options.preparation.hyperchain.micro_cycle_ms = Some(1);
    let plan = Plan::load(
        &offline,
        Arc::new(lab.temp.context()),
        &lab.profile,
        options,
    )
    .unwrap();
    let prepared = plan.clone().open().unwrap();
    let storage = prepared.storage().clone();
    let db = storage.database().clone();
    let running = prepared.launch().unwrap();
    let mut handle = running.handle();
    ready(&mut handle).await;
    assert!(handle.development_emitter().is_none());
    handle.set_producing(true).unwrap();
    tokio::time::timeout(Duration::from_secs(25), async {
        loop {
            assert!(handle.status().failure.is_none(), "{:?}", handle.status());
            while handle.try_output().is_some() {}
            let view = db.view().unwrap();
            if view
                .require_header(view.status().tip.unwrap())
                .unwrap()
                .common()
                .height
                > 0
            {
                break;
            }
            drop(view);
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
    handle.set_producing(false).unwrap();
    tokio::time::timeout(Duration::from_secs(25), async {
        loop {
            assert!(handle.status().failure.is_none(), "{:?}", handle.status());
            while handle.try_output().is_some() {}
            let status = handle.hyperchain().unwrap().status().producer.unwrap();
            if !status.producing && !status.stopping {
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
    let exit = tokio::time::timeout(Duration::from_secs(25), running.shutdown())
        .await
        .unwrap()
        .unwrap();
    assert!(exit.status().joined && exit.status().failure.is_none());
    drop(exit);
    assert!(ae_storage::snapshots::Owner::current(&db).is_err());
    let view = db.view().unwrap();
    let first = view.canonical_key(1).unwrap().unwrap();
    assert!(matches!(
        view.require_block(first).unwrap(),
        ae_chain::block::Block::Key(_)
    ));
    drop(view);
    (plan, storage)
}
