use super::*;
use ae_node::{
    application::{self, Plan},
    dev_mode::{Error as EmitterError, Handle as Emitter, Reply},
};
use std::future::Future;

async fn within<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(25), future)
        .await
        .unwrap()
}
fn config(lab: &Hc, persist: bool, offline: bool) -> (Configuration, application::Options) {
    let (configuration, mut options) = application_inputs(lab, persist);
    let mut raw = configuration.user_map().clone();
    raw["system"] = if offline {
        json!({"dev_mode":true,"offline_mode":true})
    } else {
        json!({"dev_mode":true})
    };
    // This isolates emitter behavior from independently automatic HC mining.
    // The nonzero case starts the real HC producer explicitly below.
    raw["mining"] = json!({"autostart":false});
    raw["dev_mode"] = json!({
        "keyblock_interval":0,"microblock_interval":0,"auto_emit_microblocks":false
    });
    options.preparation.hyperchain.micro_cycle_ms = Some(1);
    (Configuration::from_value(raw).unwrap(), options)
}
fn height(db: &ae_storage::Database) -> u64 {
    let view = db.view().unwrap();
    view.require_header(view.status().tip.unwrap())
        .unwrap()
        .common()
        .height
}
async fn settled(
    h: &node::Handle,
    emitter: &Emitter,
    condition: impl Fn(&ae_node::dev_mode::Status) -> bool,
) {
    within(async {
        loop {
            let status = emitter.status();
            if condition(&status) {
                break;
            }
            assert!(status.failure.is_none(), "{status:?}; {:?}", h.status());
            while h.try_output().is_some() {}
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await;
}
async fn unsupported_join(running: application::Running, h: &node::Handle, emitter: &Emitter) {
    settled(h, emitter, |s| s.failure.is_some()).await;
    assert_eq!(
        emitter.status().failure,
        Some(EmitterError::UnsupportedConsensus)
    );
    let error = within(running.shutdown())
        .await
        .err()
        .expect("unsupported emitter exit");
    assert_eq!(error.phase, "joined shutdown");
    assert!(error.detail().contains("UnsupportedConsensus"), "{error:?}");
    let status = emitter.status();
    assert!(
        status.joined && !status.running && !status.joining,
        "{status:?}"
    );
    assert_eq!(status.outstanding_controls, 0);
    assert_eq!(
        (status.admitted_commands, status.completed_commands),
        (0, 0)
    );
    assert!(!status.command_in_flight);
    let hc = h.hyperchain().unwrap().status();
    assert!(hc.joined && !hc.running, "{hc:?}");
    assert!(hc.workers.as_ref().unwrap().joined);
    assert!(hc.connections.as_ref().is_none_or(|c| c.joined));
    assert!(emitter.settings().is_err());
}

#[tokio::test]
async fn development_hyperchain_genesis_reports_unsupported_and_joins() {
    let parent = Parent::start();
    for persist in [false, true] {
        let lab = Hc::new(8, json!({"dev_mode":true}), &parent);
        let (configuration, options) = config(&lab, persist, false);
        let prepared = application::Prepared::load(
            &configuration,
            Arc::new(lab.temp.context()),
            &lab.profile,
            options,
        )
        .unwrap();
        let db = prepared.storage().database().clone();
        assert_eq!(height(&db), 0);
        let before = db.view().unwrap().status();
        let running = prepared.launch().unwrap();
        let h = running.handle();
        let emitter = h.development_emitter().unwrap();
        unsupported_join(running, &h, &emitter).await;
        // The actual height read and subscriptions precede the unsupported
        // bootstrap dispatch. No false success or fabricated HC block appears.
        assert!(emitter.status().initialized);
        assert_eq!(db.view().unwrap().status(), before);
        assert_eq!(height(&db), 0);
        assert!(ae_storage::snapshots::Owner::current(&db).is_err());
    }
}

#[tokio::test]
async fn development_hyperchain_nonzero_top_keeps_idle_controls_until_actual_emission() {
    let parent = Parent::start();
    for persist in [false, true] {
        let lab = Hc::new(8, json!({"dev_mode":true}), &parent);
        let (offline, options) = config(&lab, persist, true);
        let prepared = application::Prepared::load(
            &offline,
            Arc::new(lab.temp.context()),
            &lab.profile,
            options,
        )
        .unwrap();
        let storage = prepared.storage().clone();
        let db = storage.database().clone();
        let mut running = prepared.launch().unwrap();
        let servers = within(running.start_http()).await.unwrap();
        let h = running.handle();
        assert!(h.development_emitter().is_none());
        assert_eq!(height(&db), 0);
        h.set_producing(true).unwrap();
        within(async {
            loop {
                assert!(h.status().failure.is_none(), "{:?}", h.status());
                while h.try_output().is_some() {}
                if height(&db) > 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await;
        h.set_producing(false).unwrap();
        within(async {
            loop {
                let status = h.hyperchain().unwrap().status().producer.unwrap();
                assert!(h.status().failure.is_none(), "{:?}", h.status());
                while h.try_output().is_some() {}
                if !status.producing && !status.stopping {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await;
        let exit = within(running.shutdown()).await.unwrap();
        assert!(exit.status().joined && exit.status().failure.is_none());
        assert!(servers.iter().all(|server| server.status().joined));
        drop(exit);
        assert!(ae_storage::snapshots::Owner::current(&db).is_err());
        let before = db.view().unwrap().status();
        assert!(height(&db) > 0);
        let view = db.view().unwrap();
        let first_key = view.canonical_key(1).unwrap().unwrap();
        assert_eq!(view.require_header(first_key).unwrap().common().height, 1);
        assert!(matches!(
            view.require_block(first_key).unwrap(),
            ae_chain::block::Block::Key(_)
        ));
        drop(view);
        // Rebind the actual produced repository, including in-memory mode. No
        // direct state/header writes or synthetic import bypass is involved.
        let (development, options) = config(&lab, persist, false);
        let plan = Plan::load(
            &development,
            Arc::new(lab.temp.context()),
            &lab.profile,
            options,
        )
        .unwrap();
        let prepared = plan.bind(&storage).unwrap().activate().unwrap();
        let mut running = prepared.launch().unwrap();
        let servers = within(running.start_http()).await.unwrap();
        let h = running.handle();
        let emitter = h.development_emitter().unwrap();
        settled(&h, &emitter, |s| s.initialized).await;
        assert!(h.status().ready, "{:?}", h.status());
        let Reply::Settings(settings) = within(emitter.settings().unwrap().wait()).await.unwrap()
        else {
            panic!("actual settings reply")
        };
        assert_eq!(settings, Default::default());
        for ticket in [
            emitter.set_keyblock_interval(0).unwrap(),
            emitter.set_microblock_interval(0).unwrap(),
            emitter.auto_emit_microblocks(false).unwrap(),
        ] {
            assert!(matches!(
                within(ticket.wait()).await.unwrap(),
                Reply::Applied
            ));
        }
        // Native false->true on an empty real pool performs no consensus call.
        assert!(matches!(
            within(emitter.auto_emit_microblocks(true).unwrap().wait())
                .await
                .unwrap(),
            Reply::Applied
        ));
        assert!(matches!(
            within(emitter.auto_emit_microblocks(false).unwrap().wait())
                .await
                .unwrap(),
            Reply::Applied
        ));
        let status = emitter.status();
        assert_eq!(status.pool_peeks, 1);
        assert_eq!(status.admitted_commands, 0);
        assert_eq!(status.bootstrap_commands, 0);
        assert_eq!(status.key_deadline, None);
        assert_eq!(status.micro_deadline, None);
        assert_eq!(db.view().unwrap().status(), before);
        assert!(h.status().ready && status.failure.is_none());
        let reply = within(emitter.emit_keyblocks(1).unwrap().wait()).await;
        assert!(
            matches!(reply, Err(EmitterError::UnsupportedConsensus)),
            "{reply:?}"
        );
        unsupported_join(running, &h, &emitter).await;
        assert!(servers.iter().all(|server| server.status().joined));
        assert_eq!(db.view().unwrap().status(), before);
        assert!(ae_storage::snapshots::Owner::current(&db).is_err());
    }
}
