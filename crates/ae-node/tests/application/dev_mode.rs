use super::staging::{stage, stop};
use super::*;
use ae_node::{
    configuration::dev_mode::PATRON,
    dev_mode::{self as emitter, PublicationState},
};
async fn until(h: &ae_node::runtime::Handle, mut condition: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(15), async {
        while !condition() {
            while h.try_output().is_some() {}
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
}
fn height(r: &ae_node::application::Running) -> u64 {
    let v = r.storage().database().view().unwrap();
    v.require_header(v.status().tip.unwrap())
        .unwrap()
        .common()
        .height
}
#[tokio::test]
async fn full_development_application_exposes_the_suggested_public_beneficiary_and_initial_key() {
    let lab = Lab::new("on_demand", false);
    let mut value = lab.config();
    value["mining"]
        .as_object_mut()
        .unwrap()
        .remove("beneficiary");
    lab.write("node.json", &value);
    let plan = stage(&lab).unwrap();
    let public = json!(ae_codec::api::encode(
        ae_codec::api::ApiType::AccountPubkey,
        &PATRON.0
    ));
    assert_eq!(
        plan.configuration()
            .resolved()
            .get(&["mining", "beneficiary"])
            .unwrap(),
        Some(&public)
    );
    let mut running = plan.open().unwrap().launch().unwrap();
    running.start_http().await.unwrap();
    let h = running.handle();
    let e = h.development_emitter().unwrap();
    until(&h, || e.status().completed_commands == 1).await;
    assert_eq!(
        running
            .storage()
            .configuration()
            .snapshot()
            .unwrap()
            .configuration
            .get(&["mining", "beneficiary"]),
        Some(&public)
    );
    assert_eq!(height(&running), 1);
    let v = running.storage().database().view().unwrap();
    let ae_chain::block::Block::Key(key) = v.require_block(v.status().tip.unwrap()).unwrap() else {
        panic!("initial key")
    };
    assert_eq!(key.beneficiary, PATRON.0);
    drop(v);
    assert_eq!(e.status().settings, emitter::Settings::default());
    assert_eq!(e.status().bootstrap_commands, 1);
    stop(running).await;
    assert!(e.status().joined);
}
#[tokio::test]
async fn development_reload_bootstrap_waits_for_commit_and_failed_candidate_emits_nothing() {
    for failed in [false, true] {
        let lab = Lab::new("on_demand", false);
        let mut value = lab.config();
        value["system"]["dev_mode"] = json!(false);
        value["system"]["offline_mode"] = json!(true);
        value["mining"]["strictly_follow_top"] = json!(true);
        lab.write("node.json", &value);
        let original = stage(&lab).unwrap();
        let mut old = original.clone().open().unwrap().launch().unwrap();
        old.start_http().await.unwrap();
        assert!(old.handle().development_emitter().is_none());
        assert_eq!(height(&old), 0);
        let storage = old.storage().clone();
        let mut transition = storage.configuration().begin_transition().unwrap();
        value["system"]["dev_mode"] = json!(true);
        value["system"]["offline_mode"] = json!(false);
        let occupied = failed.then(|| TcpListener::bind("0.0.0.0:0").unwrap());
        if let Some(socket) = &occupied {
            value["http"]["external"]["listen_address"] = json!("0.0.0.0");
            value["http"]["external"]["port"] = json!(socket.local_addr().unwrap().port());
        }
        lab.write("node.json", &value);
        let candidate = stage(&lab).unwrap();
        let bound = candidate
            .clone()
            .bind_reload(&storage, &transition)
            .unwrap();
        stop(old).await;
        let mut current = bound.activate().unwrap().launch().unwrap();
        let h = current.handle();
        let e = h.development_emitter().unwrap();
        until(&h, || e.status().initialized).await;
        assert_eq!(e.status().publication, PublicationState::Pending);
        assert!(matches!(
            e.emit_keyblocks(1),
            Err(emitter::Error::Unavailable)
        ));
        assert_eq!(e.status().admitted_commands, 0);
        assert_eq!(height(&current), 0);
        if failed {
            assert!(current.start_http().await.is_err());
            assert_eq!(e.status().admitted_commands, 0);
            assert_eq!(height(&current), 0);
            stop(current).await;
            drop(transition);
            assert!(e.status().joined);
        } else {
            current.start_http().await.unwrap();
            assert!(h.status().ready);
            current
                .apply_reload(&original, &candidate, &mut transition)
                .await
                .unwrap();
            assert_eq!(e.status().publication, PublicationState::Ready);
            assert_eq!(e.status().admitted_commands, 0);
            assert_eq!(height(&current), 0);
            transition.commit().unwrap();
            until(&h, || e.status().completed_commands == 1).await;
            assert_eq!(height(&current), 1);
            assert_eq!(e.status().bootstrap_commands, 1);
            stop(current).await;
            assert!(e.status().joined);
        }
    }
}
