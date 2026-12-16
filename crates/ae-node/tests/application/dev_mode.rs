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
    // The application reports its own release in a non-signalling key.
    let metadata = ae_sync::peer::info::Metadata::current();
    let version = std::str::from_utf8(&metadata.version).unwrap();
    let core = version.split(['-', '+']).next().unwrap();
    let digits = core.replace('.', "");
    let release = digits.parse::<num_bigint::BigUint>().unwrap();
    let info = release.to_u32_digits().first().copied().unwrap_or_default();
    assert_eq!(key.info, Some(info.to_be_bytes()));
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

// A full file reload stages a new configuration. The prior cache contains
// both explicit and suggested values and must not become the new input.
#[tokio::test]
async fn strict_top_reload_overrides_then_restores_the_development_default() {
    const FIELD: &str = "strictly_follow_top";
    const PATH: [&str; 2] = ["mining", FIELD];

    async fn check_live(running: &ae_node::application::Running, expected: bool) {
        let handle = running.handle();
        let root = handle.pow().unwrap();
        until(&handle, || {
            assert!(root.status().failure.is_none());
            let Some(generation) = root.production().and_then(|p| p.current()) else {
                return false;
            };
            let status = generation.producer.status();
            if !status.activated
                || status.controls_pending != 0
                || status.request_revision != status.applied_revision
                || status.promotion_pending
                || status.generator_pending
            {
                return false;
            }
            assert_eq!(status.requested_options.strictly_follow_top, Some(expected));
            assert_eq!(status.options.strictly_follow_top, Some(expected));
            true
        })
        .await;
        let snapshot = running.storage().configuration().snapshot().unwrap();
        assert!(!snapshot.transitioning);
        assert_eq!(snapshot.configuration.get(&PATH), Some(&json!(expected)));
    }

    let lab = Lab::new("on_demand", false);
    let mut user = lab.config();
    assert!(user["mining"].get(FIELD).is_none());
    let mut plan = stage(&lab).unwrap();
    assert_eq!(
        plan.configuration().resolved().get(&PATH).unwrap(),
        Some(&json!(true))
    );
    let mut running = plan.clone().open().unwrap().launch().unwrap();
    running.start_http().await.unwrap();
    let handle = running.handle();
    let emitter = handle.development_emitter().unwrap();
    until(&handle, || emitter.status().completed_commands == 1).await;
    drop(emitter);
    drop(handle);
    check_live(&running, true).await;
    let storage = running.storage().clone();
    let cache = storage.configuration();

    for (before, expected) in [(true, false), (false, true)] {
        if expected {
            assert_eq!(
                user["mining"].as_object_mut().unwrap().remove(FIELD),
                Some(json!(false))
            );
        } else {
            user["mining"][FIELD] = json!(false);
        }
        lab.write("node.json", &user);
        let mut transition = cache.begin_transition().unwrap();
        let candidate = stage(&lab).unwrap();
        assert_eq!(lab.config(), user);
        assert_eq!(
            candidate.configuration().resolved().get(&PATH).unwrap(),
            Some(&json!(expected))
        );
        assert_eq!(
            plan.configuration().resolved().get(&PATH).unwrap(),
            Some(&json!(before))
        );
        let bound = candidate
            .clone()
            .bind_reload(&storage, &transition)
            .unwrap();
        stop(running).await;
        running = bound.activate().unwrap().launch().unwrap();
        running.start_http().await.unwrap();
        let retained = cache.snapshot().unwrap();
        assert!(retained.transitioning);
        assert_eq!(retained.configuration.get(&PATH), Some(&json!(before)));
        running
            .apply_reload(&plan, &candidate, &mut transition)
            .await
            .unwrap();
        transition.commit().unwrap();
        let published = cache.snapshot().unwrap();
        assert_eq!(published.revision, retained.revision + 1);
        assert_eq!(published.configuration.get(&PATH), Some(&json!(expected)));
        check_live(&running, expected).await;
        plan = candidate;
    }
    stop(running).await;
}
