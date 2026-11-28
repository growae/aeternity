use super::*;
use ae_sync::chain::pow::producer::{self, control};

async fn settled(h: &root::Handle) -> group::Generation<ae_vm_fate::maps::order::Otp26> {
    within(async {
        loop {
            while h.try_output().is_some() {}
            assert!(h.status().failure.is_none(), "{:?}", h.status());
            if let Some(g) = h.production().and_then(|p| p.current()) {
                let s = g.producer.status();
                if s.activated
                    && s.controls_pending == 0
                    && s.request_revision == s.applied_revision
                    && !s.promotion_pending
                    && !s.generator_pending
                {
                    return g;
                }
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
}
async fn result(h: &root::Handle, ticket: &control::Ticket) -> Arc<control::Completion> {
    within(async {
        loop {
            while h.try_output().is_some() {}
            assert!(h.status().failure.is_none(), "{:?}", h.status());
            if let Some(done) = ticket.try_result().unwrap() {
                return done;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
}

#[tokio::test]
async fn cuckoo_root_missing_beneficiary_and_empty_miners_match_native_controls() {
    let native: Value = serde_json::from_str(include_str!(
        "../../../ae-sync/tests/fixtures/erlang_conductor_controls.json"
    ))
    .unwrap();
    for beneficiary in [false, true] {
        let lab = Lab::new();
        let mut p = lab.public();
        let mut cfg = if beneficiary {
            root_config_with_beneficiary(&lab)
        } else {
            root_config(&lab)
        };
        if !beneficiary {
            cfg.production.producer.enabled = true;
            let failure = match root::launch(
                p,
                cfg.clone(),
                Arc::new(group::SystemClocks::default()),
                || Ok(Default::default()),
            ) {
                Err(e) => e,
                Ok(_) => panic!("missing beneficiary accepted"),
            };
            assert_eq!(failure.error, root::Error::BeneficiaryNotConfigured);
            p = failure.prepared;
            cfg.production.producer.enabled = false;
        }
        let snapshots = p.snapshots().clone();
        let db = p.configured().chain().database().clone();
        let running = root::launch(p, cfg, Arc::new(group::SystemClocks::default()), || {
            Ok(Default::default())
        })
        .unwrap();
        let h = running.handle();
        root_ready(&h, 1).await;
        let g = settled(&h).await;
        if !beneficiary {
            assert_eq!(
                h.set_enabled(true),
                Err(root::Error::BeneficiaryNotConfigured)
            );
            assert!(!g.producer.status().requested_enabled);
        }
        let rows = native["sequences"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["beneficiary"] == beneficiary)
            .unwrap();
        let commands = [
            control::Command::Stop,
            control::Command::Stop,
            control::Command::Start(control::Options {
                strictly_follow_top: Some(true),
            }),
            control::Command::Start(control::Options {
                strictly_follow_top: Some(false),
            }),
            control::Command::Stop,
            control::Command::Start(Default::default()),
        ];
        for (command, row) in commands.into_iter().zip(rows["steps"].as_array().unwrap()) {
            let ticket = h.control(command).unwrap();
            let done = result(&h, &ticket).await;
            let s = g.producer.status();
            assert_eq!(s.enabled, row["state"]["producing"] == "running");
            assert_eq!(s.leader, row["state"]["leader"].as_bool().unwrap());
            assert_eq!(
                s.options.strictly_follow_top,
                row["state"]["options"]
                    .get("strictly_follow_top")
                    .and_then(Value::as_bool)
            );
            if row["reply"] == "ok" {
                assert_eq!(done.result.as_ref().unwrap().enabled, s.enabled);
            } else {
                assert_eq!(done.result, Err(producer::Error::BeneficiaryNotConfigured));
            }
        }
        assert!(db.view().unwrap().canonical_key(1).unwrap().is_none());
        let exit = running.shutdown().await.unwrap();
        assert_root_joined(&exit);
        assert!(exit.status.failure.is_none(), "{:?}", exit.status);
        drop(g);
        assert_eq!(snapshots.live_snapshots(), 0);
    }
}

#[tokio::test]
async fn cuckoo_root_keeps_recovery_intent_and_explicit_stop_through_dependency_rebinding() {
    let lab = Lab::new();
    let mut cfg = root_config(&lab);
    cfg.production.producer.resume_current = true;
    let running = root::launch(
        lab.public(),
        cfg,
        Arc::new(group::SystemClocks::default()),
        || Ok(Default::default()),
    )
    .unwrap();
    let h = running.handle();
    root_ready(&h, 1).await;
    for starts in 1..=3 {
        let g = settled(&h).await;
        assert!(!g.producer.status().enabled);
        assert_eq!(g.producer.status().resume_current, starts < 3);
        assert_eq!(
            h.production().unwrap().status().requested_resume_current,
            starts < 3
        );
        if starts == 2 {
            let stop = h.control(control::Command::Stop).unwrap();
            assert!(result(&h, &stop).await.result.as_ref().unwrap().stop_mining);
            assert!(!g.producer.status().resume_current);
        }
        if starts < 3 {
            within(
                h.workers()
                    .unwrap()
                    .restart(workers::Child::Keys, starts)
                    .unwrap()
                    .wait(),
            )
            .await
            .unwrap();
            within(async {
                loop {
                    while h.try_output().is_some() {}
                    assert!(h.status().failure.is_none(), "{:?}", h.status());
                    if h.status().ready && h.status().production_starts == starts + 1 {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(2)).await;
                }
            })
            .await;
        }
    }
    let exit = running.shutdown().await.unwrap();
    assert_root_joined(&exit);
    assert!(exit.status.failure.is_none(), "{:?}", exit.status);
}
