use super::*;
use ae_chain::repository::Read;
use ae_node::http;
use ae_vm_fate::value::ObjectPayload;

async fn query(server: &http::Handle, path: &str) -> (u16, Value) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let (code, body) = super::http_hyperchain::get(server, path).await;
            let body: Value = serde_json::from_slice(&body).unwrap();
            // Sampling the same injected clock is bounded to one concurrent
            // caller. Retry only documented contention with the live driver.
            if code == 503 && body == json!({"reason":"Temporary overload"}) {
                tokio::time::sleep(Duration::from_millis(1)).await;
                continue;
            }
            return (code, body);
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn beneficiary_http_uses_hyperchain_clock_and_existing_cache_in_both_stores() {
    let parent = Parent::start();
    for persist in [false, true] {
        let mut lab = Hc::new(8, json!({"dev_mode":true}), &parent);
        let mut value = lab.config.user_map().clone();
        value["chain"]["persist"] = json!(persist);
        value["http"] = json!({"internal":{"debug_endpoints":true}});
        lab.config = Configuration::from_value(value).unwrap();
        let p = prepare(&lab, Default::default());
        let db = p.configured().chain().database().clone();
        let clock = Clock::new();
        let tick = clock.clone();
        let s = settings(&lab, &p, Arc::new(move |_| Ok(clock.clone())));
        let mut running = p.launch(s, || Ok(Default::default())).unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        let retained = h.hyperchain().unwrap().beneficiary().unwrap();
        let server = running
            .listen_http(http::Config {
                listen: ([127, 0, 0, 1], 0).into(),
                target: http::Target::Internal,
                groups: ["debug".into()].into(),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(
            query(&server, "/v3/debug/accounts/beneficiary").await,
            (500, json!({"reason":"Internal server error"}))
        );
        // Genesis has no previous block. Only actual production may install
        // a schedule and first key; the query cannot repair either absence.
        h.set_producing(true).unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if h.importer()
                    .unwrap()
                    .current()
                    .unwrap()
                    .wait()
                    .await
                    .unwrap()
                    .height
                    >= 1
                {
                    break;
                }
                tick.tick(&h.hyperchain().unwrap());
                while h.try_output().is_some() {}
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .unwrap();
        h.set_producing(false).unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let status = h.hyperchain().unwrap().status().producer.unwrap();
                if !status.producing && !status.stopping {
                    break;
                }
                while h.try_output().is_some() {}
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .unwrap();
        let (t0, schedule, initial) = {
            let view = db.view().unwrap();
            let header = view
                .require_header(view.canonical_key(1).unwrap().unwrap())
                .unwrap();
            let ae_codec::headers::Header::Key(header) = header else {
                unreachable!()
            };
            (
                header.time,
                view.hyperchain_checkpoint()
                    .unwrap()
                    .state
                    .leaders
                    .schedule()
                    .clone(),
                view.source().prefix(&[], 100_000).unwrap(),
            )
        };
        for (now, slot) in [(t0, 2), (t0 + 4, 3), (t0 + 40_000, 10_002)] {
            tick.0.lock().unwrap().0 = now;
            let expected = match schedule.get(&slot.into()) {
                Some(ObjectPayload::Bytes(bytes)) => (
                    200,
                    json!({"pub_key":api::encode(ApiType::AccountPubkey,bytes)}),
                ),
                None => (404, json!({"reason":"not_in_cache"})),
                _ => panic!("cached leader type"),
            };
            if slot == 2 {
                assert_eq!(expected.0, 200);
            }
            if slot == 10_002 {
                assert_eq!(expected.0, 404);
            }
            for version in ["v2", "v3"] {
                assert_eq!(query(&server,&format!("/{version}/debug/accounts/beneficiary?int-as-string=invalid&ignored=%zz")).await,expected);
            }
            assert_eq!(
                db.view().unwrap().source().prefix(&[], 100_000).unwrap(),
                initial
            );
        }
        let exit = tokio::time::timeout(Duration::from_secs(15), running.shutdown())
            .await
            .unwrap()
            .unwrap();
        assert!(exit.status().joined);
        assert!(retained.0.check().is_err());
        assert!(retained.1.check().is_err());
    }
}
