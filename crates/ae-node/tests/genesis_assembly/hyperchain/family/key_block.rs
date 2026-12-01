use super::*;
use ae_codec::headers::Header;
use ae_node::http;
#[path = "../../../common/key_block_http.rs"]
mod wire;

#[tokio::test]
async fn key_block_http_hyperchain_duplicate_and_seal_errors_use_active_owner_in_both_stores() {
    let parent = Parent::start();
    for persist in [false, true] {
        let mut lab = Hc::new(8, json!({"dev_mode":true}), &parent);
        let mut value = lab.config.user_map().clone();
        value["chain"]["persist"] = json!(persist);
        lab.config = Configuration::from_value(value).unwrap();
        let p = prepare(&lab, Default::default());
        let db = p.configured().chain().database().clone();
        let clock = Clock::new();
        let tick = clock.clone();
        let s = settings(&lab, &p, Arc::new(move |_| Ok(clock.clone())));
        let mut running = p.launch(s, || Ok(Default::default())).unwrap();
        let mut h = running.handle();
        ready(&mut h).await;
        let server = running
            .listen_http(http::Config {
                listen: ([127, 0, 0, 1], 0).into(),
                target: http::Target::Internal,
                groups: ["chain".into()].into(),
                ..Default::default()
            })
            .await
            .unwrap();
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
        let view = db.view().unwrap();
        let before = view.status();
        let Header::Key(key) = view
            .require_header(view.canonical_key(1).unwrap().unwrap())
            .unwrap()
        else {
            panic!()
        };
        drop(view);
        let valid = wire::body(&key);
        for version in ["v2", "v3"] {
            assert_eq!(
                wire::post(
                    server.status().address,
                    &format!("/{version}/key-blocks?int-as-string=bad&ignored=%zz"),
                    &valid
                )
                .await,
                (200, json!({}))
            );
        }
        for (field, value, code) in [
            ("pow", json!(vec![0; 42]), 500),
            ("pow", json!(vec![1; 42]), 400),
            ("height", json!("1"), 500),
            ("nonce", json!("1"), 500),
            ("version", json!("8"), 400),
            ("time", json!("1"), 500),
        ] {
            let mut bad = valid.clone();
            bad[field] = value;
            assert_eq!(
                wire::post(server.status().address, "/v3/key-blocks", &bad).await,
                (
                    code,
                    json!({"reason":if code==500 {"Internal server error"}else{"Block rejected"}})
                ),
                "{field}"
            );
        }
        assert_eq!(db.view().unwrap().status(), before);
        let old = h.importer().unwrap();
        tokio::time::timeout(Duration::from_secs(20), running.shutdown())
            .await
            .unwrap()
            .unwrap();
        assert!(old.key_block_rules(1).is_err());
    }
}
