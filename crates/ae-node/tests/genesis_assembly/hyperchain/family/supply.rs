use super::*;
use ae_node::http;
use num_bigint::BigUint;

async fn read(server: &http::Handle, path: &str) -> Value {
    let (code, body) = super::http_hyperchain::get(server, path).await;
    assert_eq!(code, 200, "{}", String::from_utf8_lossy(&body));
    serde_json::from_slice(&body).unwrap()
}
fn check_total(value: &Value) {
    let values = value.as_object().unwrap();
    assert_eq!(values.len(), 10);
    let mut total = BigUint::from(0u8);
    for (key, value) in values {
        if key != "total" {
            total += value.to_string().parse::<BigUint>().unwrap();
        }
    }
    assert_eq!(values["total"].to_string(), total.to_string());
}
#[tokio::test]
async fn token_supply_http_hyperchain_uses_live_state_and_fixed_rewards_in_both_stores() {
    let parent = Parent::start();
    for persist in [false, true] {
        let mut lab = Hc::new(8, json!({"dev_mode":true}), &parent);
        let mut value = lab.config.user_map().clone();
        value["chain"]["persist"] = json!(persist);
        value["http"] = json!({"internal":{"debug_endpoints":true}});
        lab.config = Configuration::from_value(value).unwrap();
        let p = prepare(&lab, Default::default());
        let db = p.configured().chain().database().clone();
        let coinbase = p
            .hyperchain()
            .unwrap()
            .execution()
            .rules
            .fixed_coinbase
            .clone();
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
                groups: ["debug".into()].into(),
                ..Default::default()
            })
            .await
            .unwrap();
        let genesis = read(&server, "/v3/debug/token-supply/height/0").await;
        check_total(&genesis);
        assert_eq!(genesis["pending_rewards"], 0);
        assert_eq!(
            read(&server, "/v2/debug/token-supply/height/0").await,
            genesis
        );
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
        let (before, fees) = {
            let view = db.view().unwrap();
            let key = view.canonical_key(1).unwrap().unwrap();
            (view.status(), view.require_record(key).unwrap().fees)
        };
        let body = read(&server, "/v3/debug/token-supply/height/1").await;
        check_total(&body);
        assert_eq!(
            body["pending_rewards"].to_string(),
            BigUint::from_bytes_be(fees.add(&coinbase).as_bytes()).to_string()
        );
        assert_eq!(
            read(
                &server,
                "/v2/debug/token-supply/height/1?int-as-string=true"
            )
            .await,
            body
        );
        let strings = read(
            &server,
            "/v3/debug/token-supply/height/1?int-as-string=true",
        )
        .await;
        for (key, value) in body.as_object().unwrap() {
            assert_eq!(strings[key], json!(value.to_string()));
        }
        assert_eq!(db.view().unwrap().status(), before);
        tokio::time::timeout(Duration::from_secs(20), running.shutdown())
            .await
            .unwrap()
            .unwrap();
    }
}
