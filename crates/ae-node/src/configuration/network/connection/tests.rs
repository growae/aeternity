use super::*;

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../../../ae-p2p/tests/fixtures/erlang_connection_policy.json"
    ))
    .unwrap()
}
fn context() -> resolution::Context {
    resolution::Context::new(resolution::Directories {
        home: "release".into(),
        data: "data".into(),
        log: "log".into(),
    })
    .unwrap()
}

#[test]
fn native_connection_getters_follow_all_user_application_and_patch_steps() {
    let fixture = fixture();
    let mut context = context();
    let mut config = crate::configuration::Configuration::from_value(json!({})).unwrap();
    let rows = fixture["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 21);
    for row in rows {
        match row["op"].as_str().unwrap() {
            "config" => {
                config =
                    crate::configuration::Configuration::from_value(row["value"].clone()).unwrap()
            }
            "env" => context
                .set(
                    "aecore".into(),
                    row["key"].as_str().unwrap().into(),
                    row["value"].clone(),
                )
                .unwrap(),
            "patch" => {
                config = config
                    .update(
                        crate::configuration::Configuration::from_value(row["value"].clone())
                            .unwrap(),
                        false,
                    )
                    .unwrap()
                    .into_configuration()
            }
            "ping" => (),
            other => panic!("{other}"),
        }
        let policy = Policy::resolve(&config.resolve(&context).unwrap()).unwrap();
        assert_eq!(
            json!({
                "connect":policy.timeout(Timeout::Connect).unwrap().as_millis(),
                "handshake":policy.timeout(Timeout::Handshake).unwrap().as_millis(),
                "first_ping":policy.timeout(Timeout::FirstPing).unwrap().as_millis(),
                "close":policy.timeout(Timeout::Close).unwrap().as_millis(),
                "share":policy.share().unwrap().to_u64().unwrap(),
                "percent":policy.percent().unwrap(),
            }),
            row["settings"]
        );
    }
}

#[test]
fn native_close_and_noise_timer_domains_are_deferred_until_the_selected_read() {
    let fixture = fixture();
    let config = crate::configuration::Configuration::from_value(json!({})).unwrap();
    for (key, which, rows) in [
        ("sync_close_timeout", Timeout::Close, "close"),
        (
            "sync_noise_hs_timeout",
            Timeout::Handshake,
            "noise_timeouts",
        ),
    ] {
        for row in fixture[rows].as_array().unwrap() {
            let mut context = context();
            context
                .set(
                    "aecore".into(),
                    key.into(),
                    serde_json::from_str(row["value"].as_str().unwrap()).unwrap(),
                )
                .unwrap();
            let resolved = config.resolve(&context).unwrap();
            // Invalid unused operational terms do not reject configured startup.
            Network::resolve_live(&resolved).unwrap();
            let policy = Policy::resolve(&resolved).unwrap();
            assert_eq!(
                policy.timeout(which).is_err(),
                row["result"].is_object(),
                "{row}"
            );
            assert_eq!(policy.share().unwrap(), 32.into());
            assert_eq!(policy.percent().unwrap(), 10);
        }
    }
    let mut context = context();
    context
        .set(
            "aecore".into(),
            "gossiped_peers_count".into(),
            serde_json::from_str("1208925819614629174706176").unwrap(),
        )
        .unwrap();
    context
        .set(
            "aecore".into(),
            "sync_ping_connected_peer_percentage".into(),
            json!(-1),
        )
        .unwrap();
    let policy = Policy::resolve(&config.resolve(&context).unwrap()).unwrap();
    assert_eq!(
        policy.share().unwrap(),
        Unsigned::from_decimal("1208925819614629174706176").unwrap()
    );
    assert_eq!(policy.percent(), Err(ReadError::Value));
    assert_eq!(policy.timeout(Timeout::Connect), Ok(Duration::from_secs(1)));
}
