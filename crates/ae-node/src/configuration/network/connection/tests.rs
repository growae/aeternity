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

fn maintenance_value(input: &Value) -> Value {
    let value = input["value"].as_str().unwrap();
    match input["kind"].as_str().unwrap() {
        "integer" | "float" => serde_json::from_str(value).unwrap(),
        _ => match value {
            "false" => json!(false),
            "[]" => json!([]),
            "#{}" => json!({}),
            "<<\"5\">>" => json!("5"),
            _ => json!(value),
        },
    }
}

#[test]
fn native_peer_count_timer_terms_and_precedence_are_consumed_lazily() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../../ae-p2p/tests/fixtures/erlang_peer_maintenance.json"
    ))
    .unwrap();
    let rows = fixture["logging"].as_array().unwrap();
    assert_eq!(rows.len(), 32);
    for row in rows {
        let mut context = context();
        let mut application = maintenance_value(&row["input"]);
        let mut user = row["user"].clone();
        match row["before_patch"].as_str().unwrap() {
            "env_zero" => application = json!(0),
            "user_zero" => user = json!({"sync":{"log_peer_connection_count_interval":0}}),
            "none" => (),
            other => panic!("{other}"),
        }
        context
            .set(
                "aecore".into(),
                "log_peer_connection_count_interval".into(),
                application.clone(),
            )
            .unwrap();
        let config = crate::configuration::Configuration::from_value(user.clone()).unwrap();
        let resolved = config.resolve(&context).unwrap();
        Network::resolve_live(&resolved).unwrap();
        let result = Policy::resolve(&resolved)
            .unwrap()
            .timeout(Timeout::PeerCount);
        assert_eq!(result.is_err(), row["result"].is_object(), "{row}");
        if let Ok(duration) = result {
            let expected = user
                .pointer("/sync/log_peer_connection_count_interval")
                .unwrap_or(&application);
            assert_eq!(duration.as_millis(), u128::from(expected.as_u64().unwrap()));
            assert_eq!(
                duration <= Duration::from_millis(1),
                row["fired"].as_bool().unwrap()
            );
        }
    }
}

#[test]
fn raw_unblock_application_values_keep_signed_wide_float_and_deferred_invalid_terms() {
    use ae_p2p::registry::unblock::Interval;
    let config = crate::configuration::Configuration::from_value(json!({})).unwrap();
    for text in [
        "0",
        "-1",
        "18446744073709551616",
        "-1208925819614629174706176",
        "0.0",
        "-0.5",
        "1.0e308",
        "false",
        "[]",
        "{}",
        "\"$env(INTERVAL)\"",
    ] {
        let mut context = context();
        let value: Value = serde_json::from_str(text).unwrap();
        context
            .set(
                "aecore".into(),
                "peer_unblock_interval".into(),
                value.clone(),
            )
            .unwrap();
        let network = Network::resolve_live(&config.resolve(&context).unwrap()).unwrap();
        let expected = if let Ok(integer) = text.parse::<num_bigint::BigInt>() {
            Interval::from(integer)
        } else if let Some(float) = value.as_f64() {
            Interval::float(float).unwrap()
        } else {
            Interval::non_numeric()
        };
        assert_eq!(network.peers.unblock_interval, expected, "{text}");
    }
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

#[path = "tests/operator.rs"]
mod operator;
