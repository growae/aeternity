use super::*;

#[test]
fn infinity_is_a_typed_socket_wait_and_preserves_other_consumer_domains() {
    let input = InputFile::new();
    for term in ["infinity", "{'$value',\"$env(unbounded)\"}"] {
        let ctx = input.context(&format!("[{{aecore,[{{unbounded,infinity}},{{sync_connect_timeout,{term}}},{{sync_noise_hs_timeout,{term}}},{{sync_first_ping_timeout,infinity}},{{sync_close_timeout,infinity}},{{log_peer_connection_count_interval,infinity}},{{gossiped_peers_count,infinity}},{{sync_ping_connected_peer_percentage,infinity}}]}}]."));
        let p = policy(&ctx, json!({}));
        for which in [Timeout::Connect, Timeout::Handshake] {
            assert_eq!(p.wait(which), Ok(Wait::Infinity));
            assert_eq!(p.timeout(which), Err(ReadError::Value));
        }
        for which in [Timeout::FirstPing, Timeout::Close, Timeout::PeerCount] {
            assert_eq!(p.wait(which), Err(ReadError::Value));
            assert_eq!(p.timeout(which), Err(ReadError::Value));
        }
        assert_eq!(p.share(), Err(ReadError::Value));
        assert_eq!(p.percent(), Err(ReadError::Value));
    }
    for term in ["<<\"infinity\">>", "\"infinity\"", "1.0", "undefined"] {
        let ctx = input.context(&format!(
            "[{{aecore,[{{sync_connect_timeout,{term}}},{{sync_noise_hs_timeout,{term}}}]}}]."
        ));
        for which in [Timeout::Connect, Timeout::Handshake] {
            assert_eq!(policy(&ctx, json!({})).wait(which), Err(ReadError::Value));
        }
        let config = Configuration::from_value(json!({})).unwrap();
        assert!(Network::resolve(&config.resolve(&ctx).unwrap()).is_err());
    }
    let mut ctx = input
        .context("[{aecore,[{sync_connect_timeout,infinity},{sync_noise_hs_timeout,infinity}]}].");
    let config = Configuration::from_value(json!({})).unwrap();
    let eager = Network::resolve(&config.resolve(&ctx).unwrap()).unwrap();
    assert_eq!(
        (
            eager.transport().connect_timeout,
            eager.transport().noise_handshake_timeout
        ),
        (Wait::Infinity, Wait::Infinity)
    );
    ctx.set("aecore".into(), "sync_connect_timeout".into(), json!(17))
        .unwrap();
    assert_eq!(
        policy(&ctx, json!({})).wait(Timeout::Connect),
        Ok(Duration::from_millis(17).into())
    );
    assert_eq!(
        policy(&ctx, json!({"sync":{"connect_timeout":23}})).wait(Timeout::Connect),
        Ok(Duration::from_millis(23).into())
    );
    ctx.set(
        "aecore".into(),
        "sync_connect_timeout".into(),
        json!("infinity"),
    )
    .unwrap();
    assert_eq!(
        policy(&ctx, json!({})).wait(Timeout::Connect),
        Err(ReadError::Value)
    );
    assert!(Configuration::from_value(json!({"sync":{"connect_timeout":"infinity"}})).is_err());
    let bad = input.context("[{aecore,[{loop,{'$value',\"$env(loop)\"}},{sync_connect_timeout,{'$value',\"$env(loop)\"}},{sync_noise_hs_timeout,infinity}]}].");
    assert_eq!(
        policy(&bad, json!({})).wait(Timeout::Connect),
        Err(ReadError::Expansion)
    );
    assert!(matches!(
        Network::resolve(&config.resolve(&bad).unwrap()),
        Err(Error::Resolution(_))
    ));
}

#[test]
fn infinity_input_identity_and_reflection_keep_exact_atom_custody() {
    let input = InputFile::new();
    let a = input.context("[{aecore,[{sync_connect_timeout,infinity},{sync_noise_hs_timeout,infinity},{unrelated,1}]}].");
    let same = input.context("[{aecore,[{sync_connect_timeout,infinity},{sync_noise_hs_timeout,infinity},{unrelated,2}]}].");
    let finite = input.context("[{aecore,[{sync_connect_timeout,7},{sync_noise_hs_timeout,8}]}].");
    let p = policy(&a, json!({}));
    let s = policy(&same, json!({}));
    assert_eq!(p, s);
    let current = policy(&a, json!({"sync":{"connect_timeout":11}}));
    assert_eq!(Policy::file_changes(&p, &s, &current), current);
    let config = Configuration::from_value(json!({})).unwrap();
    assert_eq!(
        p.reflect(config.clone(), &same).unwrap().user_map(),
        config.user_map()
    );
    assert!(p.reflect(config.clone(), &finite).is_err());
    assert_eq!(p.wait(Timeout::Connect), Ok(Wait::Infinity));
    let reflected = policy(&finite, json!({})).reflect(config, &a).unwrap();
    assert_eq!(reflected.get(&["sync", "connect_timeout"]), Some(&json!(7)));
    assert_eq!(
        reflected.get(&["sync", "noise_hs_timeout"]),
        Some(&json!(8))
    );
}
