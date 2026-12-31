use super::*;
use ae_node::configuration::{application_input::Snapshot, resolution};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};

struct Input(PathBuf);
impl Input {
    fn new(text: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "ae-pool-input-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        let result = Self(path);
        result.write(text);
        result
    }
    fn write(&self, text: &str) {
        std::fs::write(self.0.join("pool.config"), text).unwrap();
    }
    fn capture(&self) -> Snapshot {
        Snapshot::capture(&["pool.config".into()], &self.0, &self.0, &BTreeMap::new()).unwrap()
    }
}
impl Drop for Input {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn policy(snapshot: &Snapshot, user: Value) -> Result<ae_mempool::pool::Config, Error> {
    let mut ctx = context();
    snapshot.apply(&mut ctx).unwrap();
    ae_node::configuration::runtime::pool_policy(
        &Configuration::from_value(user)
            .unwrap()
            .resolve(&ctx)
            .unwrap(),
    )
}
fn expected(got: &ae_mempool::pool::Config, row: &Value) {
    for (value, key) in [
        (&got.tx_ttl, "tx_ttl"),
        (&got.invalid_tx_ttl, "invalid_tx_ttl"),
        (&got.future_nonce_ttl, "future_nonce_ttl"),
        (&got.nonce_baseline, "nonce_baseline"),
        (&got.nonce_offset, "nonce_offset"),
    ] {
        assert_eq!(value.to_string(), row[key].to_string(), "{key}");
    }
    assert_eq!(got.allow_reentry, row["allow_reentry"].as_bool().unwrap());
    for (value, key) in [
        (&got.minimum_miner_gas_price, "minimum_miner_gas_price"),
        (&got.maximum_auth_gas, "maximum_auth_gas"),
    ] {
        assert_eq!(
            value,
            &Unsigned::from_decimal(row[key].as_number().unwrap().as_str()).unwrap(),
            "{key}"
        );
    }
    assert_eq!(
        json!([
            got.tx_ttl
                .to_string()
                .parse::<serde_json::Number>()
                .unwrap(),
            got.tx_ttl
                .clone()
                .min(got.future_nonce_ttl.clone().max(0.into()))
                .to_string()
                .parse::<serde_json::Number>()
                .unwrap()
        ]),
        row["effective_ttls"]
    );
}

#[test]
fn captured_pool_policy_matches_all_sixteen_native_states() {
    let fixture: Value =
        serde_json::from_str(include_str!("../fixtures/erlang_pool_configuration.json")).unwrap();
    let input = Input::new("[].");
    let mut compared = 0;
    for case in fixture["scenarios"].as_array().unwrap() {
        let fields = case["environment"]
            .as_object()
            .unwrap()
            .iter()
            .map(|(key, value)| {
                assert!(value.is_number() || value.is_boolean());
                format!("{{{key},{value}}}")
            })
            .collect::<Vec<_>>();
        input.write(&format!("[{{aecore,[{}]}}].", fields.join(",")));
        let snapshot = input.capture();
        for row in std::iter::once(&case["initial"])
            .chain(case["rows"].as_array().unwrap().iter().map(|r| &r["state"]))
        {
            expected(&policy(&snapshot, row["cache"].clone()).unwrap(), row);
            compared += 1;
        }
        assert!(snapshot.retained_only().is_empty());
    }
    assert_eq!(compared, 16);
}

#[test]
fn captured_pool_policy_expansion_precedence_and_generation_remain_ordered() {
    let input = Input::new(
        r#"[{setup,[{vars,[{"TTL",{value,7}},{"ALLOW",{value,false}}]}]},{aecore,[{'$setup_vars',[{"TTL",{value,21}},{"ALLOW",{value,true}}]},{future,4},{mempool_tx_ttl,{'$value',"$TTL"}},{mempool_future_nonce_tx_ttl,{'$value',"$env(future)"}},{mempool_allow_reentry,{'$value',"$ALLOW"}}]}]."#,
    );
    let snapshot = input.capture();
    let original = policy(&snapshot, json!({})).unwrap();
    assert_eq!(
        (
            original.tx_ttl.clone(),
            original.future_nonce_ttl.clone(),
            original.allow_reentry
        ),
        (21.into(), 4.into(), true)
    );
    let mut ctx = context();
    ctx.set("aecore".into(), "mempool_tx_ttl".into(), json!(22))
        .unwrap();
    ctx.set(
        "aecore".into(),
        "mempool_allow_reentry".into(),
        json!(false),
    )
    .unwrap();
    snapshot.apply(&mut ctx).unwrap();
    let empty = Configuration::from_value(json!({})).unwrap();
    let embedding =
        ae_node::configuration::runtime::pool_policy(&empty.resolve(&ctx).unwrap()).unwrap();
    assert_eq!(
        (embedding.tx_ttl, embedding.allow_reentry),
        (22.into(), false)
    );
    let user =
        Configuration::from_value(json!({"mempool":{"tx_ttl":23,"allow_reentry_of_txs":true}}))
            .unwrap();
    let selected =
        ae_node::configuration::runtime::pool_policy(&user.resolve(&ctx).unwrap()).unwrap();
    assert_eq!((selected.tx_ttl, selected.allow_reentry), (23.into(), true));
    input.write("[{aecore,[{mempool_tx_ttl,31},{mempool_allow_reentry,false}]}].");
    assert_eq!(policy(&snapshot, json!({})).unwrap(), original);
    let fresh = policy(&input.capture(), json!({})).unwrap();
    assert_eq!((fresh.tx_ttl, fresh.allow_reentry), (31.into(), false));
    input.write(r#"[{aecore,[{loop,{'$value',"$env(loop)"}},{mempool_tx_ttl,{21,{'$value',"$env(loop)"}}}]}]."#);
    let cycle = input.capture();
    assert!(matches!(
        policy(&cycle, json!({})),
        Err(Error::Resolution(resolution::Error::SetupCycle(_)))
    ));
    assert_eq!(
        policy(&cycle, json!({"mempool":{"tx_ttl":9}}))
            .unwrap()
            .tx_ttl,
        9.into()
    );
    assert_eq!(policy(&snapshot, json!({})).unwrap(), original);
    input.write("invalid");
    assert!(
        Snapshot::capture(
            &["pool.config".into()],
            &input.0,
            &input.0,
            &BTreeMap::new()
        )
        .is_err()
    );
    assert_eq!(policy(&snapshot, json!({})).unwrap(), original);
}

#[test]
fn captured_pool_policy_preserves_signed_wide_and_strict_boolean_domains() {
    let input = Input::new("[].");
    assert_eq!(
        policy(&input.capture(), json!({})).unwrap(),
        Default::default()
    );
    let signed = [
        "mempool_tx_ttl",
        "mempool_invalid_tx_ttl",
        "mempool_future_nonce_tx_ttl",
        "mempool_nonce_baseline",
        "mempool_nonce_offset",
    ];
    let wide = "1208925819614629174706176";
    input.write(&format!("[{{aecore,[{{mempool_tx_ttl,-{wide}}},{{mempool_invalid_tx_ttl,-3}},{{mempool_future_nonce_tx_ttl,{wide}}},{{mempool_nonce_baseline,-2}},{{mempool_nonce_offset,0}},{{mining_min_miner_gas_price,{wide}}},{{mining_max_auth_fun_gas,0}},{{mempool_allow_reentry,false}}]}}]."));
    let wide_policy = policy(&input.capture(), json!({})).unwrap();
    assert_eq!(wide_policy.tx_ttl.to_string(), format!("-{wide}"));
    assert_eq!(wide_policy.invalid_tx_ttl, (-3).into());
    assert_eq!(wide_policy.future_nonce_ttl.to_string(), wide);
    assert_eq!(wide_policy.nonce_baseline, (-2).into());
    assert_eq!(wide_policy.nonce_offset, 0.into());
    assert_eq!(
        wide_policy.minimum_miner_gas_price,
        Unsigned::from_decimal(wide).unwrap()
    );
    assert_eq!(wide_policy.maximum_auth_gas, 0.into());
    assert!(!wide_policy.allow_reentry);
    for key in signed
        .into_iter()
        .chain(["mining_min_miner_gas_price", "mining_max_auth_fun_gas"])
    {
        for raw in [
            "undefined",
            "infinity",
            "true",
            "1.0",
            "<<\"1\">>",
            "\"1\"",
            "[]",
            "{1,2}",
        ] {
            input.write(&format!("[{{aecore,[{{{key},{raw}}}]}}]."));
            assert!(policy(&input.capture(), json!({})).is_err(), "{key} {raw}");
        }
    }
    for key in ["mining_min_miner_gas_price", "mining_max_auth_fun_gas"] {
        input.write(&format!("[{{aecore,[{{{key},-1}}]}}]."));
        assert!(matches!(
            policy(&input.capture(), json!({})),
            Err(Error::Range(_))
        ));
    }
    for raw in [
        "undefined",
        "1",
        "0",
        "\"true\"",
        "<<\"true\">>",
        "[]",
        "{true}",
    ] {
        input.write(&format!("[{{aecore,[{{mempool_allow_reentry,{raw}}}]}}]."));
        assert!(policy(&input.capture(), json!({})).is_err(), "allow {raw}");
    }
    input.write("[{aecore,[{mempool_allow_reentry,true}]}].");
    assert!(policy(&input.capture(), json!({})).unwrap().allow_reentry);
}

#[test]
fn captured_keys_directory_matches_native_setup_and_shared_path_expansion() {
    use ae_node::configuration::{Error as InputError, auxiliary};

    let fixture: Value =
        serde_json::from_str(include_str!("../fixtures/erlang_directory_paths.json")).unwrap();
    let cases = fixture["rows"].as_array().unwrap();
    assert_eq!(cases.len(), 21);
    let cwd = Path::new("/startup");
    for case in cases {
        let label = case["name"].as_str().unwrap();
        let input = Input::new(case["application"].as_str().unwrap());
        let snapshot = input.capture();
        let mut ctx = context();
        snapshot.apply(&mut ctx).unwrap();
        let file = Configuration::from_value(case["user"].clone());
        if case["error"] == "schema" {
            assert!(matches!(file, Err(InputError::Schema { .. })), "{label}");
            continue;
        }
        let env = serde_json::from_value(case["env"].clone()).unwrap();
        let config = file.unwrap().with_environment(&env).unwrap();
        let resolved = config.resolve(&ctx).unwrap();
        let core = Core::resolve(&resolved, cwd);
        if case["error"] == "directory" {
            assert!(
                matches!(core, Err(Error::Resolution(resolution::Error::Directory))),
                "{label}"
            );
            continue;
        }
        let expected = hex::decode(case["path_hex"].as_str().unwrap()).unwrap();
        assert_eq!(
            core.unwrap()
                .keys()
                .directory
                .as_os_str()
                .as_encoded_bytes(),
            expected,
            "{label}"
        );
        assert_eq!(
            resolved.data_directory("aecore").unwrap(),
            Path::new(case["resource_dir"].as_str().unwrap()),
            "{label}"
        );
        if let Some(secondary) = case["secondary"].as_str() {
            let plan = auxiliary::Plan::resolve(&resolved, b"custom", cwd).unwrap();
            assert_eq!(plan.whitelist, cwd.join(secondary), "{label}");
            assert_eq!(
                config.get(&["sync", "whitelist_file"]).unwrap(),
                "$DATA_DIR/comparison.json"
            );
        }
        assert!(!snapshot.retained_only().contains(&("aecore", "keys_dir")));
    }
}

#[test]
fn captured_keys_directory_honors_arguments_and_embedding_before_file_replacement() {
    use ae_node::configuration::application_input::AecoreArguments;

    let input = Input::new(r#"[{setup,[{data_dir,"/from-file"}]},{aecore,[{keys_dir,"file"}]}]."#);
    let file = input.capture();
    let mut arguments = AecoreArguments::default();
    arguments
        .push(&["keys_dir".into(), r#"<<"$DATA_DIR/argument">>"#.into()])
        .unwrap();
    let args = Snapshot::capture_with_aecore(
        &["pool.config".into()],
        &input.0,
        &input.0,
        &BTreeMap::new(),
        &arguments,
    )
    .unwrap();
    input.write(r#"[{aecore,[{keys_dir,"replacement"}]}]."#);
    let mut ctx = context();
    let resolve = |ctx: &Context| {
        let configuration = Configuration::empty();
        let selection = configuration.resolve(ctx).unwrap();
        Core::resolve(&selection, Path::new("/startup"))
            .unwrap()
            .keys()
            .directory
            .clone()
    };
    file.apply(&mut ctx).unwrap();
    assert_eq!(resolve(&ctx), Path::new("/startup/file"));
    args.apply(&mut ctx).unwrap();
    assert_eq!(resolve(&ctx), Path::new("/from-file/argument"));
    input.capture().apply(&mut ctx).unwrap();
    assert_eq!(resolve(&ctx), Path::new("/startup/replacement"));
    ctx.set("setup".into(), "data_dir".into(), json!("/explicit"))
        .unwrap();
    ctx.set(
        "aecore".into(),
        "keys_dir".into(),
        json!("$DATA_DIR/embedded"),
    )
    .unwrap();
    args.apply(&mut ctx).unwrap();
    assert_eq!(resolve(&ctx), Path::new("/explicit/embedded"));
    let user = Configuration::from_value(json!({"keys":{"dir":"$DATA_DIR/user"}})).unwrap();
    let selection = user.resolve(&ctx).unwrap();
    assert_eq!(
        selection.keys().unwrap().directory,
        Path::new("/explicit/user")
    );
}

#[test]
fn captured_keys_directory_rejects_unusable_paths_only_when_selected() {
    for raw in ["<<>>", "<<97,0,98>>", "<<1:1>>", "[1114112]"] {
        let input = Input::new(&format!("[{{aecore,[{{keys_dir,{raw}}}]}}]."));
        let mut ctx = context();
        input.capture().apply(&mut ctx).unwrap();
        let config = Configuration::empty();
        assert!(
            matches!(
                config.resolve(&ctx).unwrap().keys(),
                Err(resolution::Error::Directory)
            ),
            "{raw}"
        );
        let user = Configuration::from_value(json!({"keys":{"dir":"selected"}})).unwrap();
        assert_eq!(
            user.resolve(&ctx).unwrap().keys().unwrap().directory,
            Path::new("selected")
        );
    }
}

#[test]
fn captured_setup_directories_reach_user_paths_and_operational_logs() {
    use ae_node::configuration::logging;

    let input = Input::new(
        r#"[{setup,[{base,<<"/srv/ae">>},{home,{'$value',"$env(base)"}},
                    {data_dir,"$HOME/data"},{log_dir,<<"$DATA_DIR/trace">>}]}]."#,
    );
    let config = Configuration::from_value(json!({
        "system": {"plugin_path": "$HOME/plugins"},
        "chain": {"db_path": "$DATA_DIR/main"},
        "sync": {"whitelist_file": "$LOG_DIR/blocks.json"}
    }))
    .unwrap();
    let mut ctx = context();
    input.capture().apply(&mut ctx).unwrap();
    let snapshot = config.capture(Arc::new(ctx.clone())).unwrap();
    let selected = snapshot.resolved();
    assert_eq!(
        selected.user_map(),
        &json!({
            "system": {"plugin_path": "/srv/ae/plugins"},
            "chain": {"db_path": "/srv/ae/data/main"},
            "sync": {"whitelist_file": "/srv/ae/data/trace/blocks.json"}
        })
    );
    let cwd = Path::new("/startup");
    assert_eq!(
        logging::resolve(&selected, cwd).unwrap().root,
        Path::new("/srv/ae/data/trace")
    );
    input.write(r#"[{setup,[{home,"/next"},{log_dir,"runtime/log"}]}]."#);
    input.capture().apply(&mut ctx).unwrap();
    let replacement = config.resolve(&ctx).unwrap();
    assert_eq!(
        replacement
            .get(&["system", "plugin_path"])
            .unwrap()
            .unwrap(),
        "/next/plugins"
    );
    assert_eq!(
        logging::resolve(&replacement, cwd).unwrap().root,
        Path::new("/startup/runtime/log")
    );
    assert_eq!(
        logging::resolve(&snapshot.resolved(), cwd).unwrap().root,
        Path::new("/srv/ae/data/trace")
    );
    assert_eq!(
        config.get(&["system", "plugin_path"]).unwrap(),
        "$HOME/plugins"
    );
}

#[test]
fn captured_setup_directories_are_lazy_and_embedding_settings_win() {
    use ae_node::configuration::logging;

    let input = Input::new(r#"[{setup,[{home,"/srv/ae"},{log_dir,23}]}]."#);
    let mut ctx = context();
    input.capture().apply(&mut ctx).unwrap();
    let config =
        Configuration::from_value(json!({"system":{"plugin_path":"$HOME/plugins"}})).unwrap();
    let selected = config.resolve(&ctx).unwrap();
    assert_eq!(
        selected.get(&["system", "plugin_path"]).unwrap().unwrap(),
        "/srv/ae/plugins"
    );
    let cwd = Path::new("/startup");
    assert!(matches!(
        logging::resolve(&selected, cwd),
        Err(logging::Error::Resolution(resolution::Error::Directory))
    ));
    ctx.set("setup".into(), "home".into(), json!("/embedded"))
        .unwrap();
    ctx.set("setup".into(), "log_dir".into(), json!("$HOME/log"))
        .unwrap();
    let selected = config.resolve(&ctx).unwrap();
    assert_eq!(
        logging::resolve(&selected, cwd).unwrap().root,
        Path::new("/embedded/log")
    );
}

#[test]
fn captured_peer_password_respects_user_and_embedding_precedence() {
    // Use only configuration terms here. No key files or workers are needed.
    let mut ctx = context();
    let absent = Configuration::empty();
    let blank = Configuration::from_value(json!({"keys":{"peer_password":""}})).unwrap();
    let input = Input::new("[{aecore,[{peer_password,invalid}]}].");
    let invalid = input.capture();
    invalid.apply(&mut ctx).unwrap();
    assert!(matches!(
        absent.resolve(&ctx).unwrap().keys(),
        Err(resolution::Error::Encoding)
    ));
    assert!(blank.resolve(&ctx).unwrap().keys().is_ok());
    assert!(
        !invalid
            .retained_only()
            .contains(&("aecore", "peer_password"))
    );

    // A replacement snapshot must discard the stale value.
    input.write("[].");
    input.capture().apply(&mut ctx).unwrap();
    assert!(absent.resolve(&ctx).unwrap().keys().is_ok());
    ctx.set("aecore".into(), "peer_password".into(), json!("embedded"))
        .unwrap();
    invalid.apply(&mut ctx).unwrap();
    assert!(absent.resolve(&ctx).unwrap().keys().is_ok());
    ctx.set("aecore".into(), "peer_password".into(), json!(false))
        .unwrap();
    assert!(matches!(
        absent.resolve(&ctx).unwrap().keys(),
        Err(resolution::Error::Encoding)
    ));
    assert!(blank.resolve(&ctx).unwrap().keys().is_ok());
}

#[test]
fn captured_peer_password_accepts_only_byte_aligned_iodata() {
    for (raw, valid) in [
        (r#"<<>>"#, true),
        (r#"<<255, 0>>"#, true),
        (r#""sample""#, true),
        (r#"[65, [66], <<67>>]"#, true),
        (r#"<<1:1>>"#, false),
        (r#"[256]"#, false),
        (r#"42"#, false),
    ] {
        let input = Input::new(&format!("[{{aecore,[{{peer_password,{raw}}}]}}]."));
        let mut ctx = context();
        input.capture().apply(&mut ctx).unwrap();
        let config = Configuration::empty();
        let result = config.resolve(&ctx).unwrap().keys();
        assert_eq!(result.is_ok(), valid, "{raw}");
        if !valid {
            assert!(matches!(result, Err(resolution::Error::Encoding)), "{raw}");
        }
    }
}
