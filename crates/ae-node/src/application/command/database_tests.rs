use super::*;
use serde_json::json;

fn context() -> Context {
    Context::new(Directories {
        home: "/release".into(),
        data: "/resources".into(),
        log: "/logs".into(),
    })
    .unwrap()
}

#[test]
fn configured_database_path_uses_the_aeutils_snapshot_after_environment_overrides() {
    let cwd = Path::new("/work");
    let mut context = context();
    let config = Configuration::from_value(json!({
        "chain": {"db_path": "$DATA_DIR/custom"}
    }))
    .unwrap();
    assert_eq!(
        database_path(cwd, cwd, None, &config, &context).unwrap(),
        Path::new("/resources/custom")
    );
    let overridden = config
        .with_environment(&BTreeMap::from([(
            "AE__CHAIN__DB_PATH".into(),
            "$DATA_DIR/$APP/chain".into(),
        )]))
        .unwrap();
    context
        .set("setup".into(), "data_dir".into(), json!("$HOME/alternate"))
        .unwrap();
    let path = database_path(cwd, cwd, None, &overridden, &context).unwrap();
    assert_eq!(path, Path::new("/release/alternate/aeutils/chain"));
    let resolved = overridden.resolve(&context).unwrap();
    assert_eq!(
        path,
        cwd.join(
            resolved
                .get(&["chain", "db_path"])
                .unwrap()
                .unwrap()
                .as_str()
                .unwrap()
        )
    );
    assert_eq!(
        config.get(&["chain", "db_path"]).unwrap(),
        "$DATA_DIR/custom"
    );
    assert_eq!(
        overridden.get(&["chain", "db_path"]).unwrap(),
        "$DATA_DIR/$APP/chain"
    );
}

#[test]
fn explicit_database_path_stays_literal_and_precedes_configured_expansion() {
    let cwd = Path::new("/work");
    let mut context = context();
    context
        .set("setup".into(), "data_dir".into(), json!("$DATA_DIR"))
        .unwrap();
    let config = Configuration::from_value(json!({"chain":{"db_path":"$DATA_DIR/chain"}})).unwrap();
    assert_eq!(
        database_path(cwd, cwd, None, &config, &context)
            .unwrap_err()
            .phase,
        "database path"
    );
    for raw in ["$DATA_DIR/explicit", "/explicit/$HOME"] {
        let Command::Run(args) = Command::parse(
            ["--execution-profile", "profile.json", "--database", raw].map(OsString::from),
        )
        .unwrap() else {
            panic!()
        };
        assert_eq!(
            database_path(cwd, cwd, args.database.as_deref(), &config, &context).unwrap(),
            cwd.join(raw)
        );
    }
}

#[test]
fn database_path_preserves_rust_default_and_configured_path_layout() {
    let context = context();
    let cwd = Path::new("/work");
    assert_eq!(
        database_path(cwd, cwd, None, &Configuration::empty(), &context).unwrap(),
        cwd.join("data/chain")
    );
    for path in ["data", "custom/chain", "/absolute/chain"] {
        let config = Configuration::from_value(json!({"chain":{"db_path":path}})).unwrap();
        assert_eq!(
            database_path(cwd, cwd, None, &config, &context).unwrap(),
            cwd.join(path)
        );
    }
}
