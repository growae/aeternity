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

#[test]
fn database_open_files_follow_signed_decimal_limits_and_explicit_reserve() {
    for (limit, reserve, expected) in [
        ("1024", None, Some(512)),
        ("4096", Some("256"), Some(3840)),
        ("+0800", Some("-01"), Some(801)),
        ("-51", Some("-56"), Some(5)),
        ("513", Some("bad"), Some(1)),
        ("512", None, None),
        ("1000", Some("1001"), None),
        (" 1024", None, None),
        ("1_024", None, None),
        ("unlimited", None, None),
        (
            "18446744073709553110",
            Some("18446744073709551615"),
            Some(1495),
        ),
        ("18446744073709553110", None, Some(i32::MAX as u32)),
    ] {
        let mut env = BTreeMap::from([(OsString::from("AE_OPEN_FILES_LIMIT"), limit.into())]);
        if let Some(reserve) = reserve {
            env.insert("AE_OPEN_FILES_RESERVE".into(), reserve.into());
        }
        for packaged in [false, true] {
            assert_eq!(
                database_open_files(&env, packaged).map(|n| n.get()),
                expected
            );
        }
    }
    for (limit, reserve, amount) in [
        (None, None, 512),
        (Some(""), None, 512),
        (None, Some(""), 512),
        (Some(""), Some(""), 512),
        (None, Some("bad"), 512),
        (None, Some("17"), 17),
        (Some(""), Some("0"), 0),
    ] {
        let mut env = BTreeMap::new();
        if let Some(value) = limit {
            env.insert(OsString::from("AE_OPEN_FILES_LIMIT"), value.into());
        }
        if let Some(value) = reserve {
            env.insert(OsString::from("AE_OPEN_FILES_RESERVE"), value.into());
        }
        assert_eq!(database_open_files(&env, false), None);
        #[cfg(unix)]
        {
            use rustix::process::{Resource, getrlimit};
            let expected = getrlimit(Resource::Nofile)
                .current
                .and_then(|value| value.checked_sub(amount))
                .and_then(|value| std::num::NonZeroU32::new(value.min(i32::MAX as u64) as u32));
            assert_eq!(database_open_files(&env, true), expected);
        }
        #[cfg(not(unix))]
        {
            let _ = amount;
            assert_eq!(database_open_files(&env, true), None);
        }
    }
}
