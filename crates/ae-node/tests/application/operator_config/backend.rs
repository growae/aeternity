use super::*;
use ae_node::{
    application::{Error, Plan},
    bootstrap::configured::LogicalBackend::{Memory, Mnesia, RocksDb},
};

fn stage(lab: &Lab, application: Option<bool>, environment: Option<&str>) -> Result<Plan, Error> {
    let first = application.map_or_else(
        || "[].".to_owned(),
        |value| format!("[{{aecore,[{{persist,{value}}}]}}]."),
    );
    std::fs::write(lab.0.join("first.config"), first).unwrap();
    let mut env = BTreeMap::from([(OsString::from("HOME"), lab.0.as_os_str().into())]);
    if let Some(value) = environment {
        env.insert("AE__CHAIN__DB_BACKEND".into(), value.into());
    }
    arguments(lab).stage(&lab.0, &env, Path::new(env!("CARGO_BIN_EXE_ae-node")))
}

#[test]
fn backend_selection_reaches_storage_after_environment_and_persistence_resolution() {
    for (user, environment, application, persist, expected) in [
        (None, None, None, None, RocksDb),
        (Some("mnesia"), None, None, None, Mnesia),
        (Some("*:mnesia|unix:rocksdb"), None, None, None, Mnesia),
        (
            Some("win32:mnesia\t|\tunix:rocksdb"),
            None,
            None,
            None,
            RocksDb,
        ),
        (Some("unknown"), Some("rocksdb"), None, None, RocksDb),
        (
            Some("rocksdb"),
            Some("mnesia"),
            Some(false),
            Some(true),
            Mnesia,
        ),
        (Some("unknown"), None, Some(false), None, Memory),
        (Some("win32:mnesia"), None, Some(false), Some(false), Memory),
        (Some("mnesia"), None, Some(true), Some(false), Memory),
    ] {
        let lab = persistence_lab();
        let mut config = lab.config();
        if let Some(user) = user {
            config["chain"]["db_backend"] = json!(user);
        }
        if let Some(persist) = persist {
            config["chain"]["persist"] = json!(persist);
        }
        lab.write("node.json", &config);
        let path = lab.0.join("chain");
        let plan = stage(&lab, application, environment).unwrap();
        assert_eq!(plan.logical_backend(), expected);
        assert!(!path.exists());
        let prepared = plan.open().unwrap();
        assert_eq!(prepared.configured().logical_backend(), expected);
        assert_eq!(prepared.storage().logical_backend(), expected);
        assert_eq!(
            prepared.storage().database().is_persistent(),
            expected != Memory
        );
        assert_eq!(path.exists(), expected != Memory);
    }
}

#[test]
fn backend_selection_checks_initial_and_effective_disk_before_creating_a_directory() {
    for (user, environment, application, persist, reason) in [
        ("win32:mnesia", None, None, false, "no matching platform"),
        (
            "*:bad|unix:rocksdb",
            None,
            Some(true),
            false,
            "unknown backend",
        ),
        (
            "unix:bad|*:mnesia",
            None,
            Some(false),
            true,
            "unknown backend",
        ),
        (
            "win32:mnesia",
            None,
            Some(false),
            true,
            "no matching platform",
        ),
        ("rocksdb", Some("bad"), Some(true), true, "unknown backend"),
        ("unix:rocksdb\n", None, None, true, "unknown backend"),
        (
            "unix:rocksdb\u{a0}|*:mnesia",
            None,
            None,
            true,
            "unknown backend",
        ),
        (
            "win32:mnesia|\u{a0}unix:rocksdb",
            None,
            None,
            true,
            "no matching platform",
        ),
    ] {
        let lab = persistence_lab();
        let mut config = lab.config();
        config["chain"]["db_backend"] = json!(user);
        config["chain"]["persist"] = json!(persist);
        lab.write("node.json", &config);
        let error = stage(&lab, application, environment)
            .err()
            .expect("invalid backend");
        assert_eq!(error.phase, "storage configuration", "{user:?}: {error:?}");
        assert!(error.detail().contains("chain.db_backend"));
        assert!(error.detail().contains(reason), "{user:?}: {error:?}");
        assert!(!lab.0.join("chain").exists());
    }
}

#[test]
fn retained_storage_binds_the_selected_backend_independently_of_expression_text() {
    for (first, equivalent, changed, expected) in [
        ("rocksdb", "unix:rocksdb|*:mnesia", "mnesia", RocksDb),
        ("mnesia", "*:mnesia|unix:rocksdb", "rocksdb", Mnesia),
    ] {
        let lab = persistence_lab();
        let prepare = |value| {
            let mut config = lab.config();
            config["chain"]["db_backend"] = json!(value);
            lab.write("node.json", &config);
            stage(&lab, None, None).unwrap()
        };
        let prepared = prepare(first).open().unwrap();
        let storage = prepared.storage().clone();
        let error = prepare(changed)
            .bind(&storage)
            .err()
            .expect("changed backend");
        assert_eq!(error.phase, "database binding");
        drop(prepared);
        let rebound = prepare(equivalent)
            .bind(&storage)
            .unwrap()
            .activate()
            .unwrap();
        assert_eq!(rebound.configured().logical_backend(), expected);
        assert!(std::sync::Arc::ptr_eq(
            storage.database(),
            rebound.storage().database()
        ));
    }
}

#[test]
fn mnesia_selection_preserves_native_markers_at_staging_and_open() {
    for marker in ["mnesia", "schema.DAT"] {
        let lab = persistence_lab();
        let plan = stage(&lab, None, Some("mnesia")).unwrap();
        assert_eq!(plan.logical_backend(), Mnesia);
        let directory = lab.0.join("chain");
        assert!(!directory.exists());
        std::fs::create_dir(&directory).unwrap();
        let path = directory.join(marker);
        std::fs::write(&path, b"native").unwrap();
        assert_eq!(plan.open().err().unwrap().phase, "database format");
        assert_eq!(
            stage(&lab, None, Some("mnesia")).err().unwrap().phase,
            "database format"
        );
        assert_eq!(std::fs::read(path).unwrap(), b"native");
        assert_eq!(std::fs::read_dir(directory).unwrap().count(), 1);
    }
}

#[test]
fn reopening_preserves_disk_selection_and_allows_equivalent_platform_expressions() {
    for (value, same, different, expected) in [
        ("rocksdb", "unix:rocksdb|*:mnesia", "mnesia", RocksDb),
        ("mnesia", "*:mnesia|unix:rocksdb", "rocksdb", Mnesia),
    ] {
        let lab = persistence_lab();
        let open = |selection| stage(&lab, None, Some(selection)).unwrap().open();
        let prepared = open(value).unwrap();
        let status = prepared.storage().database().view().unwrap().status();
        assert_eq!(prepared.storage().logical_backend(), expected);
        drop(prepared);
        let error = open(different).err().expect("backend mismatch");
        assert_eq!(error.phase, "database");
        assert!(error.detail().contains("chain.db_backend"), "{error:?}");
        let prepared = open(same).unwrap();
        assert_eq!(prepared.storage().logical_backend(), expected);
        assert_eq!(
            prepared.storage().database().view().unwrap().status(),
            status
        );
    }
}

#[test]
fn live_reload_refuses_disk_changes_and_unknown_backends_without_replacing_the_runtime() {
    use super::super::reload::{control, ready};
    for (value, same, different) in [
        ("rocksdb", "unix:rocksdb|*:mnesia", "mnesia"),
        ("mnesia", "*:mnesia|unix:rocksdb", "rocksdb"),
    ] {
        let lab = persistence_lab();
        let set = |v: &str| {
            let mut config = lab.config();
            config["chain"]["db_backend"] = json!(v);
            lab.write("node.json", &config);
        };
        set(value);
        let directory = super::super::admin::socket::Directory::new();
        let path = directory.path();
        let mut command = lab.command();
        command.arg("--control-socket").arg(&path);
        let mut process = Process::spawn(&lab, command, "backend-reload");
        let first = ready(&process);
        let initial = control(&path, "ping");
        for rejected in [different, "unknown", "win32:mnesia"] {
            set(rejected);
            assert_eq!(control(&path, "reload")["result"], "rejected");
            assert_eq!(control(&path, "ping"), initial);
        }
        set(same);
        assert_eq!(control(&path, "reload")["result"], "applied");
        assert_eq!(ready(&process)["genesis"], first["genesis"]);
        assert_eq!(control(&path, "restart")["ok"], true);
        assert_eq!(ready(&process)["genesis"], first["genesis"]);
        assert_eq!(control(&path, "stop")["ok"], true);
        assert_eq!(process.event("stopped")["joined"], true);
        process.wait(true);
    }
}
