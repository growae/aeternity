use super::*;
use std::{collections::BTreeMap, ffi::OsString};

#[tokio::test]
async fn runtime_debug_follows_exact_application_switches_and_committed_level() {
    let dir = Directory::new();
    let owner = Owner::with_console(
        dir.settings(),
        Limits::default(),
        Box::new(Capture::default()),
    )
    .unwrap();
    let log = owner.handle();
    let mut environment = BTreeMap::<OsString, OsString>::new();
    let missing = RuntimeSource::controller(&environment);
    environment.insert("AE_APP_CTRL_DEBUG".into(), "true".into());
    environment.insert("AE_EXOMETER_CORE_DEBUG".into(), "TRUE".into());
    let controller = RuntimeSource::controller(&environment);
    let uppercase = RuntimeSource::metrics(&environment);
    environment.insert("AE_EXOMETER_CORE_DEBUG".into(), "true".into());
    let metrics = RuntimeSource::metrics(&environment);
    environment.clear();
    // General's absent file default accepts debug. Component debug requires
    // the explicit primary level even with an administrative console override.
    log.set_console_log_level(Level::Debug).unwrap();
    assert!(log.enabled(Sink::General, Level::Debug));
    assert!(!log.runtime_debug_enabled(controller));
    assert_eq!(
        log.record_runtime(controller, Level::Debug, "default"),
        Ok(Admission::Filtered)
    );
    let mut settings = dir.settings();
    settings.level = Some(Level::Debug);
    log.configure(settings.clone()).unwrap();
    for source in [missing, uppercase] {
        assert!(!log.runtime_debug_enabled(source));
        assert_eq!(
            log.record_runtime(source, Level::Debug, "disabled"),
            Ok(Admission::Filtered)
        );
        assert_eq!(
            log.record_runtime(source, Level::Info, "visible"),
            Ok(Admission::Accepted)
        );
    }
    for source in [controller, metrics] {
        assert!(log.runtime_debug_enabled(source));
        assert_eq!(
            log.record_runtime(source, Level::Debug, "visible"),
            Ok(Admission::Accepted)
        );
    }
    settings.level = Some(Level::Error);
    log.configure(settings).unwrap();
    assert!(!log.runtime_debug_enabled(metrics));
    assert_eq!(
        log.record_runtime(metrics, Level::Debug, "reloaded"),
        Ok(Admission::Filtered)
    );
    assert_eq!(
        log.record_runtime(controller, Level::Error, "failed"),
        Ok(Admission::Accepted)
    );
    let status = within(owner.shutdown()).await.unwrap();
    assert_eq!((status.accepted, status.filtered), (5, 4));
    assert!(!log.runtime_debug_enabled(controller));
    assert_eq!(
        log.record_runtime(metrics, Level::Error, "late"),
        Err(Error::Closed)
    );
    let rows = dir.records(Sink::General);
    let actual: Vec<_> = rows
        .iter()
        .map(|r| {
            (
                r["origin"]["application"].as_str().unwrap(),
                r["level"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        actual,
        [
            ("app_ctrl", "info"),
            ("exometer_core", "info"),
            ("app_ctrl", "debug"),
            ("exometer_core", "debug"),
            ("app_ctrl", "error"),
        ]
    );
}

#[tokio::test]
async fn lifecycle_records_keep_caller_and_clip_utf8_without_changing_regular_logs() {
    let dir = Directory::new();
    let console = Capture::default();
    let owner =
        Owner::with_console(dir.settings(), Limits::default(), Box::new(console.clone())).unwrap();
    let log = owner.handle();
    let source = RuntimeSource::controller(&BTreeMap::new());
    let prefix = "é".repeat(2047);
    let message = format!("{prefix}🌿tail");
    let from = line!();
    assert_eq!(
        log.record_runtime(source, Level::Info, &message),
        Ok(Admission::Accepted)
    );
    let to = line!();
    assert_eq!(
        log.record_runtime(source, Level::Info, &"é".repeat(2048)),
        Ok(Admission::Accepted)
    );
    assert_eq!(
        log.record(Sink::General, Level::Info, &message),
        Ok(Admission::Accepted)
    );
    within(owner.shutdown()).await.unwrap();
    let rows = dir.records(Sink::General);
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0]["message"], prefix);
    let origin = &rows[0]["origin"];
    assert_eq!(origin["pid"], std::process::id());
    assert_eq!(origin["file"], "runtime_origin.rs");
    assert!((u64::from(from)..u64::from(to)).contains(&origin["line"].as_u64().unwrap()));
    assert_eq!(origin["truncated"], true);
    assert_eq!(rows[1]["origin"]["truncated"], false);
    assert_eq!(rows[1]["message"].as_str().unwrap().len(), 4096);
    assert_eq!(rows[2]["message"], message);
    assert!(rows[2].get("origin").is_none());
    assert_eq!(
        *lock(&console.0),
        std::fs::read(dir.0.join(Sink::General.filename())).unwrap()
    );
}

#[tokio::test]
async fn runtime_metadata_counts_toward_record_size_before_queue_admission() {
    let dir = Directory::new();
    let owner = Owner::with_console(
        dir.settings(),
        Limits {
            record_bytes: 192,
            ..Limits::default()
        },
        Box::new(Capture::default()),
    )
    .unwrap();
    let log = owner.handle();
    let source = RuntimeSource::metrics(&BTreeMap::new());
    let message = "x".repeat(76);
    assert_eq!(
        log.record_runtime(source, Level::Info, &message),
        Err(Error::RecordTooLarge)
    );
    assert_eq!(
        log.record(Sink::General, Level::Info, &message),
        Ok(Admission::Accepted)
    );
    let status = within(owner.shutdown()).await.unwrap();
    assert_eq!((status.accepted, status.queue_dropped), (1, 0));
    assert_eq!(dir.records(Sink::General).len(), 1);
}
