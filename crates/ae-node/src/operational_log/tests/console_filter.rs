use super::*;

const LEVELS: [Level; 9] = [
    Level::Debug,
    Level::Info,
    Level::Notice,
    Level::Warning,
    Level::Error,
    Level::Critical,
    Level::Alert,
    Level::Emergency,
    Level::None,
];

fn filter(value: &str) -> ConsoleFilter {
    ConsoleFilter::parse(value).unwrap()
}
fn messages(bytes: &[u8]) -> Vec<String> {
    std::str::from_utf8(bytes)
        .unwrap()
        .lines()
        .map(|line| {
            serde_json::from_str::<serde_json::Value>(line).unwrap()["message"]
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect()
}
fn file_messages(dir: &Directory, sink: Sink) -> Vec<String> {
    dir.records(sink)
        .into_iter()
        .map(|v| v["message"].as_str().unwrap().to_owned())
        .collect()
}

#[tokio::test]
async fn selectors_match_native_masks_console_delivery_and_previous_levels() {
    let native: serde_json::Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_console_filter.json"
    ))
    .unwrap();
    let cases = native["cases"].as_array().unwrap();
    let ordinary = native["ordinary"].as_array().unwrap();
    assert_eq!((cases.len(), ordinary.len()), (216, 81));
    let dir = Directory::new();
    let capture = Capture::default();
    let settings = Settings {
        level: Some(Level::Warning),
        ..dir.settings()
    };
    let owner = Owner::with_console(
        settings.clone(),
        Limits::default(),
        Box::new(capture.clone()),
    )
    .unwrap();
    let h = owner.handle();
    let sinks = [
        (Sink::General, "general"),
        (Sink::Sync, "sync"),
        (Sink::Database, "database"),
    ];
    let mut files: [Vec<String>; 3] = Default::default();
    let mut previous = Level::Warning;
    let mut accepted = 0;
    for (index, row) in cases.iter().enumerate() {
        assert_eq!(h.set_console_log_level(Level::Info), Ok(previous));
        let selected = filter(row["selector"].as_str().unwrap());
        assert_eq!(h.set_console_log_filter(selected), Ok(Level::Info));
        previous = Level::parse(row["lowest"].as_str().unwrap()).unwrap();
        assert_eq!(selected.lowest_level(), previous);
        for (offset, level) in LEVELS.into_iter().enumerate() {
            let bit = if offset == 8 { 0 } else { 128 >> offset };
            assert_eq!(
                selected.accepts(level),
                row["mask"].as_u64().unwrap() & bit != 0,
                "{} {}",
                row["selector"],
                level.name()
            );
        }
        let console: Vec<_> = row["console"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap())
            .collect();
        for (sink_index, (sink, label)) in sinks.iter().enumerate() {
            for level in LEVELS {
                let name = format!("{label}:{}", level.name());
                let message = format!("{index}:{name}");
                let file = matches!(
                    level,
                    Level::Warning
                        | Level::Error
                        | Level::Critical
                        | Level::Alert
                        | Level::Emergency
                );
                let enabled = file || console.contains(&name.as_str());
                assert_eq!(h.enabled(*sink, level), enabled);
                assert_eq!(
                    h.record(*sink, level, &message),
                    Ok(if enabled {
                        Admission::Accepted
                    } else {
                        Admission::Filtered
                    })
                );
                accepted += u64::from(enabled);
                if file {
                    files[sink_index].push(message);
                }
            }
        }
        within(h.flush()).await.unwrap();
        assert_eq!(
            messages(&std::mem::take(&mut *lock(&capture.0))),
            console
                .iter()
                .map(|name| format!("{index}:{name}"))
                .collect::<Vec<_>>()
        );
        assert_eq!(h.settings(), settings);
    }
    for row in ordinary {
        let previous = Level::parse(row["previous"].as_str().unwrap()).unwrap();
        h.set_console_log_level(previous).unwrap();
        assert_eq!(
            h.set_console_log_filter(filter(row["requested"].as_str().unwrap())),
            Ok(Level::parse(row["returned"].as_str().unwrap()).unwrap())
        );
        assert_eq!(
            h.set_console_log_level(Level::None),
            Ok(Level::parse(row["after_levels"][0].as_str().unwrap()).unwrap())
        );
    }
    let status = within(owner.shutdown()).await.unwrap();
    assert!(status.joined && !status.running && !status.accepting);
    assert_eq!(
        (status.accepted, status.written, status.filtered),
        (accepted, accepted, 5832 - accepted)
    );
    for (i, (sink, _)) in sinks.iter().enumerate() {
        assert_eq!(file_messages(&dir, *sink), files[i]);
    }
    assert_eq!(
        h.set_console_log_filter(filter("!=info")),
        Err(Error::Closed)
    );
}

#[tokio::test]
async fn selectors_keep_admitted_output_and_reset_only_on_accepted_configuration() {
    let dir = Directory::new();
    let capture = Capture::default();
    let (entered, wait) = tokio::sync::oneshot::channel();
    let (release, receiver) = std::sync::mpsc::channel();
    let settings = Settings {
        level: Some(Level::Warning),
        ..dir.settings()
    };
    let owner = Owner::with_console(
        settings.clone(),
        Limits::default(),
        Box::new(Gate {
            entered: Some(entered),
            release: receiver,
            capture: capture.clone(),
        }),
    )
    .unwrap();
    let h = owner.handle();
    h.record(Sink::General, Level::Warning, "writing").unwrap();
    within(wait).await.unwrap();
    h.record(Sink::General, Level::Error, "accepted before")
        .unwrap();
    assert_eq!(
        h.set_console_log_filter(filter("=debug")),
        Ok(Level::Warning)
    );
    h.record(Sink::General, Level::Debug, "general exact")
        .unwrap();
    h.record(Sink::Sync, Level::Debug, "sync exact").unwrap();
    h.record(Sink::General, Level::Error, "file only").unwrap();
    h.record(Sink::Database, Level::Warning, "database")
        .unwrap();
    assert_eq!(h.set_console_log_filter(filter("!=info")), Ok(Level::Debug));
    assert_eq!(
        h.record(Sink::General, Level::Info, "excluded info"),
        Ok(Admission::Filtered)
    );
    h.record(Sink::General, Level::Notice, "complement notice")
        .unwrap();
    assert_eq!(h.set_console_log_filter(filter("=none")), Ok(Level::Debug));
    let mut rejected = settings.clone();
    rejected.root = dir.0.join("other");
    assert_eq!(h.configure(rejected), Err(Error::RootChanged));
    assert!(!h.enabled(Sink::General, Level::Debug));
    h.configure(Settings {
        level: Some(Level::Error),
        ..settings
    })
    .unwrap();
    assert_eq!(
        h.record(Sink::Sync, Level::Warning, "filtered after reload"),
        Ok(Admission::Filtered)
    );
    h.record(Sink::General, Level::Error, "error after reload")
        .unwrap();
    h.configure(dir.settings()).unwrap();
    h.record(Sink::General, Level::Debug, "default file only")
        .unwrap();
    h.record(Sink::General, Level::Info, "default info")
        .unwrap();
    release.send(()).unwrap();
    let status = within(owner.shutdown()).await.unwrap();
    assert!(status.joined && !status.running);
    assert_eq!(
        messages(&lock(&capture.0)),
        [
            "writing",
            "accepted before",
            "general exact",
            "sync exact",
            "database",
            "complement notice",
            "error after reload",
            "default info"
        ]
    );
    assert_eq!(
        file_messages(&dir, Sink::General),
        [
            "writing",
            "accepted before",
            "file only",
            "error after reload",
            "default file only",
            "default info"
        ]
    );
    assert!(file_messages(&dir, Sink::Sync).is_empty());
    assert_eq!(file_messages(&dir, Sink::Database), ["database"]);
    assert_eq!(
        h.set_console_log_filter(filter("=debug")),
        Err(Error::Closed)
    );
}

#[tokio::test]
async fn disabled_console_ignores_selectors_while_file_policy_remains_active() {
    let dir = Directory::new();
    let capture = Capture::default();
    let owner = Owner::with_console(
        Settings {
            level: Some(Level::None),
            ..dir.settings()
        },
        Limits {
            console: false,
            ..Default::default()
        },
        Box::new(capture.clone()),
    )
    .unwrap();
    let h = owner.handle();
    assert_eq!(h.set_console_log_filter(filter("!=info")), Ok(Level::None));
    for level in LEVELS {
        for sink in [Sink::General, Sink::Sync, Sink::Database] {
            assert!(!h.enabled(sink, level));
            assert_eq!(h.record(sink, level, "disabled"), Ok(Admission::Filtered));
        }
    }
    for invalid in ["", "info ", "silence", "<", "=unknown", ">!info"] {
        assert!(ConsoleFilter::parse(invalid).is_none());
    }
    h.configure(Settings {
        level: Some(Level::Warning),
        ..dir.settings()
    })
    .unwrap();
    h.set_console_log_filter(filter("=debug")).unwrap();
    assert!(!h.enabled(Sink::General, Level::Debug));
    assert_eq!(
        h.record(Sink::General, Level::Error, "file remains active"),
        Ok(Admission::Accepted)
    );
    let status = within(owner.shutdown()).await.unwrap();
    assert!(status.joined);
    assert!(lock(&capture.0).is_empty());
    assert_eq!(file_messages(&dir, Sink::General), ["file remains active"]);
}
