use super::*;
use std::{collections::BTreeMap, fs};

fn snapshot(dir: &Directory) -> BTreeMap<String, Vec<u8>> {
    fs::read_dir(&dir.0)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            (
                entry.file_name().into_string().unwrap(),
                fs::read(entry.path()).unwrap(),
            )
        })
        .collect()
}
fn marker(dir: &Directory, sink: Sink) -> PathBuf {
    dir.0.join(format!("{}.history-layout", sink.filename()))
}

#[test]
fn layout_selection_preserves_ambiguous_files_and_recognizes_native_zero() {
    let dir = Directory::new();
    fs::write(dir.0.join("aeternity.log"), b"current").unwrap();
    fs::write(dir.0.join("aeternity_mining.log.1"), b"ambiguous").unwrap();
    let before = snapshot(&dir);
    assert_eq!(
        history::select(&dir.0, None),
        Err(Error::HistoryAmbiguous(Sink::Mining))
    );
    assert_eq!(
        snapshot(&dir),
        before,
        "even earlier basenames stay untouched"
    );
    let selected = history::select(&dir.0, Some(HistoryLayout::Legacy)).unwrap();
    assert!(
        selected
            .values()
            .all(|layout| *layout == HistoryLayout::Legacy)
    );
    for (name, bytes) in before {
        assert_eq!(fs::read(dir.0.join(name)).unwrap(), bytes);
    }
    assert_eq!(history::select(&dir.0, None).unwrap(), selected);

    let native = Directory::new();
    fs::write(native.0.join("aeternity.log.0"), b"newest native").unwrap();
    fs::write(native.0.join("aeternity.log.12"), b"old count").unwrap();
    let native_before = snapshot(&native);
    assert_eq!(
        history::select(&native.0, Some(HistoryLayout::Legacy)),
        Err(Error::HistoryLayoutChanged)
    );
    assert_eq!(snapshot(&native), native_before);
    let selected = history::select(&native.0, None).unwrap();
    assert!(
        selected
            .values()
            .all(|layout| *layout == HistoryLayout::Native)
    );
    assert_eq!(
        fs::read(native.0.join("aeternity.log.12")).unwrap(),
        b"old count"
    );
    fs::remove_file(native.0.join("aeternity.log.0")).unwrap();
    // The persisted decision resolves a later ordinary external archive removal.
    assert_eq!(history::select(&native.0, None).unwrap(), selected);
}

#[test]
fn conflicting_or_incomplete_layout_records_never_rewrite_archives() {
    let dir = Directory::new();
    history::select(&dir.0, None).unwrap();
    fs::write(dir.0.join("aeternity.log.0"), b"native").unwrap();
    let before = snapshot(&dir);
    assert_eq!(
        history::select(&dir.0, Some(HistoryLayout::Legacy)),
        Err(Error::HistoryLayoutChanged)
    );
    assert_eq!(snapshot(&dir), before);
    fs::write(marker(&dir, Sink::General), b"incomplete").unwrap();
    let incomplete = snapshot(&dir);
    assert_eq!(
        history::select(&dir.0, Some(HistoryLayout::Native)),
        Err(Error::HistoryRecord(Sink::General))
    );
    assert_eq!(snapshot(&dir), incomplete);

    let conflict = Directory::new();
    history::select(&conflict.0, Some(HistoryLayout::Legacy)).unwrap();
    fs::write(conflict.0.join("aeternity.log.0"), b"native evidence").unwrap();
    let before = snapshot(&conflict);
    assert_eq!(
        history::select(&conflict.0, None),
        Err(Error::HistoryLayoutChanged)
    );
    assert_eq!(snapshot(&conflict), before);
}

#[tokio::test]
async fn actual_logger_reopen_retains_native_or_explicit_legacy_layout_and_live_policy() {
    for requested in [None, Some(HistoryLayout::Legacy)] {
        let dir = Directory::new();
        let mut settings = dir.settings();
        settings.history_layout = requested;
        let limits = Limits {
            file_bytes: 1024,
            record_bytes: 1024,
            console: false,
            ..Limits::default()
        };
        let owner =
            Owner::with_console(settings.clone(), limits, Box::new(Capture::default())).unwrap();
        let handle = owner.handle();
        let first = "a".repeat(600);
        let second = "b".repeat(600);
        handle.record(Sink::General, Level::Info, &first).unwrap();
        handle.record(Sink::General, Level::Info, &second).unwrap();
        within(handle.flush()).await.unwrap();
        let suffix = if requested.is_some() { 1 } else { 0 };
        let archived: serde_json::Value = serde_json::from_slice(
            &fs::read(dir.0.join(format!("aeternity.log.{suffix}"))).unwrap(),
        )
        .unwrap();
        assert_eq!(archived["message"], first);
        let mut changed = settings.clone();
        changed.history_layout = Some(HistoryLayout::Native);
        assert_eq!(handle.configure(changed), Err(Error::HistoryLayoutChanged));
        assert_eq!(handle.settings(), settings);
        assert!(within(owner.shutdown()).await.unwrap().joined);
        drop(handle);
        settings.history_layout = None;
        let owner = Owner::with_console(settings, limits, Box::new(Capture::default())).unwrap();
        let handle = owner.handle();
        handle
            .record(Sink::General, Level::Info, &"c".repeat(600))
            .unwrap();
        within(handle.flush()).await.unwrap();
        let archived: serde_json::Value = serde_json::from_slice(
            &fs::read(dir.0.join(format!("aeternity.log.{suffix}"))).unwrap(),
        )
        .unwrap();
        assert_eq!(archived["message"], second);
        assert!(within(owner.shutdown()).await.unwrap().joined);
    }
}
