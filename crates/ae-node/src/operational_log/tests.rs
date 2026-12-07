use super::*;
use std::{
    io::Write,
    sync::atomic::{AtomicU64, Ordering},
};

struct Directory(PathBuf);
impl Directory {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "ae-operational-log-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
    fn settings(&self) -> Settings {
        Settings {
            root: self.0.clone(),
            level: None,
            hwm: None,
        }
    }
    fn records(&self, sink: Sink) -> Vec<serde_json::Value> {
        std::fs::read_to_string(self.0.join(sink.filename()))
            .unwrap()
            .lines()
            .map(|v| serde_json::from_str(v).unwrap())
            .collect()
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
#[derive(Clone, Default)]
struct Capture(Arc<Mutex<Vec<u8>>>);
impl Write for Capture {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        lock(&self.0).extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
async fn within<T>(future: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(std::time::Duration::from_secs(5), future)
        .await
        .unwrap()
}
#[tokio::test]
async fn default_backend_levels_and_explicit_filter_are_real_named_files_without_metric_capture() {
    let dir = Directory::new();
    let capture = Capture::default();
    let owner =
        Owner::with_console(dir.settings(), Limits::default(), Box::new(capture.clone())).unwrap();
    let handle = owner.handle();
    for sink in Sink::ALL {
        assert_eq!(
            handle.record(sink, Level::Debug, "debug"),
            Ok(if sink.default_level() == Level::Debug {
                Admission::Accepted
            } else {
                Admission::Filtered
            })
        );
        assert_eq!(
            handle.record(sink, Level::Info, "info"),
            Ok(Admission::Accepted)
        );
    }
    within(handle.flush()).await.unwrap();
    for sink in Sink::ALL {
        let records = dir.records(sink);
        assert_eq!(
            records.len(),
            if sink.default_level() == Level::Debug {
                2
            } else {
                1
            }
        );
        assert!(records.iter().all(|v| v["sink"] == sink.filename()));
    }
    assert!(!dir.0.join("aeternity_metrics.log").exists());
    let console = String::from_utf8(lock(&capture.0).clone()).unwrap();
    let console: Vec<serde_json::Value> = console
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect();
    assert_eq!(console.len(), 3);
    assert!(console.iter().all(|v| v["level"] == "info"));
    let mut next = dir.settings();
    next.level = Some(Level::None);
    handle.configure(next).unwrap();
    for sink in Sink::ALL {
        assert_eq!(
            handle.record(sink, Level::Emergency, "disabled"),
            Ok(Admission::Filtered)
        );
    }
    let done = within(owner.shutdown()).await.unwrap();
    assert!(done.joined && !done.running && !done.accepting);
    assert_eq!((done.accepted, done.written, done.filtered), (9, 9, 9));
    assert_eq!(
        handle.record(Sink::General, Level::Info, "closed"),
        Err(Error::Closed)
    );
}
struct Gate {
    entered: Option<tokio::sync::oneshot::Sender<()>>,
    release: std::sync::mpsc::Receiver<()>,
    capture: Capture,
}
impl Write for Gate {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if let Some(entered) = self.entered.take() {
            let _ = entered.send(());
            self.release
                .recv_timeout(std::time::Duration::from_secs(5))
                .map_err(|_| io::ErrorKind::TimedOut)?;
        }
        self.capture.write(bytes)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.capture.flush()
    }
}
#[tokio::test]
async fn accepted_prefix_survives_policy_reload_and_slow_console_queue_stays_bounded() {
    let dir = Directory::new();
    let (entered, wait) = tokio::sync::oneshot::channel();
    let (release, receiver) = std::sync::mpsc::channel();
    let capture = Capture::default();
    let limits = Limits {
        records: 2,
        ..Limits::default()
    };
    let owner = Owner::with_console(
        dir.settings(),
        limits,
        Box::new(Gate {
            entered: Some(entered),
            release: receiver,
            capture: capture.clone(),
        }),
    )
    .unwrap();
    let h = owner.handle();
    h.record(Sink::General, Level::Info, "in progress").unwrap();
    within(wait).await.unwrap();
    h.record(Sink::General, Level::Info, "accepted before reload")
        .unwrap();
    let mut next = dir.settings();
    next.level = Some(Level::Error);
    h.configure(next.clone()).unwrap();
    assert_eq!(
        h.record(Sink::General, Level::Info, "filtered after reload"),
        Ok(Admission::Filtered)
    );
    h.record(Sink::General, Level::Error, "accepted after reload")
        .unwrap();
    assert_eq!(
        h.record(Sink::General, Level::Error, "queue full"),
        Err(Error::Full)
    );
    assert_eq!(h.status().queued, 2);
    let before = h.settings();
    next.root = dir.0.join("another");
    assert_eq!(h.configure(next), Err(Error::RootChanged));
    assert_eq!(h.settings(), before);
    assert!(!dir.0.join("another").exists());
    // Shutdown closes admission but owns the worker until the ordinary output
    // writer finishes. Accepted records retain their pre-reload disposition.
    let closed = owner.shutdown();
    tokio::pin!(closed);
    tokio::select! { biased; result=closed.as_mut()=>panic!("joined held writer: {result:?}"), _=tokio::task::yield_now()=>() }
    assert_eq!(
        h.record(Sink::General, Level::Error, "after close"),
        Err(Error::Closed)
    );
    assert!(!h.status().joined);
    release.send(()).unwrap();
    let done = within(closed).await.unwrap();
    assert_eq!((done.accepted, done.written, done.queue_dropped), (3, 3, 1));
    assert_eq!(
        dir.records(Sink::General)
            .iter()
            .map(|v| v["message"].as_str().unwrap())
            .collect::<Vec<_>>(),
        [
            "in progress",
            "accepted before reload",
            "accepted after reload"
        ]
    );
    assert_eq!(
        String::from_utf8(lock(&capture.0).clone())
            .unwrap()
            .lines()
            .count(),
        3
    );
}
#[tokio::test]
async fn append_and_size_rotation_keep_owned_files_bounded_and_flush_on_close() {
    let dir = Directory::new();
    let limits = Limits {
        file_bytes: 1024,
        record_bytes: 1024,
        console: false,
        ..Limits::default()
    };
    for generation in 0..2 {
        let owner = Owner::open(dir.settings(), limits).unwrap();
        let h = owner.handle();
        for n in 0..15 {
            h.record(
                Sink::Mining,
                Level::Info,
                &format!("{generation}:{n}:{}", "x".repeat(300)),
            )
            .unwrap();
        }
        assert_eq!(within(owner.shutdown()).await.unwrap().written, 15);
    }
    let current = dir.records(Sink::Mining);
    assert!(
        current.last().unwrap()["message"]
            .as_str()
            .unwrap()
            .starts_with("1:14:")
    );
    for suffix in ["", ".1", ".2", ".3"] {
        let path = dir.0.join(format!("{}{suffix}", Sink::Mining.filename()));
        assert!(std::fs::metadata(&path).unwrap().len() <= 1024);
        assert!(
            std::fs::read_to_string(path)
                .unwrap()
                .lines()
                .all(|v| serde_json::from_str::<serde_json::Value>(v).is_ok())
        );
    }
    assert!(
        !dir.0
            .join(format!("{}.4", Sink::Mining.filename()))
            .exists()
    );
}
struct Broken;
impl Write for Broken {
    fn write(&mut self, _: &[u8]) -> io::Result<usize> {
        Err(io::ErrorKind::BrokenPipe.into())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
#[tokio::test]
async fn output_failure_is_visible_and_closed_worker_remains_owned_through_join() {
    let dir = Directory::new();
    let owner = Owner::with_console(dir.settings(), Limits::default(), Box::new(Broken)).unwrap();
    let h = owner.handle();
    h.record(Sink::General, Level::Info, "console unavailable")
        .unwrap();
    within(async {
        while h.status().running {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert_eq!(
        h.status().failure,
        Some(Error::Io(io::ErrorKind::BrokenPipe))
    );
    assert_eq!(h.status().failed_records, 1);
    assert!(!h.status().accepting);
    assert!(!h.status().joined);
    assert_eq!(
        within(owner.shutdown()).await,
        Err(Error::Io(io::ErrorKind::BrokenPipe))
    );
    assert!(h.status().joined);
    // The file write precedes console I/O; this is explicitly a partially
    // written failed record, never a replay request for an accepted message.
    assert_eq!(dir.records(Sink::General).len(), 1);
}
#[test]
fn general_file_rate_uses_actual_write_path_and_console_and_named_sinks_are_independent() {
    let dir = Directory::new();
    let capture = Capture::default();
    let mut outputs =
        worker::Outputs::open(&dir.0, Limits::default(), Box::new(capture.clone())).unwrap();
    let mut record = Record {
        sink: Sink::General,
        bytes: b"{\"message\":\"record\"}\n".to_vec(),
        file: true,
        console: true,
        hwm: Some(50),
    };
    let at = std::time::Duration::from_secs(123);
    for i in 0..53 {
        assert_eq!(outputs.write_at(&record, at).unwrap(), (true, i >= 50));
    }
    record.sink = Sink::Mining;
    record.console = false;
    for _ in 0..53 {
        assert_eq!(outputs.write_at(&record, at).unwrap(), (true, false));
    }
    outputs
        .expire_at(std::time::Duration::from_secs(124), false)
        .unwrap();
    outputs.flush().unwrap();
    let general = dir.records(Sink::General);
    assert_eq!(general.len(), 51);
    assert_eq!(general.last().unwrap()["dropped"], 3);
    assert_eq!(dir.records(Sink::Mining).len(), 53);
    assert_eq!(
        String::from_utf8(lock(&capture.0).clone())
            .unwrap()
            .lines()
            .count(),
        53
    );
    record.sink = Sink::General;
    assert_eq!(
        outputs
            .write_at(&record, std::time::Duration::from_secs(124))
            .unwrap(),
        (true, false)
    );
}
#[tokio::test]
async fn cancelled_close_wait_keeps_actual_join_owned_until_accepted_output_finishes() {
    let dir = Directory::new();
    let (entered, wait) = tokio::sync::oneshot::channel();
    let (release, receiver) = std::sync::mpsc::channel();
    let owner = Owner::with_console(
        dir.settings(),
        Limits::default(),
        Box::new(Gate {
            entered: Some(entered),
            release: receiver,
            capture: Capture::default(),
        }),
    )
    .unwrap();
    let h = owner.handle();
    h.record(Sink::General, Level::Info, "owned output")
        .unwrap();
    within(wait).await.unwrap();
    let waiter = tokio::spawn(owner.shutdown());
    within(async {
        while h.status().accepting {
            tokio::task::yield_now().await;
        }
    })
    .await;
    waiter.abort();
    assert!(waiter.await.unwrap_err().is_cancelled());
    assert!(!h.status().joined);
    release.send(()).unwrap();
    within(async {
        while !h.status().joined {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert_eq!(h.status().written, 1);
    assert_eq!(dir.records(Sink::General).len(), 1);
}

#[tokio::test]
async fn console_level_returns_previous_and_preserves_files_database_and_accepted_prefix() {
    let dir = Directory::new();
    let (entered, wait) = tokio::sync::oneshot::channel();
    let (release, receiver) = std::sync::mpsc::channel();
    let capture = Capture::default();
    let owner = Owner::with_console(
        dir.settings(),
        Limits::default(),
        Box::new(Gate {
            entered: Some(entered),
            release: receiver,
            capture: capture.clone(),
        }),
    )
    .unwrap();
    let h = owner.handle();
    h.record(Sink::General, Level::Info, "writing").unwrap();
    within(wait).await.unwrap();
    // These accepted records cannot reach the held console before its policy
    // changes, so their later presence proves admission-time policy custody.
    h.record(Sink::General, Level::Info, "general before")
        .unwrap();
    h.record(Sink::Sync, Level::Info, "sync before").unwrap();
    assert_eq!(h.set_console_log_level(Level::Error), Ok(Level::Info));
    assert_eq!(h.settings(), dir.settings());
    for (sink, level, message) in [
        (Sink::General, Level::Info, "general file only"),
        (Sink::Sync, Level::Info, "sync file only"),
        (Sink::Database, Level::Info, "database still info"),
        (Sink::General, Level::Error, "general error"),
        (Sink::Sync, Level::Error, "sync error"),
    ] {
        assert_eq!(h.record(sink, level, message), Ok(Admission::Accepted));
    }
    assert_eq!(h.set_console_log_level(Level::Debug), Ok(Level::Error));
    h.record(Sink::General, Level::Debug, "general debug")
        .unwrap();
    h.record(Sink::Sync, Level::Debug, "sync debug").unwrap();
    assert_eq!(
        h.record(
            Sink::Database,
            Level::Debug,
            "database debug stays filtered"
        ),
        Ok(Admission::Filtered)
    );
    assert_eq!(h.set_console_log_level(Level::None), Ok(Level::Debug));
    h.record(Sink::General, Level::Emergency, "general console off")
        .unwrap();
    h.record(Sink::Sync, Level::Emergency, "sync console off")
        .unwrap();
    h.record(Sink::Database, Level::Info, "database console stays on")
        .unwrap();
    release.send(()).unwrap();
    within(h.flush()).await.unwrap();
    let messages = |records: Vec<serde_json::Value>| {
        records
            .into_iter()
            .map(|v| v["message"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>()
    };
    let console_records = || {
        String::from_utf8(lock(&capture.0).clone())
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        messages(console_records()),
        [
            "writing",
            "general before",
            "sync before",
            "database still info",
            "general error",
            "sync error",
            "general debug",
            "sync debug",
            "database console stays on",
        ]
    );
    assert_eq!(
        messages(dir.records(Sink::General)),
        [
            "writing",
            "general before",
            "general file only",
            "general error",
            "general debug",
            "general console off",
        ]
    );
    assert_eq!(
        messages(dir.records(Sink::Sync)),
        [
            "sync before",
            "sync file only",
            "sync error",
            "sync debug",
            "sync console off",
        ]
    );
    assert_eq!(
        messages(dir.records(Sink::Database)),
        ["database still info", "database console stays on"]
    );
    for sink in [Sink::Mining, Sink::Pow, Sink::Stratum] {
        assert!(dir.records(sink).is_empty());
    }
    // Rejected configuration cannot reset this console-only override.
    let mut rejected = dir.settings();
    rejected.root = dir.0.join("other");
    rejected.level = Some(Level::Debug);
    assert_eq!(h.configure(rejected), Err(Error::RootChanged));
    assert_eq!(h.set_console_log_level(Level::None), Ok(Level::None));
    assert_eq!(h.settings(), dir.settings());
    // Captured-snapshot reload deliberately replaces temporary overrides. Its
    // absent level restores the declared Rust default, not native warm state.
    let mut configured = dir.settings();
    configured.level = Some(Level::Warning);
    h.configure(configured).unwrap();
    assert_eq!(h.set_console_log_level(Level::Warning), Ok(Level::Warning));
    for sink in [Sink::General, Sink::Sync, Sink::Database] {
        assert_eq!(
            h.record(sink, Level::Info, "globally filtered"),
            Ok(Admission::Filtered)
        );
    }
    h.configure(dir.settings()).unwrap();
    assert_eq!(h.set_console_log_level(Level::Info), Ok(Level::Info));
    for (sink, message) in [
        (Sink::General, "general default restored"),
        (Sink::Sync, "sync default restored"),
        (Sink::Database, "database default restored"),
    ] {
        assert_eq!(
            h.record(sink, Level::Info, message),
            Ok(Admission::Accepted)
        );
    }
    let done = within(owner.shutdown()).await.unwrap();
    assert!(done.joined && !done.running && !done.accepting);
    assert_eq!((done.accepted, done.written, done.filtered), (16, 16, 4));
    let console = messages(console_records());
    assert_eq!(console.len(), 12);
    assert_eq!(
        &console[9..],
        [
            "general default restored",
            "sync default restored",
            "database default restored"
        ]
    );
    assert_eq!(h.set_console_log_level(Level::Debug), Err(Error::Closed));
}
