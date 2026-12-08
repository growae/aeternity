use super::super::calendar;
use super::*;
use ae_sync::observe::pipeline::Log;
use std::time::{Duration, Instant};

struct State {
    elapsed: u64,
    civil: Result<(u8, u8, u8), ClockError>,
    samples: usize,
}
#[derive(Clone)]
struct Manual {
    origin: Instant,
    state: Arc<Mutex<State>>,
}
impl Manual {
    fn new(civil: Result<(u8, u8, u8), ClockError>) -> Self {
        Self {
            origin: Instant::now(),
            state: Arc::new(Mutex::new(State {
                elapsed: 0,
                civil,
                samples: 0,
            })),
        }
    }
    fn advance(&self, handle: &Handle, seconds: u64, civil: Result<(u8, u8, u8), ClockError>) {
        {
            let mut state = lock(&self.state);
            state.elapsed += seconds;
            state.civil = civil;
        }
        handle.0.wake.notify_all();
    }
    fn samples(&self) -> usize {
        lock(&self.state).samples
    }
    async fn observed(&self, expected: usize) {
        within(async {
            while self.samples() < expected {
                tokio::task::yield_now().await;
            }
        })
        .await;
        assert_eq!(self.samples(), expected);
    }
}
impl calendar::Clock for Manual {
    fn now(&self) -> Instant {
        self.origin
            .checked_add(Duration::from_secs(lock(&self.state).elapsed))
            .unwrap()
    }
    fn civil(&self) -> Result<(u8, u8, u8), ClockError> {
        let mut state = lock(&self.state);
        state.samples += 1;
        state.civil
    }
}
fn outputs(
    dir: &Directory,
    limits: Limits,
    clock: &Manual,
    console: Box<dyn Write + Send>,
) -> worker::Outputs {
    worker::Outputs::open_with_clock(&dir.0, limits, console, Box::new(clock.clone()), None)
        .unwrap()
}
fn read(dir: &Directory, sink: Sink, suffix: &str) -> Vec<u8> {
    std::fs::read(dir.0.join(format!("{}{suffix}", sink.filename()))).unwrap()
}

#[tokio::test]
async fn quiet_daily_timer_rotates_empty_disabled_files_with_bounded_history_and_joins() {
    let dir = Directory::new();
    let clock = Manual::new(Ok((23, 59, 59)));
    let limits = Limits::default();
    let mut settings = dir.settings();
    settings.level = Some(Level::None);
    let owner = Owner::start(
        settings,
        limits,
        outputs(&dir, limits, &clock, Box::new(Capture::default())),
    )
    .unwrap();
    let h = owner.handle();
    assert_eq!(
        h.record(Sink::General, Level::Emergency, "filtered"),
        Ok(Admission::Filtered)
    );
    // No record or flush triggers a timer event. Each sample acknowledgement
    // proves rotation already happened; a subsequent flush is only a barrier
    // for completed rearm before the next controlled clock advance.
    for day in 1..=12 {
        clock.advance(&h, if day == 1 { 1 } else { 86_400 }, Ok((0, 0, 0)));
        clock.observed(day + 1).await;
        within(h.flush()).await.unwrap();
        for sink in Sink::ALL {
            assert!(read(&dir, sink, "").is_empty());
            assert!(read(&dir, sink, ".0").is_empty());
        }
    }
    for sink in Sink::ALL {
        let backups = if sink == Sink::General { 10 } else { 3 };
        for n in 0..backups {
            assert!(read(&dir, sink, &format!(".{n}")).is_empty());
        }
        assert!(
            !dir.0
                .join(format!("{}.{}", sink.filename(), backups))
                .exists()
        );
        assert!(dir.0.join(format!("{}.0", sink.filename())).exists());
    }
    let done = within(owner.shutdown()).await.unwrap();
    assert!(done.joined && !done.running && !done.accepting);
    assert_eq!((done.accepted, done.written, done.filtered), (0, 0, 1));
    clock.advance(&h, 86_400, Ok((0, 0, 0)));
    assert_eq!(
        clock.samples(),
        13,
        "joined owner leaves no independent timer task"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn daily_deadline_survives_size_rotation_reload_and_external_file_refresh() {
    let dir = Directory::new();
    let clock = Manual::new(Ok((23, 59, 50)));
    let limits = Limits {
        file_bytes: 1024,
        record_bytes: 1024,
        console: false,
        ..Limits::default()
    };
    let owner = Owner::start(
        dir.settings(),
        limits,
        outputs(&dir, limits, &clock, Box::new(Capture::default())),
    )
    .unwrap();
    let h = owner.handle();
    h.record(Sink::General, Level::Info, "before midnight")
        .unwrap();
    for n in 0..2 {
        h.record(
            Sink::Mining,
            Level::Info,
            &format!("{n}:{}", "x".repeat(600)),
        )
        .unwrap();
    }
    let mut metrics = h.metrics_output();
    metrics.line(b"raw:1|g").unwrap();
    within(h.flush()).await.unwrap();
    let size_history = read(&dir, Sink::Mining, ".0");
    assert!(!size_history.is_empty());
    assert_eq!(
        clock.samples(),
        1,
        "size rotation must not rearm the daily timer"
    );
    let sync = dir.0.join(Sink::Sync.filename());
    let retired = dir.0.join("operator-retired.log");
    std::fs::rename(&sync, &retired).unwrap();
    std::fs::write(&sync, b"operator prefix\n").unwrap();
    let mut configured = dir.settings();
    configured.level = Some(Level::Error);
    h.configure(configured.clone()).unwrap();
    h.record(Sink::Sync, Level::Error, "after external replacement")
        .unwrap();
    configured.root = dir.0.join("rejected");
    assert_eq!(h.configure(configured), Err(Error::RootChanged));
    h.configure(dir.settings()).unwrap();
    clock.advance(&h, 9, Ok((12, 0, 0)));
    within(h.flush()).await.unwrap();
    assert_eq!(
        clock.samples(),
        1,
        "new wall time and reload do not alter armed deadline"
    );
    assert!(std::fs::read(retired).unwrap().is_empty());
    let before: Vec<_> = Sink::ALL
        .iter()
        .map(|sink| (*sink, read(&dir, *sink, "")))
        .collect();
    clock.advance(&h, 1, Ok((12, 0, 0)));
    clock.observed(2).await;
    for (sink, bytes) in before {
        assert_eq!(read(&dir, sink, ".0"), bytes);
        assert!(read(&dir, sink, "").is_empty());
    }
    assert_eq!(read(&dir, Sink::Mining, ".1"), size_history);
    h.record(Sink::Mining, Level::Info, "after daily rotation")
        .unwrap();
    metrics.line(b"raw:2|g").unwrap();
    within(h.flush()).await.unwrap();
    clock.advance(&h, 43_199, Ok((23, 59, 59)));
    within(h.flush()).await.unwrap();
    assert_eq!(clock.samples(), 2);
    assert_eq!(read(&dir, Sink::Metrics, ""), b"raw:2|g\n");
    let done = within(owner.shutdown()).await.unwrap();
    assert!(done.joined && done.failure.is_none());
    assert_eq!((done.accepted, done.written), (7, 7));
}

#[tokio::test]
async fn unavailable_initial_and_rearm_clock_are_visible_without_utc_or_prefix_replay() {
    let dir = Directory::new();
    let limits = Limits::default();
    let child = dir.0.join("not-created");
    let missing = Manual::new(Err(ClockError::LocalOffset));
    let failed = worker::Outputs::open_with_clock(
        &child,
        limits,
        Box::new(Capture::default()),
        Box::new(missing.clone()),
        None,
    );
    assert!(matches!(failed, Err(Error::Clock(ClockError::LocalOffset))));
    assert_eq!(missing.samples(), 1);
    assert!(!child.exists());

    let clock = Manual::new(Ok((23, 59, 59)));
    let (entered, wait) = tokio::sync::oneshot::channel();
    let (release, receiver) = std::sync::mpsc::channel();
    let owned = outputs(
        &dir,
        limits,
        &clock,
        Box::new(Gate {
            entered: Some(entered),
            release: receiver,
            capture: Capture::default(),
        }),
    );
    let owner = Owner::start(dir.settings(), limits, owned).unwrap();
    let h = owner.handle();
    h.record(Sink::General, Level::Info, "completed before clock refusal")
        .unwrap();
    within(wait).await.unwrap();
    h.record(Sink::Mining, Level::Info, "queued suffix")
        .unwrap();
    let (send, reply) = tokio::sync::oneshot::channel();
    h.enqueue_flush(FlushReply::Async(send)).unwrap();
    clock.advance(&h, 1, Err(ClockError::LocalOffset));
    release.send(()).unwrap();
    within(async {
        while h.status().running {
            tokio::task::yield_now().await;
        }
    })
    .await;
    let error = Error::Clock(ClockError::LocalOffset);
    assert_eq!(within(reply).await.unwrap(), Err(error.clone()));
    assert_eq!(within(owner.shutdown()).await, Err(error.clone()));
    let status = h.status();
    assert!(status.joined && !status.running && !status.accepting);
    assert_eq!(status.failure, Some(error));
    assert_eq!(
        (status.accepted, status.written, status.failed_records),
        (2, 1, 1)
    );
    assert_eq!((status.queued, status.queued_bytes), (0, 0));
    assert_eq!(clock.samples(), 2);
    let first: serde_json::Value =
        serde_json::from_slice(&read(&dir, Sink::General, ".0")).unwrap();
    assert_eq!(first["message"], "completed before clock refusal");
    assert!(read(&dir, Sink::General, "").is_empty());
    assert!(read(&dir, Sink::Mining, "").is_empty());
    assert!(read(&dir, Sink::Mining, ".0").is_empty());
}

#[tokio::test]
async fn cancelled_shutdown_keeps_in_progress_daily_rotation_and_accepted_suffix_owned() {
    let dir = Directory::new();
    let limits = Limits::default();
    let clock = Manual::new(Ok((23, 59, 59)));
    let mut owned = outputs(&dir, limits, &clock, Box::new(Capture::default()));
    let (entered, wait) = tokio::sync::oneshot::channel();
    let (release, receiver) = std::sync::mpsc::channel();
    let mut entered = Some(entered);
    owned.rotator = Some(Box::new(move |sink, file| {
        if sink == Sink::General
            && let Some(entered) = entered.take()
        {
            let _ = entered.send(());
            receiver
                .recv_timeout(Duration::from_secs(5))
                .map_err(|_| io::ErrorKind::TimedOut)?;
        }
        file.rotate_now()
    }));
    let owner = Owner::start(dir.settings(), limits, owned).unwrap();
    let h = owner.handle();
    h.record(Sink::General, Level::Info, "before owned rotation")
        .unwrap();
    within(h.flush()).await.unwrap();
    clock.advance(&h, 1, Ok((0, 0, 0)));
    within(wait).await.unwrap();
    h.record(Sink::General, Level::Info, "accepted during owned rotation")
        .unwrap();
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
    assert_eq!(
        h.record(Sink::General, Level::Info, "closed"),
        Err(Error::Closed)
    );
    release.send(()).unwrap();
    within(async {
        while !h.status().joined {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(h.status().failure.is_none());
    assert_eq!((h.status().accepted, h.status().written), (2, 2));
    let old: serde_json::Value = serde_json::from_slice(&read(&dir, Sink::General, ".0")).unwrap();
    assert_eq!(old["message"], "before owned rotation");
    assert_eq!(
        dir.records(Sink::General)[0]["message"],
        "accepted during owned rotation"
    );
    assert_eq!(dir.records(Sink::General).len(), 1);
    assert_eq!(clock.samples(), 2);
    clock.advance(&h, 86_400, Ok((0, 0, 0)));
    assert_eq!(clock.samples(), 2);
}

#[tokio::test]
async fn daily_rotation_error_attempts_other_files_and_preserves_first_error_and_prefix() {
    let dir = Directory::new();
    let limits = Limits::default();
    let clock = Manual::new(Ok((23, 59, 59)));
    let (entered, wait) = tokio::sync::oneshot::channel();
    let (release, receiver) = std::sync::mpsc::channel();
    let mut owned = outputs(
        &dir,
        limits,
        &clock,
        Box::new(Gate {
            entered: Some(entered),
            release: receiver,
            capture: Capture::default(),
        }),
    );
    let attempts = Arc::new(Mutex::new(Vec::new()));
    let recorded = attempts.clone();
    owned.rotator = Some(Box::new(move |sink, file| {
        lock(&recorded).push(sink);
        match sink {
            Sink::General => Err(io::ErrorKind::Other.into()),
            Sink::Sync => Err(io::ErrorKind::BrokenPipe.into()),
            _ => file.rotate_now(),
        }
    }));
    let owner = Owner::start(dir.settings(), limits, owned).unwrap();
    let h = owner.handle();
    h.record(Sink::General, Level::Info, "completed prefix")
        .unwrap();
    within(wait).await.unwrap();
    h.record(Sink::Mining, Level::Info, "must remain unwritten")
        .unwrap();
    clock.advance(&h, 1, Ok((0, 0, 0)));
    release.send(()).unwrap();
    within(async {
        while h.status().running {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert_eq!(
        within(owner.shutdown()).await,
        Err(Error::Io(io::ErrorKind::Other))
    );
    assert_eq!(*lock(&attempts), Sink::ALL);
    assert_eq!(
        clock.samples(),
        1,
        "failed event cannot be silently rearmed"
    );
    let status = h.status();
    assert!(status.joined && !status.running && !status.accepting);
    assert_eq!(
        (status.accepted, status.written, status.failed_records),
        (2, 1, 1)
    );
    assert_eq!(dir.records(Sink::General)[0]["message"], "completed prefix");
    assert!(!dir.0.join("aeternity.log.0").exists());
    assert!(read(&dir, Sink::Mining, "").is_empty());
    assert!(read(&dir, Sink::Mining, ".0").is_empty());
    assert!(read(&dir, Sink::Metrics, ".0").is_empty());
}
