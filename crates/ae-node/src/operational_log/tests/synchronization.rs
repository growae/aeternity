use super::*;
use ae_sync::observe::pipeline::{Log, LogDisposition};
use std::time::Duration;

type Events = Arc<Mutex<Vec<(Sink, Vec<u8>)>>>;
fn observed_outputs(
    dir: &Directory,
    limits: Limits,
    console: Box<dyn Write + Send>,
) -> (worker::Outputs, Events) {
    let mut outputs = worker::Outputs::open(&dir.0, limits, console, None).unwrap();
    let events: Events = Default::default();
    let recorded = events.clone();
    let root = dir.0.clone();
    outputs.synchronizer = Some(Box::new(move |sink, file| {
        file.sync_data()?;
        let bytes = std::fs::read(root.join(sink.filename()))?;
        lock(&recorded).push((sink, bytes));
        Ok(())
    }));
    (outputs, events)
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

#[tokio::test]
async fn default_sync_on_uses_admitted_severity_and_excludes_metrics_console_and_rate_drops() {
    let dir = Directory::new();
    let limits = Limits::default();
    let capture = Capture::default();
    let (outputs, events) = observed_outputs(&dir, limits, Box::new(capture.clone()));
    let mut settings = dir.settings();
    settings.level = Some(Level::Debug);
    let owner = Owner::start(settings, limits, outputs).unwrap();
    let h = owner.handle();
    let levels = [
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
    for level in levels {
        assert_eq!(
            h.record(
                Sink::Mining,
                level,
                "text says error but typed severity decides"
            ),
            Ok(if level == Level::None {
                Admission::Filtered
            } else {
                Admission::Accepted
            })
        );
    }
    let mut metric = h.metrics_output();
    assert_eq!(
        metric.line(b"error.\xff.metric:0|g").unwrap(),
        LogDisposition::Accepted
    );
    let mut disabled = dir.settings();
    disabled.level = Some(Level::None);
    h.configure(disabled).unwrap();
    h.set_console_log_level(Level::Debug).unwrap();
    assert_eq!(
        h.record(Sink::General, Level::Emergency, "console only"),
        Ok(Admission::Accepted)
    );
    h.set_console_log_level(Level::None).unwrap();
    assert_eq!(
        h.record(Sink::General, Level::Emergency, "filtered"),
        Ok(Admission::Filtered)
    );
    within(h.flush()).await.unwrap();
    // An ordinary flush is a written-prefix barrier, not another disk sync.
    let before_close = lock(&events).clone();
    assert_eq!(before_close.len(), 4);
    for (index, (sink, bytes)) in before_close.iter().enumerate() {
        assert_eq!(*sink, Sink::Mining);
        assert_eq!(messages(bytes).len(), 5 + index);
        let last: serde_json::Value =
            serde_json::from_str(std::str::from_utf8(bytes).unwrap().lines().last().unwrap())
                .unwrap();
        assert_eq!(last["level"], levels[4 + index].name());
    }
    assert_eq!(messages(&lock(&capture.0)), ["console only"]);
    assert!(dir.records(Sink::General).is_empty());
    assert_eq!(
        std::fs::read(dir.0.join(Sink::Metrics.filename())).unwrap(),
        b"error.\xff.metric:0|g\n"
    );
    let done = within(owner.shutdown()).await.unwrap();
    assert_eq!((done.accepted, done.written, done.filtered), (10, 10, 2));
    let all = lock(&events);
    assert_eq!(all.len(), 4 + Sink::ALL.len());
    assert_eq!(
        all[4..].iter().map(|(sink, _)| *sink).collect::<Vec<_>>(),
        Sink::ALL
    );
    drop(all);

    // Use the real output path with a fixed second, so the HWM assertion does
    // not depend on scheduler speed or a wall-clock boundary.
    let limited_dir = Directory::new();
    let (mut outputs, limited_events) =
        observed_outputs(&limited_dir, limits, Box::new(Capture::default()));
    let r = Record {
        sink: Sink::General,
        level: Level::Error,
        bytes: b"{\"message\":\"limited\"}\n".to_vec(),
        file: true,
        console: false,
        hwm: Some(50),
    };
    for n in 0..53 {
        assert_eq!(
            outputs.write_at(&r, Duration::from_secs(100)).unwrap(),
            (n < 50, n >= 50)
        );
    }
    assert_eq!(lock(&limited_events).len(), 50);
    outputs.expire_at(Duration::from_secs(101), false).unwrap();
    outputs.flush().unwrap();
    assert_eq!(
        lock(&limited_events).len(),
        50,
        "Warning rate report must not force sync"
    );
    assert_eq!(
        limited_dir.records(Sink::General).last().unwrap()["dropped"],
        3
    );
}

#[tokio::test]
async fn accepted_severity_and_final_sync_remain_owned_across_reload_and_cancelled_join() {
    let dir = Directory::new();
    let limits = Limits::default();
    let (entered, wait) = tokio::sync::oneshot::channel();
    let (release, receiver) = std::sync::mpsc::channel();
    let (close_entered, close_wait) = tokio::sync::oneshot::channel();
    let (close_release, close_receiver) = std::sync::mpsc::channel();
    let mut close_entered = Some(close_entered);
    let (mut outputs, events) = observed_outputs(
        &dir,
        limits,
        Box::new(Gate {
            entered: Some(entered),
            release: receiver,
            capture: Capture::default(),
        }),
    );
    let mut observed = outputs.synchronizer.take().unwrap();
    outputs.synchronizer = Some(Box::new(move |sink, file| {
        if sink == Sink::Metrics
            && let Some(entered) = close_entered.take()
        {
            let _ = entered.send(());
            close_receiver
                .recv_timeout(Duration::from_secs(5))
                .map_err(|_| io::ErrorKind::TimedOut)?;
        }
        observed(sink, file)
    }));
    let owner = Owner::start(dir.settings(), limits, outputs).unwrap();
    let h = owner.handle();
    h.record(Sink::General, Level::Info, "held first").unwrap();
    within(wait).await.unwrap();
    assert!(lock(&events).is_empty());
    h.record(Sink::General, Level::Info, "accepted info")
        .unwrap();
    h.record(Sink::General, Level::Error, "accepted error")
        .unwrap();
    let mut metric = h.metrics_output();
    assert_eq!(
        metric.line(b"pending:1|g").unwrap(),
        LogDisposition::Accepted
    );
    let mut configured = dir.settings();
    configured.level = Some(Level::Error);
    h.configure(configured.clone()).unwrap();
    assert_eq!(
        h.record(Sink::General, Level::Info, "later filtered"),
        Ok(Admission::Filtered)
    );
    h.record(Sink::General, Level::Critical, "later critical")
        .unwrap();
    configured.root = dir.0.join("rejected");
    assert_eq!(h.configure(configured), Err(Error::RootChanged));
    let waiter = tokio::spawn(owner.shutdown());
    within(async {
        while h.status().accepting {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert_eq!(
        h.record(Sink::General, Level::Error, "closed"),
        Err(Error::Closed)
    );
    release.send(()).unwrap();
    within(close_wait).await.unwrap();
    assert!(!h.status().joined, "final sync is still an owned operation");
    waiter.abort();
    assert!(waiter.await.unwrap_err().is_cancelled());
    assert!(!h.status().joined);
    close_release.send(()).unwrap();
    within(async {
        while !h.status().joined {
            tokio::task::yield_now().await;
        }
    })
    .await;
    let status = h.status();
    assert!(!status.running && !status.accepting);
    assert_eq!(status.failure, None);
    assert_eq!(
        (status.accepted, status.written, status.filtered),
        (5, 5, 1)
    );
    let events = lock(&events);
    let general: Vec<_> = events
        .iter()
        .filter(|(sink, _)| *sink == Sink::General)
        .map(|(_, bytes)| messages(bytes))
        .collect();
    assert_eq!(general.iter().map(Vec::len).collect::<Vec<_>>(), [3, 4, 4]);
    assert_eq!(
        general.last().unwrap(),
        &[
            "held first",
            "accepted info",
            "accepted error",
            "later critical"
        ]
    );
    assert_eq!(events.len(), 2 + Sink::ALL.len());
    assert_eq!(
        events
            .iter()
            .find(|(sink, _)| *sink == Sink::Metrics)
            .unwrap()
            .1,
        b"pending:1|g\n"
    );
}

#[tokio::test]
async fn sync_failure_reports_partial_record_once_and_settles_queued_flushes() {
    let dir = Directory::new();
    let limits = Limits::default();
    let (entered, wait) = tokio::sync::oneshot::channel();
    let (release, receiver) = std::sync::mpsc::channel();
    let (closing, close_wait) = tokio::sync::oneshot::channel();
    let (finish, finish_receive) = std::sync::mpsc::channel();
    let mut closing = Some(closing);
    let mut outputs = worker::Outputs::open(
        &dir.0,
        limits,
        Box::new(Gate {
            entered: Some(entered),
            release: receiver,
            capture: Capture::default(),
        }),
        None,
    )
    .unwrap();
    let attempts: Events = Default::default();
    let recorded = attempts.clone();
    let root = dir.0.clone();
    let mut fail = true;
    outputs.synchronizer = Some(Box::new(move |sink, file| {
        lock(&recorded).push((sink, std::fs::read(root.join(sink.filename()))?));
        if sink == Sink::Mining && std::mem::take(&mut fail) {
            return Err(io::ErrorKind::Other.into());
        }
        if sink == Sink::General
            && let Some(closing) = closing.take()
        {
            let _ = closing.send(());
            finish_receive
                .recv_timeout(Duration::from_secs(5))
                .map_err(|_| io::ErrorKind::TimedOut)?;
        }
        file.sync_data()
    }));
    let owner = Owner::start(dir.settings(), limits, outputs).unwrap();
    let h = owner.handle();
    h.record(Sink::General, Level::Info, "completed prefix")
        .unwrap();
    within(wait).await.unwrap();
    h.record(Sink::Mining, Level::Error, "written once before sync error")
        .unwrap();
    h.record(Sink::Mining, Level::Info, "unwritten queued suffix")
        .unwrap();
    let (async_send, async_reply) = tokio::sync::oneshot::channel();
    h.enqueue_flush(FlushReply::Async(async_send)).unwrap();
    let (blocking_send, blocking_reply) = std::sync::mpsc::sync_channel(1);
    h.enqueue_flush(FlushReply::Blocking(blocking_send))
        .unwrap();
    assert_eq!(h.status().queued, 4);
    release.send(()).unwrap();
    let error = Error::Io(io::ErrorKind::Other);
    within(close_wait).await.unwrap();
    assert!(h.status().running && !h.status().joined);
    assert_eq!(h.status().failure, Some(error.clone()));
    assert_eq!(
        h.record(Sink::General, Level::Info, "while failed close is held"),
        Err(Error::Closed)
    );
    finish.send(()).unwrap();
    assert_eq!(within(owner.shutdown()).await, Err(error.clone()));
    assert_eq!(within(async_reply).await.unwrap(), Err(error.clone()));
    assert_eq!(blocking_reply.try_recv().unwrap(), Err(error.clone()));
    let status = h.status();
    assert!(status.joined && !status.running && !status.accepting);
    assert_eq!(status.failure, Some(error));
    assert_eq!(
        (status.accepted, status.written, status.failed_records),
        (3, 1, 2)
    );
    assert_eq!((status.queued, status.queued_bytes), (0, 0));
    assert_eq!(dir.records(Sink::Mining).len(), 1);
    assert_eq!(
        dir.records(Sink::Mining)[0]["message"],
        "written once before sync error"
    );
    let attempts = lock(&attempts);
    assert_eq!(attempts.len(), 1 + Sink::ALL.len());
    let mining: Vec<_> = attempts
        .iter()
        .filter(|(sink, _)| *sink == Sink::Mining)
        .collect();
    assert_eq!(
        mining.len(),
        2,
        "close may synchronize the same descriptor, never rewrite it"
    );
    assert_eq!(mining[0].1, mining[1].1);
}

#[tokio::test]
async fn close_sync_error_attempts_every_file_and_keeps_written_prefix_and_join() {
    let dir = Directory::new();
    let limits = Limits::default();
    let (mut outputs, events) = observed_outputs(&dir, limits, Box::new(Capture::default()));
    let mut observed = outputs.synchronizer.take().unwrap();
    outputs.synchronizer = Some(Box::new(move |sink, file| {
        observed(sink, file)?;
        if sink == Sink::General {
            Err(io::ErrorKind::Other.into())
        } else {
            Ok(())
        }
    }));
    let owner = Owner::start(dir.settings(), limits, outputs).unwrap();
    let h = owner.handle();
    h.record(Sink::General, Level::Info, "written before close")
        .unwrap();
    let mut metrics = h.metrics_output();
    metrics.line(b"metric:2|g").unwrap();
    within(h.flush()).await.unwrap();
    assert!(lock(&events).is_empty());
    assert_eq!(
        within(owner.shutdown()).await,
        Err(Error::Io(io::ErrorKind::Other))
    );
    let status = h.status();
    assert!(status.joined && !status.running && !status.accepting);
    assert_eq!(
        (status.accepted, status.written, status.failed_records),
        (2, 2, 0)
    );
    assert_eq!(
        lock(&events)
            .iter()
            .map(|(sink, _)| *sink)
            .collect::<Vec<_>>(),
        Sink::ALL
    );
    assert_eq!(dir.records(Sink::General).len(), 1);
    assert_eq!(
        std::fs::read(dir.0.join(Sink::Metrics.filename())).unwrap(),
        b"metric:2|g\n"
    );
}
