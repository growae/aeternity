use super::*;
use ae_sync::{
    chain::sync::{
        lifecycle,
        metrics::{Log, Task},
    },
    events::{self, Delivery, Record},
};

fn task(pending: Vec<usize>) -> Log {
    Log::Task(Task {
        task: lifecycle::Task {
            id: 7,
            target: 10,
            suspect: false,
        },
        pool: 12,
        got: 3,
        adding: 2,
        pending,
        workers: 1,
    })
}
async fn records(values: Vec<Log>) -> Vec<Arc<Record<Log>>> {
    // Typed test-owned events exercise the adapter and actual retained feed.
    // The separate release case proves the real periodic sync producer.
    let (channel, feed) = events::channel(Default::default()).unwrap();
    let mut sub = feed.subscribe(None).unwrap();
    for value in values {
        channel.publish(value).unwrap();
    }
    drop(channel);
    let mut out = Vec::new();
    while let Some(Delivery::Event(record)) = sub.recv().await {
        out.push(record);
    }
    out
}

#[tokio::test]
async fn sync_records_preserve_progress_task_order_and_policy_at_admission() {
    let events = records(vec![
        Log::Progress(12.34567),
        task(vec![]),
        task(vec![2, 3, 4]),
    ])
    .await;
    let dir = Directory::new();
    let capture = Capture::default();
    let owner =
        Owner::with_console(dir.settings(), Limits::default(), Box::new(capture.clone())).unwrap();
    let log = owner.handle();
    let output = log.sync_output();
    for record in &events {
        output.record(record);
    }
    let mut settings = dir.settings();
    settings.level = Some(Level::Error);
    log.configure(settings).unwrap();
    output.record(&events[0]);
    let done = within(owner.shutdown()).await.unwrap();
    assert!(done.joined && !done.accepting);
    assert_eq!((done.accepted, done.written, done.filtered), (3, 3, 1));
    let rows = dir.records(Sink::Sync);
    let expected = [
        "Sync progress: 12.3457% sequence=1",
        "SyncTask (7): Pool: size 12 (got 3), Add: size 2, Pending: none, Workers: 1 sequence=2",
        "SyncTask (7): Pool: size 12 (got 3), Add: size 2, Pending: [2,3] + 4, Workers: 1 sequence=3",
    ];
    for ((row, text), event) in rows.iter().zip(expected).zip(&events) {
        assert_eq!(row["sink"], Sink::Sync.filename());
        assert_eq!(row["level"], "info");
        assert_eq!(row["message"], text);
        assert_eq!(
            text,
            format!(
                "{} sequence={}",
                event.event.text(),
                event.cursor.sequence()
            )
        );
    }
    assert_eq!(rows.len(), 3);
    assert_eq!(
        *lock(&capture.0),
        std::fs::read(dir.0.join(Sink::Sync.filename())).unwrap()
    );
    assert!(dir.records(Sink::General).is_empty());
    assert!(dir.records(Sink::Database).is_empty());
}

#[tokio::test]
async fn bounded_sync_text_and_real_feed_gap_never_admit_partial_tasks() {
    let dir = Directory::new();
    let owner = Owner::open(
        dir.settings(),
        Limits {
            console: false,
            record_bytes: 1024,
            ..Limits::default()
        },
    )
    .unwrap();
    let log = owner.handle();
    let output = log.sync_output();
    let events = records(vec![task(vec![usize::MAX; 1024])]).await;
    let before = log.status().accepted;
    assert_eq!(
        super::super::sync::record(&log, &events[0]),
        Err(Error::RecordTooLarge)
    );
    output.record(&events[0]);
    assert_eq!(log.status().accepted, before);
    let (channel, feed) = events::channel(events::Config {
        records: 1,
        ..Default::default()
    })
    .unwrap();
    let mut sub = feed.subscribe(None).unwrap();
    channel.publish(Log::Progress(0.0)).unwrap();
    channel.publish(task(vec![])).unwrap();
    channel.publish(Log::Progress(50.0)).unwrap();
    let Some(Delivery::Gap { missed }) = sub.recv().await else {
        panic!("real bounded history gap")
    };
    assert_eq!(missed, 2);
    output.gap(missed);
    let Some(Delivery::Event(event)) = sub.recv().await else {
        panic!("retained status")
    };
    output.record(&event);
    drop(channel);
    assert!(sub.recv().await.is_none());
    assert_eq!(sub.cursor().sequence(), 3);
    let done = within(owner.shutdown()).await.unwrap();
    assert_eq!((done.accepted, done.written), (2, 2));
    let rows = dir.records(Sink::Sync);
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["level"], "warning");
    assert_eq!(rows[0]["message"], "Sync history_gap: missed=2");
    assert_eq!(rows[1]["message"], "Sync progress: 50.0000% sequence=3");
    assert_eq!(feed.info().sequence, 3);
}

#[tokio::test]
async fn sync_admission_retains_only_accepted_prefix_across_full_close_and_io_failure() {
    let events = records(vec![
        Log::Progress(0.0),
        task(vec![]),
        Log::Progress(50.0),
        task(vec![1]),
    ])
    .await;
    let dir = Directory::new();
    let (entered, wait) = tokio::sync::oneshot::channel();
    let (release, receiver) = std::sync::mpsc::channel();
    let owner = Owner::with_console(
        dir.settings(),
        Limits {
            records: 1,
            ..Default::default()
        },
        Box::new(Gate {
            entered: Some(entered),
            release: receiver,
            capture: Capture::default(),
        }),
    )
    .unwrap();
    let log = owner.handle();
    let output = log.sync_output();
    output.record(&events[0]);
    within(wait).await.unwrap();
    output.record(&events[1]);
    output.record(&events[2]);
    assert_eq!((log.status().queued, log.status().queue_dropped), (1, 1));
    let close = owner.shutdown();
    tokio::pin!(close);
    tokio::select! { biased;
        result = close.as_mut() => panic!("joined held console: {result:?}"),
        _ = tokio::task::yield_now() => (),
    }
    output.record(&events[3]);
    assert!(!log.status().joined && !log.status().accepting);
    release.send(()).unwrap();
    let done = within(close).await.unwrap();
    assert_eq!((done.accepted, done.written, done.queue_dropped), (2, 2, 1));
    assert_eq!(
        dir.records(Sink::Sync)
            .iter()
            .map(|r| r["message"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>(),
        events[..2]
            .iter()
            .map(|r| format!("{} sequence={}", r.event.text(), r.cursor.sequence()))
            .collect::<Vec<_>>()
    );

    let broken = Directory::new();
    let owner =
        Owner::with_console(broken.settings(), Limits::default(), Box::new(Broken)).unwrap();
    let log = owner.handle();
    let output = log.sync_output();
    output.record(&events[0]);
    within(async {
        while log.status().running {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert_eq!(
        log.status().failure,
        Some(Error::Io(io::ErrorKind::BrokenPipe))
    );
    for event in &events[1..] {
        output.record(event);
    }
    assert_eq!(log.status().accepted, 1);
    assert_eq!(
        within(owner.shutdown()).await.unwrap_err(),
        Error::Io(io::ErrorKind::BrokenPipe)
    );
    assert!(log.status().joined);
    // The file prefix can precede a failed console write. No replay or
    // atomic-all-sinks durability guarantee is inferred from admission.
    assert_eq!(broken.records(Sink::Sync).len(), 1);
}

#[tokio::test]
async fn received_orphans_use_original_general_log_and_live_info_filter() {
    use ae_types::Hash256;
    let dir = Directory::new();
    let owner = Owner::with_console(
        dir.settings(),
        Limits::default(),
        Box::new(Capture::default()),
    )
    .unwrap();
    let log = owner.handle();
    let output = log.orphan_output();
    output(Hash256(std::array::from_fn(|i| i as u8)));
    output(Hash256::ZERO);
    let mut mixed = [0; 32];
    mixed[..4].copy_from_slice(&[0, 9, 10, 255]);
    mixed[28..].copy_from_slice(&[99, 100, 254, 255]);
    output(Hash256(mixed));
    let mut settings = dir.settings();
    settings.level = Some(Level::Error);
    log.configure(settings).unwrap();
    output(Hash256::ZERO);
    let done = within(owner.shutdown()).await.unwrap();
    assert!(done.joined && !done.accepting);
    assert_eq!((done.accepted, done.written, done.filtered), (3, 3, 1));
    let rows = dir.records(Sink::General);
    let expected = [
        "Couldn't insert received block ({not_attached_to_chain, <<0,1,2,3,...,28,29,30,31>>})",
        "Couldn't insert received block ({not_attached_to_chain, <<0,0,0,0,...,0,0,0,0>>})",
        "Couldn't insert received block ({not_attached_to_chain, <<0,9,10,255,...,99,100,254,255>>})",
    ];
    assert_eq!(rows.len(), expected.len());
    for (row, text) in rows.iter().zip(expected) {
        assert_eq!(row["sink"], Sink::General.filename());
        assert_eq!(row["level"], "info");
        assert_eq!(row["message"], text);
    }
    assert!(dir.records(Sink::Sync).is_empty());
}
