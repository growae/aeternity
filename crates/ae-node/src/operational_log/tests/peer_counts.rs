use super::*;

fn message(inbound: usize) -> String {
    let limit = ae_sync::registry::limit::from_json(&serde_json::json!(100)).unwrap();
    ae_sync::registry::limit::message(0, &limit, inbound, &limit, 1, 0, 0).unwrap()
}

#[tokio::test]
async fn peer_count_output_preserves_native_text_and_general_info_policy() {
    let dir = Directory::new();
    let capture = Capture::default();
    let owner =
        Owner::with_console(dir.settings(), Limits::default(), Box::new(capture.clone())).unwrap();
    let log = owner.handle();
    let output = log.peer_output();
    let expected = [message(1), message(2)];
    for text in &expected {
        output.record(text);
    }
    let mut settings = dir.settings();
    settings.level = Some(Level::Error);
    log.configure(settings).unwrap();
    output.record(&message(3));
    let done = within(owner.shutdown()).await.unwrap();
    assert!(done.joined && !done.accepting);
    assert_eq!((done.accepted, done.written, done.filtered), (2, 2, 1));
    let rows = dir.records(Sink::General);
    assert_eq!(rows.len(), expected.len());
    for (row, text) in rows.iter().zip(&expected) {
        assert_eq!(row["sink"], Sink::General.filename());
        assert_eq!(row["level"], "info");
        assert_eq!(row["message"], *text);
    }
    assert_eq!(
        *lock(&capture.0),
        std::fs::read(dir.0.join(Sink::General.filename())).unwrap()
    );
    assert!(dir.records(Sink::Sync).is_empty());
    assert!(dir.records(Sink::Database).is_empty());
}

#[tokio::test]
async fn peer_count_output_refusals_preserve_only_the_owned_accepted_prefix() {
    let dir = Directory::new();
    let (entered, wait) = tokio::sync::oneshot::channel();
    let (release, receiver) = std::sync::mpsc::channel();
    let owner = Owner::with_console(
        dir.settings(),
        Limits {
            records: 1,
            ..Limits::default()
        },
        Box::new(Gate {
            entered: Some(entered),
            release: receiver,
            capture: Capture::default(),
        }),
    )
    .unwrap();
    let log = owner.handle();
    let output = log.peer_output();
    output.record(&message(1));
    within(wait).await.unwrap();
    output.record(&message(2));
    output.record(&message(3));
    assert_eq!((log.status().queued, log.status().queue_dropped), (1, 1));
    let close = owner.shutdown();
    tokio::pin!(close);
    tokio::select! { biased;
        result = close.as_mut() => panic!("joined held console: {result:?}"),
        _ = tokio::task::yield_now() => (),
    }
    output.record(&message(4));
    assert!(!log.status().joined && !log.status().accepting);
    release.send(()).unwrap();
    let done = within(close).await.unwrap();
    assert_eq!((done.accepted, done.written, done.queue_dropped), (2, 2, 1));
    assert_eq!(
        dir.records(Sink::General)
            .iter()
            .map(|row| row["message"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>(),
        [message(1), message(2)]
    );

    let broken = Directory::new();
    let owner =
        Owner::with_console(broken.settings(), Limits::default(), Box::new(Broken)).unwrap();
    let log = owner.handle();
    let output = log.peer_output();
    output.record(&message(5));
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
    output.record(&message(6));
    assert_eq!(log.status().accepted, 1);
    assert_eq!(
        within(owner.shutdown()).await.unwrap_err(),
        Error::Io(io::ErrorKind::BrokenPipe)
    );
    assert!(log.status().joined);
    // A file write can precede console failure; admission is not all-sink durability.
    assert_eq!(broken.records(Sink::General).len(), 1);
}
