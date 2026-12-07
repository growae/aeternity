use super::*;
use crate::dev_mode::event_log;
use ae_chain::{
    publication::{BlockInfo, Kind},
    repository::Identity,
};
use ae_types::Hash256;

fn database() -> ae_storage::Database {
    let identity = Identity::new(
        &ae_protocol::NetworkProfile::mainnet(),
        ae_state::genesis::header(ae_state::genesis::Network::Mainnet)
            .unwrap()
            .hash()
            .unwrap(),
        Hash256::ZERO,
    );
    ae_storage::Database::open_in_memory(identity, Default::default(), Default::default()).unwrap()
}
fn block(kind: Kind) -> BlockInfo {
    BlockInfo {
        hash: Hash256([19; 32]),
        kind,
        previous: Hash256::ZERO,
        height: 7,
    }
}
fn messages(dir: &Directory) -> Vec<String> {
    dir.records(Sink::General)
        .into_iter()
        .map(|row| {
            assert_eq!(row["level"], "info");
            assert_eq!(row["sink"], Sink::General.filename());
            row["message"].as_str().unwrap().to_owned()
        })
        .collect()
}

#[tokio::test]
async fn progress_helpers_use_native_messages_and_real_missing_body_fallback() {
    let dir = Directory::new();
    let db = database();
    // This helper test performs an actual absent-body lookup; it does not
    // pretend the invented notification is a committed runtime event.
    assert!(
        db.view()
            .unwrap()
            .block(block(Kind::Micro).hash)
            .unwrap()
            .is_none()
    );
    let capture = Capture::default();
    let owner =
        Owner::with_console(dir.settings(), Limits::default(), Box::new(capture.clone())).unwrap();
    let log = owner.handle();
    assert_eq!(
        event_log::top(&log, &db, block(Kind::Key)),
        Ok(Admission::Accepted)
    );
    assert_eq!(
        event_log::top(&log, &db, block(Kind::Micro)),
        Ok(Admission::Accepted)
    );
    assert_eq!(event_log::existing(&log, 0), Ok(None));
    assert_eq!(event_log::existing(&log, 2), Ok(Some(Admission::Accepted)));
    let done = within(owner.shutdown()).await.unwrap();
    assert!(done.joined && !done.running);
    assert_eq!(
        (done.accepted, done.written, done.failed_records),
        (3, 3, 0)
    );
    assert_eq!(
        messages(&dir),
        [
            "New key block - height: 7",
            "New micro block - height: 7, CANNOT READ",
            "2 txs already in mempool",
        ]
    );
    assert_eq!(
        *lock(&capture.0),
        std::fs::read(dir.0.join(Sink::General.filename())).unwrap()
    );
    assert_eq!(db.view().unwrap().status().tip, None);
}

#[tokio::test]
async fn progress_helpers_keep_filtered_full_and_closed_admissions_separate() {
    let dir = Directory::new();
    let db = database();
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
    assert_eq!(
        event_log::top(&log, &db, block(Kind::Key)),
        Ok(Admission::Accepted)
    );
    within(wait).await.unwrap();
    let mut settings = dir.settings();
    settings.level = Some(Level::Warning);
    log.configure(settings).unwrap();
    assert_eq!(event_log::existing(&log, 2), Ok(Some(Admission::Filtered)));
    log.configure(dir.settings()).unwrap();
    assert_eq!(event_log::existing(&log, 2), Ok(Some(Admission::Accepted)));
    assert_eq!(
        event_log::top(&log, &db, block(Kind::Micro)),
        Err(Error::Full)
    );
    let close = owner.shutdown();
    tokio::pin!(close);
    tokio::select! { biased;
        result = close.as_mut() => panic!("joined held console: {result:?}"),
        _ = tokio::task::yield_now() => (),
    }
    assert_eq!(
        event_log::top(&log, &db, block(Kind::Key)),
        Err(Error::Closed)
    );
    assert!(!log.status().joined);
    release.send(()).unwrap();
    let done = within(close).await.unwrap();
    assert!(done.joined && !done.running);
    assert_eq!(
        (
            done.accepted,
            done.written,
            done.filtered,
            done.queue_dropped
        ),
        (2, 2, 1, 1)
    );
    assert_eq!(
        messages(&dir),
        ["New key block - height: 7", "2 txs already in mempool"]
    );
}
