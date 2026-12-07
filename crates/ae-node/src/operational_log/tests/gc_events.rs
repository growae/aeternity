use super::*;
use ae_chain::repository::{Identity, ledger};
use ae_codec::headers::Header;
use ae_storage::gc::events::{Kind, Record};
use ae_types::Hash256;

fn database(records: usize) -> ae_storage::Database {
    let profile = ae_protocol::NetworkProfile::uat();
    let network = ae_state::genesis::Network::Uat;
    let Header::Key(header) = ae_state::genesis::header(network).unwrap() else {
        panic!("key genesis")
    };
    let identity = Identity::new(
        &profile,
        Header::Key(header.clone()).hash().unwrap(),
        Hash256::ZERO,
    );
    let db = ae_storage::Database::open_in_memory_with_notifications(
        identity,
        Default::default(),
        Default::default(),
        ae_storage::Notifications {
            gc: ae_storage::gc::events::Config {
                records,
                ..Default::default()
            },
            ..Default::default()
        },
    )
    .unwrap();
    let trees = ae_state::Trees {
        accounts: ae_state::genesis::state(network).unwrap().0,
        contracts: ae_state::contracts::Contracts::new(Default::default()),
        calls: Default::default(),
        channels: Default::default(),
        names: Default::default(),
        oracles: Default::default(),
    };
    db.commit(
        ledger::bootstrap(
            &db.view().unwrap(),
            &profile,
            &header,
            &trees,
            Default::default(),
        )
        .unwrap(),
    )
    .unwrap();
    db
}
fn collect(db: &ae_storage::Database) {
    assert!(db.begin_gc(Default::default()).unwrap());
    assert!(db.begin_gc(Default::default()).is_err());
    for page in 0..256 {
        if !db.gc_state().unwrap().active() {
            break;
        }
        assert!(page < 255, "bounded genesis collection");
        db.gc_step(Default::default()).unwrap();
    }
    assert!(!db.gc_state().unwrap().active());
    assert!(db.begin_gc(Default::default()).unwrap());
    db.cancel_gc().unwrap();
}
fn acknowledged() -> Vec<Arc<Record>> {
    let db = database(16);
    let reader = db.gc_events();
    let cursor = reader.cursor();
    collect(&db);
    let batch = reader.after(&cursor, 16).unwrap();
    assert_eq!(
        batch.records.iter().map(|r| r.kind).collect::<Vec<_>>(),
        [
            Kind::Switch,
            Kind::ScansComplete,
            Kind::CollectionComplete,
            Kind::Switch,
            Kind::Cancelled,
        ]
    );
    assert_eq!(batch.cursor.sequence(), 5);
    assert_eq!(batch.records.last().unwrap().state, db.gc_state().unwrap());
    batch.records
}
fn sequences(dir: &Directory) -> Vec<u64> {
    dir.records(Sink::Database)
        .iter()
        .map(|row| {
            assert_eq!(row["level"], "info");
            assert_eq!(row["sink"], Sink::Database.filename());
            row["message"]
                .as_str()
                .unwrap()
                .split_whitespace()
                .find_map(|field| field.strip_prefix("sequence="))
                .unwrap()
                .parse()
                .unwrap()
        })
        .collect()
}

#[tokio::test]
async fn acknowledged_gc_milestones_write_exact_order_to_database_file_and_console() {
    let events = acknowledged();
    let dir = Directory::new();
    let capture = Capture::default();
    let owner =
        Owner::with_console(dir.settings(), Limits::default(), Box::new(capture.clone())).unwrap();
    let log = owner.handle();
    let output = log.gc_output();
    for event in &events {
        output.record(event);
    }
    let done = within(owner.shutdown()).await.unwrap();
    assert!(done.joined && !done.running && !done.accepting);
    assert_eq!(
        (done.accepted, done.written, done.failed_records),
        (5, 5, 0)
    );
    assert_eq!(sequences(&dir), [1, 2, 3, 4, 5]);
    for ((row, event), kind) in dir.records(Sink::Database).iter().zip(&events).zip([
        "gc_switch",
        "scans_complete",
        "collection_complete",
        "gc_switch",
        "cancelled",
    ]) {
        let message = row["message"].as_str().unwrap();
        assert!(message.starts_with(&format!("GC {kind}: ")));
        let fields: std::collections::BTreeMap<_, _> = message
            .split_whitespace()
            .skip(2)
            .map(|field| field.split_once('=').unwrap())
            .collect();
        let state = &event.state;
        for (key, value) in [
            ("sequence", event.sequence),
            ("epoch", state.epoch),
            ("height", state.height),
            ("revision", event.chain.revision),
            ("pending", state.pending),
            ("records", state.records),
            ("nodes", state.nodes),
            ("removed", state.removed),
            ("bytes", state.bytes),
        ] {
            assert_eq!(fields[key].parse::<u64>().unwrap(), value);
        }
        assert_eq!(fields["phase"], format!("{:?}", state.phase));
        assert!(serde_json::to_vec(row).unwrap().len() < 1024);
    }
    let file = std::fs::read(dir.0.join(Sink::Database.filename())).unwrap();
    assert_eq!(*lock(&capture.0), file);
    assert!(dir.records(Sink::General).is_empty());
    assert!(dir.records(Sink::Sync).is_empty());
}

#[tokio::test]
async fn gc_log_admission_keeps_accepted_prefix_under_filter_full_and_closed_output() {
    let events = acknowledged();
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
    let output = log.gc_output();
    output.record(&events[0]);
    within(wait).await.unwrap();
    let mut settings = dir.settings();
    settings.level = Some(Level::Warning);
    log.configure(settings).unwrap();
    output.record(&events[1]);
    assert_eq!(log.status().filtered, 1);
    log.configure(dir.settings()).unwrap();
    output.record(&events[2]);
    output.record(&events[3]);
    assert_eq!((log.status().queued, log.status().queue_dropped), (1, 1));
    let close = owner.shutdown();
    tokio::pin!(close);
    tokio::select! { biased;
        result = close.as_mut() => panic!("joined held console: {result:?}"),
        _ = tokio::task::yield_now() => (),
    }
    output.record(&events[4]);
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
    assert_eq!(sequences(&dir), [1, 3]);
}

#[tokio::test]
async fn gc_log_output_failure_remains_owned_and_does_not_replay_acknowledged_events() {
    let events = acknowledged();
    let dir = Directory::new();
    let owner = Owner::with_console(dir.settings(), Limits::default(), Box::new(Broken)).unwrap();
    let log = owner.handle();
    let output = log.gc_output();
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
    assert_eq!(log.status().failed_records, 1);
    for event in &events[1..] {
        output.record(event);
    }
    assert_eq!(log.status().accepted, 1);
    assert!(!log.status().accepting && !log.status().joined);
    assert_eq!(
        within(owner.shutdown()).await.unwrap_err(),
        Error::Io(io::ErrorKind::BrokenPipe)
    );
    assert!(log.status().joined);
    // The file write precedes the failed console write. Admission is not a
    // durability/atomic-all-sinks claim, and this prefix is never replayed.
    assert_eq!(sequences(&dir), [1]);
}

#[tokio::test]
async fn real_gc_history_loss_writes_gap_before_the_retained_milestone() {
    let db = database(1);
    let reader = db.gc_events();
    let cursor = reader.cursor();
    collect(&db);
    let ae_storage::gc::events::Error::Gap { missed, resume } =
        reader.after(&cursor, 16).unwrap_err()
    else {
        panic!("bounded real event history must report its loss")
    };
    let (snapshot, latest) = reader.snapshot();
    assert_eq!((missed, resume.sequence(), latest.sequence()), (4, 4, 5));
    assert_eq!(snapshot.state, db.gc_state().unwrap());
    let batch = reader.after(&resume, 16).unwrap();
    assert_eq!(batch.records.len(), 1);
    assert_eq!(batch.records[0].kind, Kind::Cancelled);
    let dir = Directory::new();
    let owner = Owner::open(
        dir.settings(),
        Limits {
            console: false,
            ..Limits::default()
        },
    )
    .unwrap();
    let log = owner.handle();
    let output = log.gc_output();
    output.gap(missed, resume.sequence(), latest.sequence());
    output.record(&batch.records[0]);
    let done = within(owner.shutdown()).await.unwrap();
    assert_eq!((done.accepted, done.written), (2, 2));
    let rows = dir.records(Sink::Database);
    assert_eq!(rows[0]["level"], "warning");
    assert_eq!(
        rows[0]["message"],
        "GC history_gap: missed=4 resume_after=4 snapshot_sequence=5"
    );
    assert!(
        rows[1]["message"]
            .as_str()
            .unwrap()
            .starts_with("GC cancelled: sequence=5 ")
    );
    assert_eq!(reader.info().sequence, 5);
}
