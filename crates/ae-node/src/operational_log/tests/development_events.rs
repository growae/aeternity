use super::*;
use crate::dev_mode::event_log;
use ae_codec::api::{ApiType, decode_as};
use ae_types::Hash256;

fn hashes() -> Vec<Hash256> {
    let fixture: serde_json::Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../ae-mempool/tests/fixtures/erlang_gossip.json"
    )))
    .unwrap();
    fixture["events"]["txs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|value| {
            ae_tx::SignedTransaction::<ae_tx::Transaction>::decode(
                &hex::decode(value.as_str().unwrap()).unwrap(),
            )
            .unwrap()
            .hash()
        })
        .collect()
}
fn recorded(records: &[serde_json::Value]) -> Vec<Hash256> {
    records
        .iter()
        .flat_map(|row| {
            assert_eq!(row["level"], "info");
            assert_eq!(row["sink"], Sink::General.filename());
            let values: Vec<String> = serde_json::from_str(
                row["message"]
                    .as_str()
                    .unwrap()
                    .strip_prefix("Tx pool events hashes: ")
                    .unwrap(),
            )
            .unwrap();
            values.into_iter().map(|hash| {
                Hash256(
                    decode_as(ApiType::TxHash, &hash)
                        .unwrap()
                        .try_into()
                        .unwrap(),
                )
            })
        })
        .collect()
}

#[tokio::test]
async fn actual_pool_log_helper_preserves_hash_order_duplicates_and_bounded_payload() {
    let dir = Directory::new();
    let capture = Capture::default();
    let owner =
        Owner::with_console(dir.settings(), Limits::default(), Box::new(capture.clone())).unwrap();
    let log = owner.handle();
    let input = hashes();
    assert!(input.len() >= 2);
    let values: Vec<_> = input
        .iter()
        .copied()
        .cycle()
        .take(event_log::BATCH)
        .collect();
    assert_eq!(event_log::pool(&log, [].into_iter()), Ok(None));
    assert_eq!(log.status().accepted, 0);
    assert_eq!(
        event_log::pool(&log, values.iter().copied()),
        Ok(Some(Admission::Accepted))
    );
    assert_eq!(
        event_log::pool(&log, vec![input[0]; event_log::BATCH + 1].into_iter()),
        Err(Error::RecordTooLarge)
    );
    let done = within(owner.shutdown()).await.unwrap();
    assert_eq!(
        (done.accepted, done.written, done.failed_records),
        (1, 1, 0)
    );
    assert_eq!(recorded(&dir.records(Sink::General)), values);
    let file = std::fs::read(dir.0.join(Sink::General.filename())).unwrap();
    assert!(file.len() <= Limits::default().record_bytes);
    assert_eq!(*lock(&capture.0), file);
}

#[tokio::test]
async fn actual_pool_log_helper_preserves_accepted_prefix_under_filter_full_and_close() {
    let dir = Directory::new();
    let input = hashes();
    let (entered, wait) = tokio::sync::oneshot::channel();
    let (release, receiver) = std::sync::mpsc::channel();
    let capture = Capture::default();
    let owner = Owner::with_console(
        dir.settings(),
        Limits {
            records: 1,
            ..Limits::default()
        },
        Box::new(Gate {
            entered: Some(entered),
            release: receiver,
            capture,
        }),
    )
    .unwrap();
    let log = owner.handle();
    assert_eq!(
        event_log::pool(&log, [input[0]].into_iter()),
        Ok(Some(Admission::Accepted))
    );
    within(wait).await.unwrap();
    let mut settings = dir.settings();
    settings.level = Some(Level::Warning);
    log.configure(settings).unwrap();
    assert_eq!(
        event_log::pool(&log, [input[1]].into_iter()),
        Ok(Some(Admission::Filtered))
    );
    log.configure(dir.settings()).unwrap();
    assert_eq!(
        event_log::pool(&log, [input[1]].into_iter()),
        Ok(Some(Admission::Accepted))
    );
    assert_eq!(
        event_log::pool(&log, [input[0]].into_iter()),
        Err(Error::Full)
    );
    assert_eq!((log.status().queued, log.status().queue_dropped), (1, 1));
    let close = owner.shutdown();
    tokio::pin!(close);
    tokio::select! { biased;
        result = close.as_mut() => panic!("joined held console: {result:?}"),
        _ = tokio::task::yield_now() => (),
    }
    assert_eq!(
        event_log::pool(&log, [input[0]].into_iter()),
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
    assert_eq!(recorded(&dir.records(Sink::General)), input[..2]);
}

#[tokio::test]
async fn actual_pool_log_helper_keeps_failed_output_owned_without_replay() {
    let dir = Directory::new();
    let input = hashes();
    let owner = Owner::with_console(dir.settings(), Limits::default(), Box::new(Broken)).unwrap();
    let log = owner.handle();
    assert_eq!(
        event_log::pool(&log, [input[0]].into_iter()),
        Ok(Some(Admission::Accepted))
    );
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
    assert!(!log.status().accepting && !log.status().joined);
    assert_eq!(
        event_log::pool(&log, [input[1]].into_iter()),
        Err(Error::Closed)
    );
    assert_eq!(
        within(owner.shutdown()).await,
        Err(Error::Io(io::ErrorKind::BrokenPipe))
    );
    assert!(log.status().joined);
    assert_eq!(log.status().accepted, 1);
    // The file was written before the failing console. Accepted is not a
    // durability promise, and the partially written record is never replayed.
    assert_eq!(recorded(&dir.records(Sink::General)), vec![input[0]]);
}
