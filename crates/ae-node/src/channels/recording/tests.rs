use super::*;
use ae_channels::diagnostics::recording::Event;
use std::sync::atomic::AtomicUsize;

#[derive(Debug, Default)]
struct Counter(AtomicUsize);
impl Output for Counter {
    fn enabled(&self) -> bool {
        true
    }
    fn record(&self, _: Direction, _: &Message<'_>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}
fn lines(bytes: &[u8]) -> Vec<Value> {
    std::str::from_utf8(bytes)
        .unwrap()
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect()
}

#[test]
fn bound_outputs_follow_capture_generations_without_losing_logical_fields_or_logging() {
    let log = Arc::new(Counter::default());
    let control = Control::new(Some(log.clone()));
    let first = control.output().for_connection().unwrap();
    let second = control.output().for_connection().unwrap();
    assert!(first.for_connection().is_none());
    let id = [47; 45];
    let message = Message::Leave { channel_id: &id };
    first.record(Direction::Outgoing, &message);
    assert_eq!(control.status()["records"], 0);
    control.start(Limits::default()).unwrap();
    control.marker("begin\nα").unwrap();
    first.record(Direction::Outgoing, &message);
    second.record(Direction::Incoming, &message);
    assert_eq!(control.clear(), Err(Error::Active));
    assert_eq!(control.start(Limits::default()), Err(Error::Retained));
    let stopped = control.stop().unwrap();
    assert_eq!(control.stop().unwrap(), stopped);
    first.record(Direction::Outgoing, &message);
    let export = control.export().unwrap();
    assert_eq!(control.clear(), Err(Error::Exporting));
    assert!(matches!(control.export(), Err(Error::Exporting)));
    assert_eq!(control.status()["exporting"], true);
    let mut bytes = vec![];
    let count = export::write(&export.recording, export.generation, &mut bytes).unwrap();
    assert_eq!(count, bytes.len());
    let rows = lines(&bytes);
    assert_eq!(rows[0]["version"], 1);
    assert_eq!(rows[0]["records"], 3);
    assert_eq!(rows[1]["event"]["marker"], "begin\nα");
    assert_eq!(rows[2]["source"], 1);
    assert_eq!(rows[3]["source"], 2);
    assert_eq!(
        rows[2]["event"]["message"],
        json!({"tuple":[{"atom":"leave"},{"map":[[{"atom":"channel_id"},{"binary":hex::encode(id)}]]}]})
    );
    assert_eq!(rows.last().unwrap(), &json!({"complete":true,"records":3}));
    drop(export);
    control.clear().unwrap();
    assert_eq!(
        control
            .start(Limits {
                records: 1,
                ..Default::default()
            })
            .unwrap()["generation"],
        2
    );
    second.record(Direction::Incoming, &message);
    first.record(Direction::Outgoing, &message);
    assert_eq!(control.status()["stop"], "record_limit");
    control.stop().unwrap();
    let export = control.export().unwrap();
    assert_eq!(export.recording.records[0].source, 2);
    assert!(
        matches!(&export.recording.records[0].event,Event::Message { message: m,..} if m.message()==message)
    );
    assert_eq!(log.0.load(Ordering::SeqCst), 6);
}

#[test]
fn failed_export_releases_its_lease_without_losing_the_stopped_recording() {
    struct Broken(Vec<u8>);
    impl io::Write for Broken {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            if self.0.len() == 40 {
                return Err(io::Error::other("ordinary output failure"));
            }
            let n = bytes.len().min(40 - self.0.len());
            self.0.extend_from_slice(&bytes[..n]);
            Ok(n)
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let control = Control::new(None);
    control.start(Default::default()).unwrap();
    control.marker("retained").unwrap();
    control.stop().unwrap();
    let before = control.status();
    {
        let export = control.export().unwrap();
        let mut output = Broken(vec![]);
        assert!(export::write(&export.recording, export.generation, &mut output).is_err());
        assert_eq!(output.0.len(), 40);
    }
    assert_eq!(control.status(), before);
    let export = control.export().unwrap();
    let mut output = vec![];
    export::write(&export.recording, export.generation, &mut output).unwrap();
    assert_eq!(lines(&output).last().unwrap()["complete"], true);
}

#[test]
fn owner_close_finalizes_capture_and_observers_cannot_keep_it_alive() {
    let control = Control::new(None);
    let output = control.output().for_connection().unwrap();
    assert!(!output.enabled());
    control.start(Default::default()).unwrap();
    control.marker("shutdown").unwrap();
    control.close();
    assert!(!output.enabled());
    assert_eq!(control.status()["closed"], true);
    assert_eq!(control.status()["stop"], "requested");
    assert_eq!(control.status()["records"], 1);
    assert_eq!(control.start(Default::default()), Err(Error::Closed));
    assert_eq!(control.marker("after shutdown"), Err(Error::Closed));
    control.clear().unwrap();
    drop(control);
    assert!(!output.enabled());
}
