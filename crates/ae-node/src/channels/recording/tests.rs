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
    fn observe(&self, _: &'static str, _: &'static str, _: &Value) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn component_observers_use_distinct_sources_and_export_exact_fields_across_generations() {
    let downstream = Arc::new(Counter::default());
    let control = Control::new(Some(downstream.clone()));
    let connection = control.output().for_connection().unwrap();
    let listener = control.output().for_component("listener").unwrap();
    let service = control.observer("service");
    let frontend = control.observer("websocket");
    control.start(Limits::default()).unwrap();
    connection.record(
        Direction::Incoming,
        &Message::Leave {
            channel_id: &[1; 32],
        },
    );
    listener.observe("listener", "started", &json!({"port":3014}));
    service.event("phase", || json!({"to":"funding"}));
    frontend.text("receive", "{\"round\":1267650600228229401496703205377}");
    control.stop().unwrap();
    let snapshot = control.export().unwrap();
    let mut bytes = vec![];
    export::write(&snapshot.recording, snapshot.generation, &mut bytes).unwrap();
    let rows = lines(&bytes);
    assert_eq!(rows[0]["version"], 2);
    assert_eq!(rows[0]["source_scope"], "observer_within_runtime");
    for (i, row) in rows[1..5].iter().enumerate() {
        assert_eq!(row["source"], i + 1);
    }
    assert_eq!(
        rows[2]["event"],
        json!({"component":"listener","name":"started","fields":{"port":3014}})
    );
    assert_eq!(
        rows[4]["event"]["fields"],
        "{\"round\":1267650600228229401496703205377}"
    );
    drop(snapshot);
    control.clear().unwrap();
    control
        .start(Limits {
            records: 1,
            ..Default::default()
        })
        .unwrap();
    service.event("phase", || json!({"to":"updates"}));
    listener.observe("listener", "finished", &json!({}));
    assert_eq!(control.status()["stop"], "record_limit");
    control.stop().unwrap();
    assert_eq!(control.export().unwrap().recording.records[0].source, 3);
    assert_eq!(downstream.0.load(Ordering::SeqCst), 3);
    drop(control);
    service.event("phase", || panic!("dropped owner must not build metadata"));
    frontend.text("receive", "after owner drop");
    assert!(!listener.enabled());
}
#[test]
fn delayed_owner_notify_cannot_enter_the_next_recording() {
    let control = Control::new(None);
    let frontend = control.observer("websocket");
    assert!(frontend.report(|| panic!("inactive observation")).is_none());
    control.start(Limits::default()).unwrap();
    let trace = frontend
        .report(|| json!({"kind":"report","tag":"info"}))
        .unwrap();
    control.stop().unwrap();
    assert_eq!(control.status()["records"], 1);
    control.clear().unwrap();
    control.start(Limits::default()).unwrap();
    trace.observe("websocket", "notify", &json!({"action":"info","tag":null}));
    assert_eq!(control.status()["records"], 0);
    assert!(frontend.report(|| json!({})).is_some());
    assert_eq!(control.status()["records"], 1);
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
    assert_eq!(rows[0]["version"], 2);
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
    assert_eq!(control.status()["records"], 3);
    assert_eq!(control.status()["completion"], "owner_dropped");
    control.finish_close(Completion::Joined);
    assert_eq!(control.status()["completion"], "owner_dropped");
    assert_eq!(control.start(Default::default()), Err(Error::Closed));
    assert_eq!(control.marker("after shutdown"), Err(Error::Closed));
    control.clear().unwrap();
    drop(control);
    assert!(!output.enabled());
}

#[test]
fn shutdown_fences_new_commands_but_keeps_observations_until_the_recorded_outcome() {
    for completion in [Completion::Joined, Completion::Incomplete] {
        let control = Control::new(None);
        let observer = control.observer("websocket");
        control.start(Default::default()).unwrap();
        observer.event("started", || json!({}));
        control.begin_close();
        control.begin_close();
        assert_eq!(control.status()["state"], "draining");
        assert_eq!(control.status()["completion"], Value::Null);
        assert_eq!(control.start(Default::default()), Err(Error::Closed));
        assert_eq!(control.marker("late marker"), Err(Error::Closed));
        assert_eq!(control.clear(), Err(Error::Active));
        assert!(matches!(control.export(), Err(Error::Active)));
        observer.event("cancelled", || json!({}));
        control.finish_close(completion);
        control.close();
        observer.event("late", || panic!("finished capture must skip fields"));
        assert_eq!(control.status()["state"], "stopped");
        assert_eq!(control.status()["completion"], completion.name());
        let snapshot = control.export().unwrap();
        let records = &snapshot.recording.records;
        assert_eq!(records.len(), 4);
        assert_eq!(records[0].source, records[2].source);
        assert_eq!(records[1].source, records[3].source);
        assert_ne!(records[0].source, records[1].source);
        assert!(matches!(
            &records[1].event,
            Event::Observation {
                component: "application",
                event: "closing",
                ..
            }
        ));
        assert!(
            matches!(&records[3].event,Event::Observation{component:"application",event:"completion",fields} if fields["result"]==completion.name())
        );
    }
    for manual in [true, false] {
        let control = Control::new(None);
        control
            .start(Limits {
                records: if manual { 8 } else { 1 },
                ..Default::default()
            })
            .unwrap();
        control.marker("retained prefix").unwrap();
        if manual {
            control.stop().unwrap();
        }
        control.begin_close();
        control.finish_close(Completion::Joined);
        assert_eq!(control.status()["records"], 1);
        assert_eq!(
            control.status()["stop"],
            if manual { "requested" } else { "record_limit" }
        );
        assert_eq!(control.status()["completion"], "joined");
    }
    let control = Control::new(None);
    control.start(Default::default()).unwrap();
    control.marker("before drain").unwrap();
    control.begin_close();
    assert_eq!(control.stop().unwrap()["records"], 2);
    assert!(control.export().is_ok());
    control.finish_close(Completion::Joined);
    assert_eq!(control.status()["records"], 2);
}
