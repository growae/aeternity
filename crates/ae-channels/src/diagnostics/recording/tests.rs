use super::*;
use std::sync::{
    Barrier,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

fn limits(records: usize, fields: usize, event: usize) -> Limits {
    Limits {
        records,
        retained_bytes: OWNER_BYTES + records * size_of::<Record>() + fields,
        event_bytes: event,
    }
}

#[test]
fn observations_keep_exact_fields_and_share_order_with_peer_messages_and_markers() {
    let capture = Capture::new(limits(8, 8192, 4096)).unwrap();
    let fields: serde_json::Value = serde_json::from_str(
        r#"{"phase":"updates","round":-1267650600228229401496703205377,"flags":[null,true,"α"]}"#,
    )
    .unwrap();
    assert!(capture.marker(0, "begin"));
    capture.output(8).observe("service", "phase", &fields);
    capture.output(3).record(
        Direction::Incoming,
        &Message::Leave {
            channel_id: &[1; 32],
        },
    );
    assert!(capture.observe_text(9, "websocket", "receive", "{\"id\":1}\nα"));
    let recording = capture.finish();
    assert_eq!(recording.records.len(), 4);
    assert!(
        matches!(&recording.records[1].event, Event::Observation {component:"service",event:"phase",fields:f} if **f==fields)
    );
    assert!(
        matches!(&recording.records[3].event, Event::Observation {fields,..} if **fields==serde_json::json!("{\"id\":1}\nα"))
    );
    for (i, record) in recording.records.iter().enumerate() {
        assert_eq!(record.sequence, i as u64);
    }
    assert!(
        recording
            .records
            .windows(2)
            .all(|r| r[0].elapsed <= r[1].elapsed)
    );
}

#[test]
fn observation_limits_preserve_the_prefix_without_copying_partial_fields() {
    for (fields, event, expected) in [(2048, 384, Stop::EventLimit), (400, 1024, Stop::ByteLimit)] {
        let capture = Capture::new(limits(4, fields, event)).unwrap();
        assert!(capture.marker(0, "a"));
        let before = capture.status().retained_bytes;
        assert!(!capture.observe_text(1, "websocket", "receive", &"x".repeat(50)));
        assert_eq!(capture.status().retained_bytes, before);
        let recording = capture.finish();
        assert_eq!(recording.stop, expected);
        assert_eq!(recording.records.len(), 1);
    }
    let capture = Capture::new(limits(4, 16384, 16384)).unwrap();
    let mut nested = serde_json::Value::Null;
    for _ in 0..65 {
        nested = serde_json::json!([nested]);
    }
    assert!(!capture.observe(1, "service", "phase", &nested));
    assert_eq!(capture.status().stop, Some(Stop::EventLimit));
    assert_eq!(capture.status().records, 0);
}

#[test]
fn capture_preserves_logical_values_markers_and_the_stopped_prefix() {
    let capture = Capture::new(limits(8, 4096, 2048)).unwrap();
    let output = capture.output(7);
    assert!(capture.marker(3, "begin"));
    let id = [37; 45];
    let message = Message::Leave { channel_id: &id };
    output.record(Direction::Outgoing, &message);
    capture.stop();
    assert!(!output.enabled());
    output.record(Direction::Incoming, &message);
    assert!(!capture.marker(9, "after stop"));
    let before = capture.status();
    let recording = capture.finish();
    assert_eq!(recording.stop, Stop::Requested);
    assert_eq!(recording.records.len(), 2);
    assert_eq!(before.records, 2);
    assert_eq!(before.retained_bytes, recording.retained_bytes);
    assert!(recording.retained_bytes <= limits(8, 4096, 2048).retained_bytes);
    assert!(matches!(&recording.records[0].event, Event::Marker(s) if s == "begin"));
    let Event::Message {
        direction,
        message: owned,
    } = &recording.records[1].event
    else {
        panic!("captured message")
    };
    assert_eq!(*direction, Direction::Outgoing);
    // The logical 45-byte identifier survives; capture does not re-encode it
    // into the wire format's shorter identifier before retaining it.
    assert_eq!(owned.message(), message);
    assert_eq!(recording.records[0].source, 3);
    assert_eq!(recording.records[1].source, 7);
    assert_eq!(recording.records[0].sequence, 0);
    assert_eq!(recording.records[1].sequence, 1);
    assert!(recording.records[0].elapsed <= recording.records[1].elapsed);
    assert!(!output.enabled());
}

#[test]
fn capacity_and_field_limits_stop_without_partial_records() {
    let capture = Capture::new(limits(2, 64, 32)).unwrap();
    assert!(capture.marker(1, "one"));
    assert!(capture.marker(1, "two"));
    assert_eq!(capture.status().stop, Some(Stop::RecordLimit));
    assert!(!capture.marker(1, "three"));
    assert_eq!(capture.finish().records.len(), 2);

    let capture = Capture::new(limits(4, 3, 32)).unwrap();
    assert!(capture.marker(1, "abc"));
    assert_eq!(capture.status().stop, Some(Stop::ByteLimit));
    assert_eq!(capture.finish().records.len(), 1);

    for (fields, event, expected) in [(3, 32, Stop::ByteLimit), (32, 3, Stop::EventLimit)] {
        let capture = Capture::new(limits(4, fields, event)).unwrap();
        assert!(capture.marker(1, "a"));
        assert!(!capture.marker(1, "too long"));
        let recording = capture.finish();
        assert_eq!(recording.stop, expected);
        assert_eq!(recording.records.len(), 1);
        assert!(matches!(&recording.records[0].event, Event::Marker(s) if s == "a"));
    }
    let capture = Capture::new(limits(4, 4096, 16)).unwrap();
    capture.output(1).record(
        Direction::Incoming,
        &Message::Leave {
            channel_id: &[3; 32],
        },
    );
    let recording = capture.finish();
    assert_eq!(recording.stop, Stop::EventLimit);
    assert!(recording.records.is_empty());

    assert!(matches!(
        Capture::new(limits(0, 4096, 4096)),
        Err(Error::Configuration)
    ));
    assert!(matches!(
        Capture::new(limits(4, 0, 4096)),
        Err(Error::Configuration)
    ));
}

#[derive(Debug)]
struct Counter {
    enabled: AtomicBool,
    count: AtomicUsize,
}
impl Output for Counter {
    fn enabled(&self) -> bool {
        self.enabled.load(Ordering::SeqCst)
    }
    fn record(&self, _: Direction, _: &Message<'_>) {
        self.count.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn weak_capture_handles_preserve_the_existing_output_after_stop_and_drop() {
    let downstream = Arc::new(Counter {
        enabled: AtomicBool::new(true),
        count: AtomicUsize::new(0),
    });
    let capture = Capture::new(limits(1, 1024, 1024)).unwrap();
    let output = capture.output_with(1, downstream.clone());
    let standalone = capture.output(2);
    let message = Message::Leave {
        channel_id: &[4; 32],
    };
    output.record(Direction::Outgoing, &message);
    assert_eq!(capture.status().stop, Some(Stop::RecordLimit));
    assert!(!standalone.enabled());
    assert!(output.enabled());
    output.record(Direction::Incoming, &message);
    drop(capture);
    output.record(Direction::Outgoing, &message);
    assert_eq!(downstream.count.load(Ordering::SeqCst), 3);
    assert!(!standalone.enabled());
    downstream.enabled.store(false, Ordering::SeqCst);
    assert!(!output.enabled());
    output.record(Direction::Incoming, &message);
    assert_eq!(downstream.count.load(Ordering::SeqCst), 3);
}

#[test]
fn wrapped_output_keeps_downstream_bindings_during_and_after_capture() {
    #[derive(Debug)]
    struct Routes {
        history: Arc<dyn Output>,
        connection: Arc<dyn Output>,
    }
    impl Output for Routes {
        fn for_component(&self, component: &'static str) -> Option<Arc<dyn Output>> {
            (component == "history").then(|| self.history.clone())
        }
        fn for_connection(&self) -> Option<Arc<dyn Output>> {
            Some(self.connection.clone())
        }
        fn enabled(&self) -> bool {
            false
        }
        fn record(&self, _: Direction, _: &Message<'_>) {
            unreachable!()
        }
    }

    let downstream = Capture::new(limits(4, 8192, 2048)).unwrap();
    let capture = Capture::new(limits(2, 4096, 2048)).unwrap();
    let output = capture.output_with(
        7,
        Arc::new(Routes {
            history: downstream.output(11),
            connection: downstream.output(12),
        }),
    );
    assert!(output.for_component("other").is_none());
    assert!(capture.output(8).for_connection().is_none());
    let history = output.for_component("history").unwrap();
    let connection = output.for_connection().unwrap();
    assert!(history.for_connection().is_none());
    let fields = serde_json::json!({"round": 17, "phase": "ready"});
    history.observe("history", "fetch", &fields);
    connection.observe("client", "ready", &fields);
    let recording = capture.finish();
    assert_eq!(recording.stop, Stop::RecordLimit);
    assert_eq!(recording.records.len(), 2);
    assert!(recording.records.iter().all(|record| record.source == 7));

    assert!(!output.enabled());
    assert!(history.enabled());
    history.observe("history", "fetch", &fields);
    let late = output.for_connection().unwrap();
    assert!(late.enabled());
    late.observe("client", "ready", &fields);
    let forwarded = downstream.finish();
    assert_eq!(forwarded.records.len(), 4);
    for (record, (source, component, event)) in forwarded.records.iter().zip([
        (11, "history", "fetch"),
        (12, "client", "ready"),
        (11, "history", "fetch"),
        (12, "client", "ready"),
    ]) {
        assert_eq!(record.source, source);
        let Event::Observation {
            component: c,
            event: e,
            fields: value,
        } = &record.event
        else {
            panic!("expected an observation")
        };
        assert_eq!((*c, *e, value.as_ref()), (component, event, &fields));
    }
}

#[test]
fn concurrent_finish_transfers_one_ordered_prefix_and_closes_all_sources() {
    let capture = Capture::new(limits(16, 16 << 10, 2048)).unwrap();
    let barrier = Arc::new(Barrier::new(3));
    let outputs = [capture.output(1), capture.output(2)];
    let workers: Vec<_> = outputs
        .iter()
        .cloned()
        .map(|output| {
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                for _ in 0..2 {
                    output.record(
                        Direction::Incoming,
                        &Message::Leave {
                            channel_id: &[8; 32],
                        },
                    );
                }
            })
        })
        .collect();
    barrier.wait();
    let recording = capture.finish();
    for worker in workers {
        worker.join().unwrap();
    }
    assert_eq!(recording.stop, Stop::Requested);
    assert!(recording.records.len() <= 4);
    for (index, record) in recording.records.iter().enumerate() {
        assert_eq!(record.sequence, index as u64);
        assert!([1, 2].contains(&record.source));
    }
    assert!(
        recording
            .records
            .windows(2)
            .all(|r| r[0].elapsed <= r[1].elapsed)
    );
    for output in outputs {
        assert!(!output.enabled());
    }
}
