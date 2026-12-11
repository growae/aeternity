use ae_channels::{
    codec::Message,
    diagnostics::{
        Direction,
        recording::{Capture, Event, Stop},
    },
    noise::{
        Role,
        connection::Connection,
        session::{Budget, Session},
    },
};
use tokio::{
    net::{TcpListener, TcpStream},
    time::{Duration, Instant, timeout_at},
};

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(5)
}

#[tokio::test]
async fn real_direct_and_running_sessions_keep_payloads_after_recording_finishes() {
    exercise(None).await;
    // Stop capture after the accepted session send, before its receive event.
    // The full exchange must still finish and later traffic must remain usable.
    exercise(Some(5)).await;
}

async fn exercise(record_limit: Option<usize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (a, b) = tokio::join!(
        TcpStream::connect(listener.local_addr().unwrap()),
        listener.accept()
    );
    let (a, b) = tokio::join!(
        Connection::handshake(
            a.unwrap(),
            Role::Initiator,
            b"",
            Default::default(),
            deadline()
        ),
        Connection::handshake(
            b.unwrap().0,
            Role::Responder,
            b"",
            Default::default(),
            deadline()
        ),
    );
    let (mut a, mut b) = (a.unwrap(), b.unwrap());
    let mut limits = ae_channels::diagnostics::recording::Limits::default();
    if let Some(records) = record_limit {
        limits.records = records;
    }
    let capture = Capture::new(limits).unwrap();
    let a_output = capture.output(11);
    let b_output = capture.output(22);
    a.set_diagnostics(Some(a_output.clone()));
    b.set_diagnostics(Some(b_output.clone()));
    assert!(capture.marker(0, "direct connection"));
    let content = [63; 256];
    let message = Message::Inband {
        channel_id: &[1; 32],
        from: &[2; 32],
        to: &[3; 32],
        info: &content,
    };
    let (sent, received) = tokio::join!(a.send(&message, deadline()), b.receive(deadline()));
    sent.unwrap();
    assert_eq!(received.unwrap().message().unwrap(), message);

    assert!(capture.marker(0, "running sessions"));
    let budget = Budget::new(2 << 20, 2 << 20).unwrap();
    let mut a = Session::spawn(a, budget.clone(), Default::default()).unwrap();
    let mut b = Session::spawn(b, budget.clone(), Default::default()).unwrap();
    b.sender()
        .try_send(&message, deadline())
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(
        timeout_at(deadline(), a.receive())
            .await
            .unwrap()
            .unwrap()
            .message()
            .unwrap(),
        message
    );
    let recording = capture.finish();
    assert_eq!(
        recording.stop,
        if record_limit.is_some() {
            Stop::RecordLimit
        } else {
            Stop::Requested
        }
    );
    assert_eq!(recording.records.len(), record_limit.unwrap_or(6));
    assert!(!a_output.enabled());
    assert!(!b_output.enabled());
    let messages: Vec<_> = recording
        .records
        .iter()
        .filter_map(|record| match &record.event {
            Event::Message {
                direction,
                message: owned,
            } => {
                assert_eq!(owned.message(), message);
                Some((record.source, *direction))
            }
            Event::Marker(_) | Event::Observation { .. } => None,
        })
        .collect();
    let expected = [
        (11, Direction::Outgoing),
        (22, Direction::Incoming),
        (22, Direction::Outgoing),
        (11, Direction::Incoming),
    ];
    assert_eq!(messages, expected[..record_limit.map_or(4, |_| 3)]);
    for (index, record) in recording.records.iter().enumerate() {
        assert_eq!(record.sequence, index as u64);
    }
    assert!(
        recording
            .records
            .windows(2)
            .all(|r| r[0].elapsed <= r[1].elapsed)
    );

    a.sender()
        .try_send(&message, deadline())
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(
        timeout_at(deadline(), b.receive())
            .await
            .unwrap()
            .unwrap()
            .message()
            .unwrap(),
        message
    );
    a.shutdown().await;
    b.shutdown().await;
    assert_eq!(budget.available(), (2 << 20, 2 << 20));
}
