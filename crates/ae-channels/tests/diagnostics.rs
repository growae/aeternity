use ae_channels::{
    codec::{self, Message},
    diagnostics::{self, Direction, Output},
    noise::{
        Role,
        connection::Connection,
        session::{Budget, Session},
    },
    options::Value,
};
use serde_json::Value as Json;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use tokio::{
    net::{TcpListener, TcpStream},
    time::{Duration, Instant, timeout_at},
};

#[path = "support/codec.rs"]
mod fixture;

fn term(value: &Json) -> Value {
    if let Some(bytes) = value.get("bytes") {
        Value::Binary(hex::decode(bytes.as_str().unwrap()).unwrap())
    } else if let Some(integer) = value.get("integer") {
        Value::Integer(integer.as_str().unwrap().parse().unwrap())
    } else if let Some(atom) = value.get("atom") {
        Value::atom(atom.as_str().unwrap())
    } else if let Some(list) = value.as_array() {
        Value::List(list.iter().map(term).collect())
    } else {
        Value::Map(
            value
                .as_object()
                .unwrap()
                .iter()
                .map(|(k, v)| (Value::atom(k), term(v)))
                .collect(),
        )
    }
}
fn expected(kind: &str, body: &Json) -> Value {
    diagnostics::message(Value::Tuple(vec![Value::atom(kind), term(body)]))
}

#[test]
fn ordinary_native_codec_fields_feed_the_verified_message_formatter() {
    let packed: Json =
        serde_json::from_str(include_str!("fixtures/erlang_channel_codec.json")).unwrap();
    let native = fixture::unpack(&packed["root"], packed["values"].as_array().unwrap());
    let inputs = native["inputs"]["encodings"].as_array().unwrap();
    let results = native["native"]["encodings"].as_array().unwrap();
    // The first25 rows are the ordinary successful example for every kind.
    // Do not select the fixture's malformed or truncation test recipes here.
    let mut kinds = std::collections::BTreeSet::new();
    for (input, result) in inputs.iter().zip(results).take(25) {
        let kind = input["kind"].as_str().unwrap();
        kinds.insert(kind);
        let body = fixture::Body::new(&input["message"]);
        let message = body.message(kind);
        let bytes = hex::decode(result["ok"].as_str().unwrap()).unwrap();
        assert_eq!(
            diagnostics::peer_message(&message),
            expected(kind, &input["message"])
        );
        assert_eq!(message.encode(Default::default()).unwrap(), bytes);
        let decoded = codec::decode(&bytes, Default::default()).unwrap();
        assert_eq!(
            diagnostics::peer_message(&decoded),
            expected(kind, &result["decoded"]["ok"]["message"])
        );
        assert_eq!(decoded.encode(Default::default()).unwrap(), bytes);
    }
    assert_eq!(kinds.len(), 25);
}

#[derive(Debug)]
struct Capture {
    enabled: AtomicBool,
    values: Mutex<Vec<(Direction, Value)>>,
}
impl Capture {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            enabled: AtomicBool::new(true),
            values: Mutex::new(vec![]),
        })
    }
    fn values(&self) -> Vec<(Direction, Value)> {
        self.values.lock().unwrap().clone()
    }
}
impl Output for Capture {
    fn enabled(&self) -> bool {
        self.enabled.load(Ordering::SeqCst)
    }
    fn record(&self, direction: Direction, message: &Message<'_>) {
        assert!(self.enabled());
        self.values
            .lock()
            .unwrap()
            .push((direction, diagnostics::peer_message(message)));
    }
}
fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(5)
}

#[tokio::test]
async fn direct_and_session_transports_preserve_payloads_direction_and_disabled_output() {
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
    let (ca, cb) = (Capture::new(), Capture::new());
    a.set_diagnostics(Some(ca.clone()));
    b.set_diagnostics(Some(cb.clone()));
    let id = [3; 32];
    let tx = [19; 64];
    let message = Message::Update(codec::Created {
        channel_id: &id,
        block_hash: &[7; 32],
        tx: &tx,
        updates: vec![b"unchanged update"],
    });
    let expected = diagnostics::peer_message(&message);
    let (sent, received) = tokio::join!(a.send(&message, deadline()), b.receive(deadline()));
    sent.unwrap();
    assert_eq!(received.unwrap().message().unwrap(), message);
    let (sent, received) = tokio::join!(b.send(&message, deadline()), a.receive(deadline()));
    sent.unwrap();
    assert_eq!(received.unwrap().message().unwrap(), message);
    assert_eq!(
        ca.values(),
        [
            (Direction::Outgoing, expected.clone()),
            (Direction::Incoming, expected.clone())
        ]
    );
    assert_eq!(
        cb.values(),
        [
            (Direction::Incoming, expected.clone()),
            (Direction::Outgoing, expected.clone())
        ]
    );
    for capture in [&ca, &cb] {
        capture.enabled.store(false, Ordering::SeqCst);
    }
    let (sent, received) = tokio::join!(a.send(&message, deadline()), b.receive(deadline()));
    sent.unwrap();
    assert_eq!(received.unwrap().message().unwrap(), message);
    assert_eq!((ca.values().len(), cb.values().len()), (2, 2));
    for capture in [&ca, &cb] {
        capture.enabled.store(true, Ordering::SeqCst);
    }
    let budget = Budget::new(2 << 20, 2 << 20).unwrap();
    let mut a = Session::spawn(a, budget.clone(), Default::default()).unwrap();
    let mut b = Session::spawn(b, budget.clone(), Default::default()).unwrap();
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
    assert_eq!(
        ca.values()[2..],
        [
            (Direction::Outgoing, expected.clone()),
            (Direction::Incoming, expected.clone())
        ]
    );
    assert_eq!(
        cb.values()[2..],
        [
            (Direction::Incoming, expected.clone()),
            (Direction::Outgoing, expected)
        ]
    );
    for capture in [&ca, &cb] {
        capture.enabled.store(false, Ordering::SeqCst);
    }
    a.sender().post(&message, deadline()).unwrap();
    assert_eq!(
        timeout_at(deadline(), b.receive())
            .await
            .unwrap()
            .unwrap()
            .message()
            .unwrap(),
        message
    );
    assert_eq!((ca.values().len(), cb.values().len()), (4, 4));
    let (a, b) = tokio::join!(a.shutdown(), b.shutdown());
    for reason in [a, b] {
        assert!(matches!(
            reason,
            ae_channels::noise::session::Error::Requested
                | ae_channels::noise::session::Error::PeerClosed
        ));
    }
    assert_eq!(budget.available(), (2 << 20, 2 << 20));
}
