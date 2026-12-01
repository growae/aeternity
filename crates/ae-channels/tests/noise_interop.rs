use ae_channels::{
    codec::{self, Data, Limits, Message},
    listener::{Intake, manager::Manager},
    noise::{
        MAX_PLAINTEXT, Role,
        connection::Connection,
        session::{Budget, Config, Session},
    },
    routing::{Initiator, Key, Router},
};
use serde_json::Value;
use std::time::Duration;
use tokio::{
    net::TcpStream,
    time::{Instant, timeout_at},
};

fn unpack(v: &Value, pool: &[Value]) -> Value {
    match v {
        Value::Object(m) if m.len() == 1 && m.contains_key("$ref") => {
            unpack(&pool[m["$ref"].as_u64().unwrap() as usize], pool)
        }
        Value::Object(m) => m
            .iter()
            .map(|(k, v)| (k.clone(), unpack(v, pool)))
            .collect(),
        Value::Array(v) => v.iter().map(|v| unpack(v, pool)).collect(),
        v => v.clone(),
    }
}
fn messages() -> Vec<Vec<u8>> {
    let packed: Value =
        serde_json::from_str(include_str!("fixtures/erlang_channel_codec.json")).unwrap();
    let f = unpack(&packed["root"], packed["values"].as_array().unwrap());
    let inputs = f["inputs"]["encodings"].as_array().unwrap();
    let results = f["native"]["encodings"].as_array().unwrap();
    let mut selected: Vec<usize> = (0..25).collect();
    selected.push(
        inputs
            .iter()
            .position(|r| {
                r["kind"] == "channel_accept"
                    && r["message"].get("minimum_depth_strategy").is_none()
            })
            .unwrap(),
    );
    selected.push(
        inputs
            .iter()
            .position(|r| {
                r["kind"] == "inband_msg"
                    && r["message"]["info"]["bytes"].as_str().unwrap().len() == 130_000
            })
            .unwrap(),
    );
    let mut messages: Vec<Vec<u8>> = selected
        .into_iter()
        .map(|i| hex::decode(results[i]["ok"].as_str().unwrap()).unwrap())
        .collect();
    messages.push(
        Message::Error(Data {
            channel_id: &[7; 32],
            data: &vec![7; MAX_PLAINTEXT - 35],
        })
        .encode(Limits::default())
        .unwrap(),
    );
    assert_eq!(messages.len(), 28);
    messages
}

#[tokio::test]
#[ignore = "requires the isolated pinned Erlang channel Noise peer"]
async fn native_channel_loopback_worker() {
    let role = std::env::var("AE_CHANNEL_NOISE_ROLE").unwrap();
    let ready = std::env::var("AE_CHANNEL_NOISE_READY").unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    let budget = Budget::new(4 * 1024 * 1024, 4 * 1024 * 1024).unwrap();
    let messages = messages();
    let (mut session, role, listener, mut first) = if role == "initiator" {
        let socket = timeout_at(
            deadline,
            TcpStream::connect(std::env::var("AE_CHANNEL_NOISE_ADDRESS").unwrap()),
        )
        .await
        .unwrap()
        .unwrap();
        let connection =
            Connection::handshake(socket, Role::Initiator, b"", Limits::default(), deadline)
                .await
                .unwrap();
        (
            Session::spawn(connection, budget.clone(), Config::default()).unwrap(),
            Role::Initiator,
            None,
            None,
        )
    } else {
        assert_eq!(role, "responder");
        let router = Router::new(ae_channels::routing::Config::default()).unwrap();
        let manager = Manager::new(
            router.clone(),
            budget.clone(),
            Intake::new(2).unwrap(),
            ae_channels::listener::Config::default(),
            ae_channels::listener::manager::Config::default(),
        )
        .unwrap();
        let listener = manager
            .handle()
            .acquire("127.0.0.1:0".parse().unwrap())
            .unwrap();
        let Message::ChannelOpen(open) = codec::decode(&messages[0], Limits::default()).unwrap()
        else {
            panic!("first catalog message must open a channel")
        };
        let mut registration = router
            .register(Key::Open {
                responder: open.responder.try_into().unwrap(),
                initiator: Initiator::Exact(open.initiator.try_into().unwrap()),
                port: listener.local_addr().port(),
            })
            .unwrap();
        std::fs::write(ready, listener.local_addr().port().to_string()).unwrap();
        let request = timeout_at(deadline, registration.receive())
            .await
            .unwrap()
            .unwrap();
        let attached = timeout_at(deadline, registration.accept(request).unwrap().wait())
            .await
            .unwrap()
            .unwrap();
        (
            attached.session,
            Role::Responder,
            Some((manager, listener)),
            Some(attached.first),
        )
    };
    println!("CHANNEL_HASH {}", hex::encode(session.handshake_hash()));
    let sender = session.sender();
    for wire in &messages {
        let message = codec::decode(wire, Limits::default()).unwrap();
        if role == Role::Initiator {
            sender
                .try_send(&message, deadline)
                .unwrap()
                .wait()
                .await
                .unwrap();
            assert_eq!(
                timeout_at(deadline, session.receive())
                    .await
                    .unwrap()
                    .unwrap()
                    .bytes(),
                wire
            );
        } else {
            let received = if let Some(first) = first.take() {
                first
            } else {
                timeout_at(deadline, session.receive())
                    .await
                    .unwrap()
                    .unwrap()
            };
            assert_eq!(received.bytes(), wire);
            sender
                .try_send(&message, deadline)
                .unwrap()
                .wait()
                .await
                .unwrap();
        }
    }
    // Both peers enqueue their complete batch before consuming the other's batch.
    let tickets = messages
        .iter()
        .map(|wire| {
            sender
                .try_send(&codec::decode(wire, Limits::default()).unwrap(), deadline)
                .unwrap()
        })
        .collect::<Vec<_>>();
    for ticket in tickets {
        ticket.wait().await.unwrap();
    }
    for wire in &messages {
        assert_eq!(
            timeout_at(deadline, session.receive())
                .await
                .unwrap()
                .unwrap()
                .bytes(),
            wire
        );
    }
    session.shutdown().await;
    if let Some((manager, listener)) = listener {
        assert_eq!(manager.snapshot().unwrap().bindings[0].owners, 1);
        assert!(listener.is_live());
        drop(listener);
        manager.shutdown().await;
        println!("CHANNEL_LISTENER routed");
        println!("CHANNEL_MANAGER routed");
    }
    assert!(!sender.is_running());
    assert_eq!(budget.available(), (4 * 1024 * 1024, 4 * 1024 * 1024));
    println!("CHANNEL_MESSAGES 56");
}
