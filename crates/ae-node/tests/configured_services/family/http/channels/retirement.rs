use super::*;
use ae_channels::{
    admission::Admission,
    codec::{Data, Message},
    noise::{MAX_PLAINTEXT, Role, connection::Connection, session::Budget},
    opening::{self, Preference, Setup, Terms, reconnect},
    options::{self, Value},
};
use tokio::{
    net::TcpSocket,
    time::{Instant, timeout_at},
};

const MEMORY: usize = 64 * 1024 * 1024;
enum Transport {
    Fresh(Box<opening::Pending>),
    Returning(Box<reconnect::Transport>),
}
impl Transport {
    fn sender(&self) -> ae_channels::noise::session::Sender {
        match self {
            Self::Fresh(peer) => peer.sender(),
            Self::Returning(peer) => peer.sender(),
        }
    }
    fn close(self) -> opening::Closing {
        match self {
            Self::Fresh(peer) => peer.begin_shutdown(),
            Self::Returning(peer) => peer.begin_shutdown(),
        }
    }
}
async fn transport(
    returning: bool,
    admission: &Admission,
    budget: Budget,
    end: Instant,
) -> (Transport, Connection) {
    let listener = TcpSocket::new_v4().unwrap();
    listener.set_recv_buffer_size(1024).unwrap();
    listener.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let listener = listener.listen(1).unwrap();
    let address = listener.local_addr().unwrap();
    let property = |name, value| Value::Tuple(vec![Value::atom(name), Value::integer(value)]);
    let options = options::Connection {
        noise: Some(Value::List(vec![Value::Tuple(vec![
            Value::atom("tcp"),
            Value::List(vec![
                property("sndbuf", 1024),
                property("high_watermark", 2 * 1024 * 1024),
                property("low_watermark", 1024 * 1024),
            ]),
        ])])),
        ..Default::default()
    };
    let connect = async {
        if returning {
            Transport::Returning(Box::new(
                reconnect::Connecting::new(
                    reconnect::Binding {
                        chain: [7; 32],
                        channel: [9; 32],
                    },
                    admission,
                    Default::default(),
                )
                .unwrap()
                .connect_to(address, options, budget, end)
                .await
                .unwrap(),
            ))
        } else {
            let setup = Setup {
                chain_hash: [7; 32],
                minimum_depth: Preference::default(),
                terms: Terms {
                    initiator: [1; 32],
                    responder: [2; 32],
                    initiator_amount: 100.into(),
                    responder_amount: 50.into(),
                    push_amount: 7.into(),
                    channel_reserve: 7.into(),
                    lock_period: 10.into(),
                },
            };
            Transport::Fresh(Box::new(
                opening::Connecting::new(setup, admission, Default::default())
                    .unwrap()
                    .connect_to(address, options, budget, end)
                    .await
                    .unwrap(),
            ))
        }
    };
    let accept = async {
        let (socket, _) = listener.accept().await.unwrap();
        Connection::handshake(socket, Role::Responder, &[], Default::default(), end)
            .await
            .unwrap()
    };
    tokio::join!(connect, accept)
}
fn queue(peer: &Transport, count: usize, end: Instant) -> Vec<Vec<u8>> {
    (0..count)
        .map(|index| {
            let mut bytes = vec![42; MAX_PLAINTEXT - 35];
            bytes[0] = index as u8;
            let message = Message::Error(Data {
                channel_id: &[9; 32],
                data: &bytes,
            });
            peer.sender().post(&message, end).unwrap();
            message.encode(Default::default()).unwrap()
        })
        .collect()
}
async fn read(mut peer: Connection, expected: Vec<Vec<u8>>, end: Instant) {
    for bytes in expected {
        assert_eq!(peer.receive(end).await.unwrap().bytes(), bytes);
    }
    assert!(peer.receive(end).await.is_err());
}
async fn admitted(admission: &Admission, expected: usize, end: Instant) {
    timeout_at(end, async {
        while admission.admitted().unwrap() != expected {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn node_keeps_fresh_and_returning_output_after_cancelled_logical_waits() {
    for returning in [false, true] {
        let lab = Lab::new();
        let prepared =
            prepare(lab.services("on_demand", json!({"dev_mode":true}), Default::default()));
        let running = prepared
            .launch(commands(&lab), || Ok(Default::default()))
            .unwrap();
        let mut handle = running.handle();
        ready(&mut handle).await;
        let end = Instant::now() + Duration::from_secs(25);
        let admission = Admission::new(1, 1);
        let budget = Budget::new(MEMORY, MEMORY).unwrap();
        let (transport, peer) = transport(returning, &admission, budget.clone(), end).await;
        let expected = queue(&transport, 16, end);
        let started = Instant::now();
        let mut logical = handle.retire_channel_transport(transport.close());
        assert_eq!(handle.channels().unwrap().retiring, 1);
        assert!(
            timeout_at(started + Duration::from_millis(20), &mut logical)
                .await
                .is_err()
        );
        assert_eq!(admission.admitted().unwrap(), 1);
        if returning {
            // Permanently abandoning the receipt cannot drop node-owned output.
            drop(logical);
            admitted(&admission, 0, started + Duration::from_secs(6)).await;
        } else {
            timeout_at(started + Duration::from_secs(6), logical)
                .await
                .unwrap();
            assert_eq!(admission.admitted().unwrap(), 0);
        }
        assert!(started.elapsed() >= Duration::from_millis(4800));
        assert_eq!(handle.channels().unwrap().retiring, 1);
        assert!(budget.available().1 < MEMORY);
        handle.request_shutdown();
        let mut shutdown = Box::pin(running.wait());
        assert!(
            timeout_at(Instant::now() + Duration::from_millis(50), &mut shutdown)
                .await
                .is_err()
        );
        assert!(!handle.status().joined);
        assert!(!handle.channels().unwrap().joined);
        tokio::time::sleep_until(started + Duration::from_millis(6500)).await;
        read(peer, expected, end).await;
        let exit = timeout_at(end, shutdown).await.unwrap().unwrap();
        assert!(exit.status().joined);
        assert_eq!(handle.channels().unwrap().retiring, 0);
        assert_eq!(budget.available(), (MEMORY, MEMORY));
    }
}

#[tokio::test]
async fn full_retirement_registry_retains_fallback_admission_until_final_join() {
    let lab = Lab::new();
    let prepared = prepare(lab.services("on_demand", json!({"dev_mode":true}), Default::default()));
    let running = prepared
        .launch(commands(&lab), || Ok(Default::default()))
        .unwrap();
    let mut handle = running.handle();
    ready(&mut handle).await;
    let end = Instant::now() + Duration::from_secs(30);
    let admission = Admission::new(129, 129);
    let memory = 512 * 1024 * 1024;
    let budget = Budget::new(memory, memory).unwrap();
    let mut clients = Vec::new();
    let mut peers = Vec::new();
    // Two frames fit in OS buffers on some hosts. Use the already tested
    // sixteen-frame delayed-reader workload so every final join stays pending.
    for _ in 0..129 {
        let (client, peer) = transport(false, &admission, budget.clone(), end).await;
        let expected = queue(&client, 16, end);
        clients.push(client);
        peers.push((peer, expected));
    }
    let overflow = clients.pop().unwrap();
    for client in clients {
        drop(handle.retire_channel_transport(client.close()));
    }
    assert_eq!(handle.channels().unwrap().retiring, 128);
    let mut fallback = handle.retire_channel_transport(overflow.close());
    assert_eq!(handle.channels().unwrap().retiring, 128);
    admitted(&admission, 1, Instant::now() + Duration::from_secs(6)).await;
    assert!(
        timeout_at(Instant::now() + Duration::from_millis(20), &mut fallback)
            .await
            .is_err()
    );
    assert_eq!(admission.admitted().unwrap(), 1);
    assert_eq!(handle.channels().unwrap().retiring, 128);
    handle.request_shutdown();
    let mut shutdown = Box::pin(running.wait());
    assert!(
        timeout_at(Instant::now() + Duration::from_millis(20), &mut shutdown)
            .await
            .is_err()
    );
    let mut readers = tokio::task::JoinSet::new();
    for (peer, expected) in peers {
        readers.spawn(read(peer, expected, end));
    }
    timeout_at(end, fallback).await.unwrap();
    while let Some(result) = readers.join_next().await {
        result.unwrap();
    }
    assert_eq!(admission.admitted().unwrap(), 0);
    assert!(
        timeout_at(end, shutdown)
            .await
            .unwrap()
            .unwrap()
            .status()
            .joined
    );
    assert_eq!(handle.channels().unwrap().retiring, 0);
    assert_eq!(budget.available(), (memory, memory));
}
