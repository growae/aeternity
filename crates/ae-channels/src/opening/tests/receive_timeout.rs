use super::*;
use crate::options::{Connection as Options, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

struct Case {
    name: String,
    options: Options,
    delay: Duration,
    chunk: usize,
    connected: bool,
}
fn fixture() -> J {
    serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_channel_receive_timeout.json"
    ))
    .unwrap()
}
fn cases() -> Vec<Case> {
    let fixture = fixture();
    let rows = fixture["cases"].as_array().unwrap();
    assert_eq!(rows.len(), 7);
    rows.iter()
        .map(|row| Case {
            name: row["case_name"].as_str().unwrap().into(),
            options: Options {
                noise: Some(connection_options::term(&row["options"])),
                ..Default::default()
            },
            delay: Duration::from_millis(row["delay_ms"].as_u64().unwrap()),
            chunk: row["chunk_bytes"].as_u64().unwrap() as usize,
            connected: row["result"] == "connected",
        })
        .collect()
}
fn config() -> Config {
    Config {
        // The responder attachment allowance must not cap this initiator.
        connect_timeout: Duration::from_millis(1),
        connect_retry: ConnectRetry {
            attempts: 1,
            tcp_timeout: Duration::from_secs(1),
            delay: Duration::from_millis(1),
        },
        ..Default::default()
    }
}
async fn peer(
    listener: TcpListener,
    delay: Duration,
    chunk: usize,
    mut stop: oneshot::Receiver<()>,
) -> [u8; 64] {
    timeout_at(deadline(), async {
        let (mut socket, _) = listener.accept().await.unwrap();
        socket.set_nodelay(true).unwrap();
        let mut prefix = [0; 2];
        socket.read_exact(&mut prefix).await.unwrap();
        let mut initial = vec![0; usize::from(u16::from_be_bytes(prefix))];
        socket.read_exact(&mut initial).await.unwrap();
        let mut handshake = noise::Handshake::new(noise::Role::Responder, &[]).unwrap();
        assert!(handshake.read(&initial).unwrap().is_empty());
        let reply = handshake.write(&[]).unwrap();
        let state = handshake.finish().unwrap();
        let hash = *state.handshake_hash();
        let mut packet = (reply.len() as u16).to_be_bytes().to_vec();
        packet.extend(reply);
        for bytes in packet.chunks(chunk) {
            tokio::select! {
                biased;
                _ = &mut stop => return hash,
                _ = tokio::time::sleep(delay) => {}
            }
            socket.write_all(bytes).await.unwrap();
        }
        let _ = stop.await;
        hash
    })
    .await
    .unwrap()
}

#[test]
fn saved_receive_timeout_properties_match_native_defaults_precedence_and_integer_domain() {
    for case in cases() {
        let expected = match case.name.as_str() {
            "default" | "infinity" | "first_infinity_wins" => None,
            "finite_ready" | "progress_resets_timeout" => Some(Duration::from_millis(100)),
            "finite_idle" | "first_finite_wins" => Some(Duration::from_millis(40)),
            _ => panic!(),
        };
        assert_eq!(case.options.outgoing_receive_timeout().unwrap(), expected);
    }
    assert_eq!(Options::default().outgoing_receive_timeout().unwrap(), None);
    let fixture = fixture();
    let values = fixture["receive_values"].as_array().unwrap();
    assert_eq!(values.len(), 4);
    for row in values {
        let milliseconds: BigInt = row["value"].as_str().unwrap().parse().unwrap();
        let options = Options {
            noise: Some(Value::List(vec![Value::Tuple(vec![
                Value::atom("timeout"),
                Value::Integer(milliseconds.clone()),
            ])])),
            ..Default::default()
        };
        if row["result"] == "invalid" {
            assert!(options.outgoing_receive_timeout().is_err());
        } else {
            let value: u64 = milliseconds.try_into().unwrap();
            assert_eq!(
                options.outgoing_receive_timeout().unwrap(),
                Some(Duration::from_millis(value))
            );
        }
    }
}

#[tokio::test]
async fn handshake_receive_timeout_matches_native_delayed_and_progressing_replies() {
    for case in cases() {
        let listener = TcpListener::bind(address()).await.unwrap();
        let socket = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (stop, stopped) = oneshot::channel();
        let server = tokio::spawn(peer(listener, case.delay, case.chunk, stopped));
        let start = Instant::now();
        let result = Connection::handshake_with_receive_timeout(
            socket,
            noise::Role::Initiator,
            &[],
            Default::default(),
            case.options.outgoing_receive_timeout().unwrap(),
            deadline(),
        )
        .await;
        stop.send(()).unwrap();
        let expected_hash = server.await.unwrap();
        if case.connected {
            let mut connection = result.unwrap();
            assert_eq!(connection.handshake_hash(), Some(&expected_hash));
            if case.name == "progress_resets_timeout" {
                assert!(start.elapsed() > Duration::from_millis(100));
            }
            connection.close();
        } else {
            assert!(
                matches!(result, Err(noise::connection::Error::Timeout)),
                "{}",
                case.name
            );
        }
    }
}

async fn connectors(returning: bool) {
    for case in cases() {
        let a = admission::Admission::new(1, 1);
        let b = Budget::new(MEMORY, MEMORY).unwrap();
        let listener = TcpListener::bind(address()).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel();
        let server = tokio::spawn(peer(listener, case.delay, case.chunk, stopped));
        let result = if returning {
            let (binding, state, _) = reconnect::restored();
            match super::super::reconnect::Connecting::new(binding, &a, config())
                .unwrap()
                .connect_to(addr, case.options.clone(), b.clone(), deadline())
                .await
            {
                Ok(transport) => {
                    let channel = transport
                        .into_accepted(
                            Parameters::from(&setup().terms),
                            None,
                            state,
                            VecDeque::new(),
                        )
                        .unwrap();
                    assert_eq!(channel.connection_options(), &case.options);
                    channel.shutdown().await;
                    Ok(())
                }
                Err(error) => Err(error),
            }
        } else {
            match Connecting::new(setup(), &a, config())
                .unwrap()
                .connect_to(addr, case.options.clone(), b.clone(), deadline())
                .await
            {
                Ok(pending) => {
                    assert_eq!(pending.channel.connection_options(), &case.options);
                    pending.shutdown().await;
                    Ok(())
                }
                Err(error) => Err(error),
            }
        };
        stop.send(()).unwrap();
        server.await.unwrap();
        if case.connected {
            result.unwrap();
        } else {
            assert!(
                matches!(result, Err(Error::ConnectTimeout)),
                "{}",
                case.name
            );
        }
        assert_eq!(a.admitted().unwrap(), 0);
        eventually(|| b.available() == (MEMORY, MEMORY)).await;
    }
}
#[tokio::test]
async fn new_channel_connector_consumes_native_receive_timeouts() {
    connectors(false).await;
}
#[tokio::test]
async fn returning_channel_connector_consumes_native_receive_timeouts() {
    connectors(true).await;
}

#[tokio::test]
async fn infinite_handshake_wait_still_obeys_both_connector_deadlines_and_owner_cancellation() {
    for returning in [false, true] {
        for cancel in [false, true] {
            let a = admission::Admission::new(1, 1);
            let b = Budget::new(MEMORY, MEMORY).unwrap();
            let listener = TcpListener::bind(address()).await.unwrap();
            let addr = listener.local_addr().unwrap();
            let options = Options {
                noise: Some(Value::List(vec![Value::Tuple(vec![
                    Value::atom("timeout"),
                    Value::atom("infinity"),
                ])])),
                ..Default::default()
            };
            let end = if cancel {
                deadline()
            } else {
                Instant::now() + Duration::from_millis(100)
            };
            let mut operation = Box::pin(async {
                if returning {
                    let (binding, _, _) = reconnect::restored();
                    let channel = super::super::reconnect::Connecting::new(binding, &a, config())
                        .unwrap()
                        .connect_to(addr, options, b.clone(), end)
                        .await?;
                    channel.shutdown().await;
                } else {
                    let pending = Connecting::new(setup(), &a, config())
                        .unwrap()
                        .connect_to(addr, options, b.clone(), end)
                        .await?;
                    pending.shutdown().await;
                }
                Ok::<(), Error>(())
            });
            let (accepted, pending) = tokio::join!(
                listener.accept(),
                timeout(Duration::from_millis(20), &mut operation)
            );
            let mut socket = accepted.unwrap().0;
            assert!(pending.is_err());
            let mut initial = [0; 34];
            timeout_at(deadline(), socket.read_exact(&mut initial))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(&initial[..2], &[0, 32]);
            assert_eq!(a.admitted().unwrap(), 1);
            if cancel {
                drop(operation);
            } else {
                assert!(matches!(operation.await, Err(Error::Timeout)));
            }
            assert_eq!(a.admitted().unwrap(), 0);
            assert_eq!(
                timeout_at(deadline(), socket.read(&mut [0; 1]))
                    .await
                    .unwrap()
                    .unwrap(),
                0
            );
            assert_eq!(b.available(), (MEMORY, MEMORY));
        }
    }
}
