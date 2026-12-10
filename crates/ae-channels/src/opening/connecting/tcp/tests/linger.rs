use super::*;
use crate::noise::{cleanup, socket::Linger};

fn options(values: &[(bool, &str)]) -> Options {
    Options {
        noise: Some(Value::List(vec![Value::Tuple(vec![
            Value::atom("tcp"),
            Value::List(
                values
                    .iter()
                    .map(|(enabled, value)| {
                        Value::Tuple(vec![
                            Value::atom("linger"),
                            Value::Tuple(vec![
                                Value::atom(if *enabled { "true" } else { "false" }),
                                value
                                    .parse()
                                    .map(Value::Integer)
                                    .unwrap_or_else(|_| Value::atom(value)),
                            ]),
                        ])
                    })
                    .collect(),
            ),
        ])])),
        ..Default::default()
    }
}

#[tokio::test]
async fn native_linger_integer_wrapping_precedence_and_os_readback() {
    let fixture: Json = serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/erlang_darwin_linger_options.json"
    ))
    .unwrap();
    assert_eq!(fixture["initial"].as_array().unwrap().len(), 29);
    let owner = cleanup::Owner::new(64, 2).unwrap();
    let handle = owner.handle();
    for row in fixture["initial"].as_array().unwrap() {
        let values: Vec<_> = row["options"]
            .as_array()
            .unwrap()
            .iter()
            .map(|p| (p[0].as_bool().unwrap(), p[1].as_str().unwrap()))
            .collect();
        let original = options(&values);
        let restored = Options::normalize(&Default::default(), &original.terms()).unwrap();
        assert_eq!(restored, original);
        if row["effective"].is_null() {
            assert!(restored.outgoing_tcp().is_err());
            continue;
        }
        let tcp = restored.outgoing_tcp().unwrap();
        let (enabled, integer) = values.last().unwrap();
        let integer: num_bigint::BigInt = integer.parse().unwrap();
        use num_traits::ToPrimitive;
        let wrapped = (integer & num_bigint::BigInt::from(u32::MAX))
            .to_u32()
            .unwrap() as i32;
        assert_eq!(
            tcp.linger,
            Some(Linger {
                enabled: *enabled,
                value: wrapped
            })
        );
        let prepared = prepare("127.0.0.1:1".parse().unwrap(), &tcp, Some(&handle)).unwrap();
        assert_eq!(prepared.close.discard, *enabled && wrapped == 0);
        #[cfg(target_vendor = "apple")]
        assert_eq!(
            prepared.close.effective,
            Linger {
                enabled: row["effective"][0].as_bool().unwrap(),
                value: row["effective"][1].as_i64().unwrap() as i32
            },
            "{}",
            row["name"]
        );
        drop(prepared);
    }
    // Separate setopts operations preserve the prior OS value on an ignored
    // setter error; they are not duplicate properties in one initial list.
    for row in fixture["sequential"].as_array().unwrap() {
        let values = row["options"].as_array().unwrap();
        let initial = options(&[(
            values[0][0].as_bool().unwrap(),
            values[0][1].as_str().unwrap(),
        )])
        .outgoing_tcp()
        .unwrap();
        let prepared = prepare("127.0.0.1:1".parse().unwrap(), &initial, Some(&handle)).unwrap();
        let next = Linger {
            enabled: values[1][0].as_bool().unwrap(),
            value: values[1][1].as_str().unwrap().parse().unwrap(),
        };
        let actual = crate::noise::socket::apply(&prepared.socket, next);
        assert_eq!(actual.discard, next.enabled && next.value == 0);
        #[cfg(target_vendor = "apple")]
        assert_eq!(
            actual.effective,
            Linger {
                enabled: row["effective"][0].as_bool().unwrap(),
                value: row["effective"][1].as_i64().unwrap() as i32
            }
        );
        drop(prepared);
    }
    owner.finish().await;
    assert!(handle.status().joined);
}

#[tokio::test]
async fn cancelled_connect_future_retains_cleanup_and_pool_capacity() {
    let owner = cleanup::Owner::new(1, 1).unwrap();
    let handle = owner.handle();
    let tcp = options(&[(true, "1")]).outgoing_tcp().unwrap();
    let address = "127.0.0.1:1".parse().unwrap();
    let prepared = prepare(address, &tcp, Some(&handle)).unwrap();
    let done = prepared.lease.as_ref().unwrap().completion();
    let attempt = prepared.connect(address);
    assert_eq!(handle.status().active, 1);
    assert!(
        matches!(prepare(address, &tcp, Some(&handle)), Err(e) if e.kind() == std::io::ErrorKind::WouldBlock)
    );
    // This connect future has never been polled, yet its custody is complete.
    drop(attempt);
    owner.finish().await;
    assert!(*done.borrow());
    assert!(handle.status().joined);
    assert!(
        matches!(prepare(address, &tcp, None), Err(e) if e.kind() == std::io::ErrorKind::InvalidInput)
    );
}

#[tokio::test]
async fn failed_and_cancelled_noise_attempts_remain_under_socket_cleanup() {
    use tokio::io::AsyncReadExt;
    let owner = cleanup::Owner::new(8, 2).unwrap();
    let handle = owner.handle();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let mut saved = options(&[(true, "1")]);
    let Some(Value::List(properties)) = &mut saved.noise else {
        panic!()
    };
    properties.push(Value::Tuple(vec![
        Value::atom("timeout"),
        Value::integer(50),
    ]));
    let config = Config {
        socket_cleanup: Some(handle.clone()),
        connect_retry: ConnectRetry {
            attempts: 2,
            tcp_timeout: Duration::from_millis(200),
            delay: Duration::from_millis(20),
        },
        ..Default::default()
    };
    let server = async {
        let mut peers = Vec::new();
        for _ in 0..2 {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0; 34];
            stream.read_exact(&mut request).await.unwrap();
            peers.push(stream);
        }
        peers
    };
    let (result, peers) = tokio::time::timeout_at(deadline(), async {
        tokio::join!(
            super::super::super::connect(address, &config, &saved, deadline()),
            server
        )
    })
    .await
    .unwrap();
    assert!(matches!(result, Err(crate::opening::Error::ConnectTimeout)));
    drop(peers);

    // Cancel a real in-flight Noise receive after its TCP/first record reached
    // the peer, rather than only cancelling an unpolled async block.
    let saved = options(&[(true, "1")]);
    let mut attempt = Box::pin(super::super::super::connect(
        address,
        &config,
        &saved,
        deadline(),
    ));
    let peer = tokio::select! {
        result = &mut attempt => panic!("attempt ended before cancellation: {}", result.is_ok()),
        result = async {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0; 34];
            stream.read_exact(&mut request).await.unwrap();
            stream
        } => result,
    };
    assert!(handle.status().active > 0);
    drop(attempt);
    owner.finish().await;
    assert!(handle.status().joined);
    drop(peer);
}

#[cfg(target_vendor = "apple")]
#[tokio::test]
async fn darwin_linger_uses_native_ticks_separately_from_port_timer_seconds() {
    use nix::sys::socket::{getsockopt, sockopt};
    let owner = cleanup::Owner::new(1, 1).unwrap();
    let handle = owner.handle();
    let prepared = prepare(
        "127.0.0.1:1".parse().unwrap(),
        &options(&[(true, "100")]).outgoing_tcp().unwrap(),
        Some(&handle),
    )
    .unwrap();
    assert_eq!(
        prepared.close,
        crate::noise::socket::CloseOptions {
            effective: Linger {
                enabled: true,
                value: 100
            },
            discard: false
        }
    );
    let seconds = getsockopt(&prepared.socket, sockopt::LingerSec).unwrap();
    assert_eq!((seconds.l_onoff, seconds.l_linger), (1, 1));
    drop(prepared);
    owner.finish().await;
}
