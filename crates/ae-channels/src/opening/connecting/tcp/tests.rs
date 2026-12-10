use super::*;
use crate::{
    codec::Message,
    noise::{self, connection::Connection},
    opening::{Config, ConnectRetry},
    options::{Connection as Options, Value},
};
use serde_json::Value as Json;
use std::time::Duration;
use tokio::{net::TcpListener, time::Instant};

fn term(row: &Json) -> Value {
    if let Some(atom) = row["atom"].as_str() {
        Value::atom(atom)
    } else if let Some(integer) = row["integer"].as_str() {
        Value::Integer(integer.parse().unwrap())
    } else if let Some(list) = row["list"].as_array() {
        Value::List(list.iter().map(term).collect())
    } else if let Some(tuple) = row["tuple"].as_array() {
        Value::Tuple(tuple.iter().map(term).collect())
    } else {
        panic!("unexpected TCP reference term: {row}")
    }
}
fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(5)
}
fn inspect(socket: &TcpSocket, row: &Json) {
    for property in row["socket_options"]["list"].as_array().unwrap() {
        let fields = property["tuple"].as_array().unwrap();
        let expected = &fields[1];
        match fields[0]["atom"].as_str().unwrap() {
            "nodelay" => assert_eq!(socket.nodelay().unwrap(), expected["atom"] == "true"),
            "keepalive" => assert_eq!(socket.keepalive().unwrap(), expected["atom"] == "true"),
            "reuseaddr" => assert_eq!(socket.reuseaddr().unwrap(), expected["atom"] == "true"),
            "linger" => {
                let enabled = expected["tuple"][0]["atom"] == "true";
                let seconds: i32 = expected["tuple"][1]["integer"]
                    .as_str()
                    .unwrap()
                    .parse()
                    .unwrap();
                #[cfg(unix)]
                {
                    use nix::sys::socket::{getsockopt, sockopt};
                    let actual = getsockopt(socket, sockopt::Linger).unwrap();
                    assert_eq!((actual.l_onoff != 0, actual.l_linger), (enabled, seconds));
                }
                #[cfg(not(unix))]
                assert_eq!(
                    socket.linger().unwrap(),
                    enabled.then_some(Duration::from_secs(seconds as u64))
                );
            }
            // The OS can resize these during a connection. The explicitly
            // requested sizes are checked separately before connecting.
            "sndbuf" | "recbuf" => {}
            other => panic!("unexpected socket property: {other}"),
        }
    }
}

#[tokio::test]
async fn native_tcp_flags_survive_handshake_and_cached_option_restoration() {
    let cleanup = crate::noise::cleanup::Owner::new(8, 2).unwrap();
    let cleanup_handle = cleanup.handle();
    let fixture: Json = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/erlang_channel_tcp_options.json"
    ))
    .unwrap();
    let cases = fixture["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 12);
    for row in cases {
        assert_eq!(row["roundtrip"], true);
        let original = Options {
            noise: Some(term(&row["options"])),
            ..Default::default()
        };
        let restored = Options::normalize(&Default::default(), &original.terms()).unwrap();
        assert_eq!(restored, original);
        if !cfg!(unix) && row["case_name"] == "linger_enabled" {
            continue;
        }
        let tcp = restored.outgoing_tcp().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let prepared = prepare(address, &tcp, Some(&cleanup_handle)).unwrap();
        inspect(&prepared.socket, row);
        if row["case_name"] == "buffers" || row["case_name"] == "buffer_last" {
            assert_eq!(tcp.send_buffer, Some(32768));
            assert_eq!(tcp.receive_buffer, Some(32768));
            // Linux reports twice the requested buffer allowance; Darwin
            // reports the request before a connection's autotuning starts.
            assert!((32768..=65536).contains(&prepared.socket.send_buffer_size().unwrap()));
            assert!((32768..=65536).contains(&prepared.socket.recv_buffer_size().unwrap()));
        } else {
            assert_eq!((tcp.send_buffer, tcp.receive_buffer), (None, None));
        }
        drop(prepared);
        let client = async {
            let mut connection = super::super::connect(
                address,
                &Config {
                    socket_cleanup: Some(cleanup_handle.clone()),
                    ..Default::default()
                },
                &restored,
                deadline(),
            )
            .await
            .unwrap();
            connection
                .send(
                    &Message::Leave {
                        channel_id: &[9; 32],
                    },
                    deadline(),
                )
                .await
                .unwrap();
            assert!(
                matches!(connection.receive(deadline()).await.unwrap().message().unwrap(), Message::LeaveAck { channel_id } if channel_id == [9;32])
            );
            let (stream, _, _) = connection.into_parts().unwrap();
            #[cfg(unix)]
            inspect(&stream.inspect_copy().unwrap(), row);
            #[cfg(not(unix))]
            inspect(&TcpSocket::from_std_stream(stream.into_std().unwrap()), row);
        };
        let server = async {
            let (stream, _) = listener.accept().await.unwrap();
            // A caller's responder socket settings must also survive the
            // handshake; test both values across the native case table.
            stream.set_nodelay(tcp.nodelay).unwrap();
            let mut connection = Connection::handshake(
                stream,
                noise::Role::Responder,
                &[],
                Default::default(),
                deadline(),
            )
            .await
            .unwrap();
            assert!(
                matches!(connection.receive(deadline()).await.unwrap().message().unwrap(), Message::Leave { channel_id } if channel_id == [9;32])
            );
            connection
                .send(
                    &Message::LeaveAck {
                        channel_id: &[9; 32],
                    },
                    deadline(),
                )
                .await
                .unwrap();
            let (stream, _, _) = connection.into_parts().unwrap();
            assert_eq!(stream.nodelay().unwrap(), tcp.nodelay);
        };
        tokio::join!(client, server);
    }
    cleanup.finish().await;
    assert!(cleanup_handle.status().joined);
}

#[tokio::test]
async fn configured_tcp_socket_tries_later_resolved_addresses() {
    let first = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let refused = first.local_addr().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ready = listener.local_addr().unwrap();
    drop(first);
    let options = Options {
        noise: Some(Value::List(vec![Value::Tuple(vec![
            Value::atom("tcp"),
            Value::List(vec![Value::Tuple(vec![
                Value::atom("nodelay"),
                Value::atom("true"),
            ])]),
        ])])),
        ..Default::default()
    };
    let config = Config {
        connect_retry: ConnectRetry {
            attempts: 1,
            ..Default::default()
        },
        ..Default::default()
    };
    let addresses = [refused, ready];
    let client = super::super::connect(addresses.as_slice(), &config, &options, deadline());
    let server = async {
        let (socket, _) = listener.accept().await.unwrap();
        Connection::handshake(
            socket,
            noise::Role::Responder,
            &[],
            Default::default(),
            deadline(),
        )
        .await
        .unwrap()
    };
    let (client, server) = tokio::join!(client, server);
    let client = client.unwrap();
    assert_eq!(client.handshake_hash(), server.handshake_hash());
    let (socket, _, _) = client.into_parts().unwrap();
    assert_eq!(socket.peer_addr().unwrap(), ready);
    assert!(socket.nodelay().unwrap());
}

#[cfg(unix)]
mod linger;

#[tokio::test]
async fn native_address_defaults_leave_zero_port_unbound_until_connect() {
    let property = |key: &str, value| Value::Tuple(vec![Value::atom(key), value]);
    for ip in [
        std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
        std::net::IpAddr::V6(std::net::Ipv6Addr::LOCALHOST),
    ] {
        for (name, properties, bound_before_connect) in [
            ("absent", vec![], false),
            (
                "zero_port",
                vec![property("port", Value::integer(0))],
                false,
            ),
            (
                "undefined_ip",
                vec![property("ip", Value::atom("undefined"))],
                false,
            ),
            (
                "undefined_ifaddr_zero_port",
                vec![
                    property("ifaddr", Value::atom("undefined")),
                    property("port", Value::integer(0)),
                ],
                false,
            ),
            (
                "explicit_any_zero_port",
                vec![
                    property("ip", Value::atom("any")),
                    property("port", Value::integer(0)),
                ],
                true,
            ),
            (
                "explicit_loopback",
                vec![property("ifaddr", Value::atom("loopback"))],
                true,
            ),
        ] {
            let listener = TcpListener::bind((ip, 0)).await.unwrap();
            let address = listener.local_addr().unwrap();
            let mut tcp = vec![Value::atom(if ip.is_ipv4() { "inet" } else { "inet6" })];
            tcp.extend(properties);
            let mut options = Options::for_socket(address, noise::Role::Initiator, &[]);
            options.noise = Some(Value::List(vec![property("tcp", Value::List(tcp))]));
            let restored = Options::normalize(&Default::default(), &options.terms()).unwrap();
            assert_eq!(restored, options);
            let prepared = socket(address, &restored.outgoing_tcp().unwrap()).unwrap();
            let before = prepared.local_addr().unwrap();
            // Observe the real socket before connect: an explicit wildcard
            // bind has already allocated a port, whereas native open/8 leaves
            // the default address/zero-port combination unbound.
            assert_eq!(before.port() != 0, bound_before_connect, "{ip} {name}");
            let client = tokio::time::timeout_at(deadline(), prepared.connect(address));
            let server = tokio::time::timeout_at(deadline(), listener.accept());
            let (client, server) = tokio::join!(client, server);
            let client = client.unwrap().unwrap();
            let (_server, observed) = server.unwrap().unwrap();
            assert_eq!(client.local_addr().unwrap(), observed);
            assert_eq!(observed.ip(), ip);
            assert_ne!(observed.port(), 0);
            if bound_before_connect {
                assert_eq!(observed.port(), before.port());
            }
        }
    }
}

mod watermarks;
