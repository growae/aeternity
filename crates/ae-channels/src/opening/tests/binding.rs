use super::*;
use crate::options::{Connection as Options, Value};

fn cases() -> Vec<J> {
    let value: J = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_channel_tcp_binding.json"
    ))
    .unwrap();
    let cases = value["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 17);
    let precedence: J = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_channel_tcp_binding_precedence.json"
    ))
    .unwrap();
    let overrides = precedence["cases"].as_array().unwrap();
    assert_eq!(overrides.len(), 14);
    let defaults: J = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_channel_tcp_binding_defaults.json"
    ))
    .unwrap();
    let defaults = defaults["cases"].as_array().unwrap();
    assert_eq!(defaults.len(), 7);
    let sockaddr: J = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_channel_tcp_sockaddr_overrides.json"
    ))
    .unwrap();
    let sockaddr = sockaddr["cases"].as_array().unwrap();
    assert_eq!(sockaddr.len(), 18);
    cases
        .iter()
        .chain(overrides)
        .chain(defaults)
        .chain(sockaddr)
        .cloned()
        .collect()
}
fn ports(value: &mut Value, source: u16, peer: u16) {
    match value {
        Value::Atom(name) if name == "source_port" => *value = Value::integer(source),
        Value::Atom(name) if name == "peer_port" => *value = Value::integer(peer),
        Value::Tuple(values) | Value::List(values) => {
            for value in values {
                ports(value, source, peer);
            }
        }
        Value::Map(values) => {
            for value in values.values_mut() {
                ports(value, source, peer);
            }
        }
        _ => {}
    }
}
async fn configured(row: &J) -> (TcpListener, String, u16, Options, Option<TcpListener>) {
    let ip: std::net::IpAddr = if row["family"] == "inet6" {
        "::1"
    } else {
        "127.0.0.1"
    }
    .parse()
    .unwrap();
    let listener = TcpListener::bind((ip, 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    let reserved = TcpListener::bind((ip, 0)).await.unwrap();
    let source = reserved.local_addr().unwrap().port();
    let mut options = Options::for_socket(address, noise::Role::Initiator, &[]);
    options.host = Some(connection_options::term(&row["host"]));
    let mut tcp = connection_options::term(&row["options"]);
    ports(&mut tcp, source, address.port());
    options.noise = Some(tcp);
    let target = if matches!(options.host, Some(Value::List(_))) {
        format!("localhost:{}", address.port())
    } else {
        address.to_string()
    };
    // Keep a discarded map port unavailable until after the roundtrip. This
    // proves it is ignored without relying on ephemeral-port allocation order.
    let reservation = if row["requested_port_discarded"] == true {
        Some(reserved)
    } else {
        drop(reserved);
        None
    };
    (listener, target, source, options, reservation)
}
async fn peer(listener: TcpListener, row: &J, source: u16) -> Connection {
    let (socket, observed) = timeout_at(deadline(), listener.accept())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(observed.ip().is_ipv6(), row["family"] == "inet6");
    assert_eq!(
        Options::for_socket(observed, noise::Role::Initiator, &[]).host,
        Some(connection_options::term(&row["local_ip"]))
    );
    assert_eq!(row["peer_observed_local"], true);
    if row["requested_port_used"] == true {
        assert_eq!(observed.port(), source);
    } else if row["requested_port_discarded"] == true {
        assert_ne!(observed.port(), source);
    }
    Connection::handshake(
        socket,
        noise::Role::Responder,
        &[],
        Default::default(),
        deadline(),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn new_channels_bind_native_source_endpoints_and_select_address_families() {
    for row in cases() {
        let (listener, target, source, options, _reservation) = configured(&row).await;
        let admission = admission::Admission::new(4, 4);
        let budget = Budget::new(MEMORY, MEMORY).unwrap();
        let client = async {
            let mut pending = Connecting::new(setup(), &admission, Default::default())
                .unwrap()
                .connect_to(target, options.clone(), budget.clone(), deadline())
                .await
                .unwrap();
            pending
                .sender()
                .try_send(&pending.open(key(9)).unwrap(), deadline())
                .unwrap()
                .wait()
                .await
                .unwrap();
            let frame = pending.receive().await.unwrap();
            let Message::ChannelAccept(message) = frame.message().unwrap() else {
                panic!()
            };
            pending.check_accept(&message).unwrap();
            drop(frame);
            let accepted = pending.finish().unwrap();
            assert_eq!(accepted.connection_options(), &options);
            accepted.shutdown().await;
        };
        let server = async {
            let mut connection = peer(listener, &row, source).await;
            let frame = connection.receive(deadline()).await.unwrap();
            let Message::ChannelOpen(message) = frame.message().unwrap() else {
                panic!()
            };
            let mut negotiation = Negotiation::new(setup(), noise::Role::Responder).unwrap();
            negotiation.receive_open(&message).unwrap();
            connection
                .send(&negotiation.accept().unwrap(), deadline())
                .await
                .unwrap();
        };
        tokio::join!(client, server);
        assert_eq!(admission.admitted().unwrap(), 0);
        eventually(|| budget.available() == (MEMORY, MEMORY)).await;
    }
}

#[tokio::test]
async fn returning_channels_restore_native_binding_terms_before_reestablishment() {
    for row in cases() {
        let (listener, target, source, options, _reservation) = configured(&row).await;
        let restored = Options::normalize(&Default::default(), &options.terms()).unwrap();
        assert_eq!(restored, options);
        let (binding, state, raw) = reconnect::restored();
        let admission = admission::Admission::new(4, 4);
        let budget = Budget::new(MEMORY, MEMORY).unwrap();
        let client = async {
            let mut transport =
                super::super::reconnect::Connecting::new(binding, &admission, Default::default())
                    .unwrap()
                    .connect_to(target, restored, budget.clone(), deadline())
                    .await
                    .unwrap();
            transport
                .sender()
                .try_send(
                    &Message::ChannelReestablish(codec::Reestablish {
                        chain_hash: &binding.chain,
                        channel_id: &binding.channel,
                        tx: &raw,
                    }),
                    deadline(),
                )
                .unwrap()
                .wait()
                .await
                .unwrap();
            let frame = transport.receive(deadline()).await.unwrap();
            assert!(
                matches!(frame.message().unwrap(), Message::ChannelReestablishAck(message) if message.tx == raw)
            );
            drop(frame);
            let accepted = transport
                .into_accepted(
                    Parameters::from(&setup().terms),
                    None,
                    state,
                    VecDeque::new(),
                )
                .unwrap();
            assert_eq!(accepted.connection_options(), &options);
            accepted.shutdown().await;
        };
        let server = async {
            let mut connection = peer(listener, &row, source).await;
            let frame = connection.receive(deadline()).await.unwrap();
            assert!(
                matches!(frame.message().unwrap(), Message::ChannelReestablish(message) if message.tx == raw)
            );
            connection
                .send(
                    &Message::ChannelReestablishAck(codec::Reestablish {
                        chain_hash: &binding.chain,
                        channel_id: &binding.channel,
                        tx: &raw,
                    }),
                    deadline(),
                )
                .await
                .unwrap();
        };
        tokio::join!(client, server);
        assert_eq!(admission.admitted().unwrap(), 0);
        eventually(|| budget.available() == (MEMORY, MEMORY)).await;
    }
}
