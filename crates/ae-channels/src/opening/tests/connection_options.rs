use super::*;
use crate::options::{Connection as Options, Value};

pub(super) fn term(row: &J) -> Value {
    if let Some(atom) = row["atom"].as_str() {
        Value::atom(atom)
    } else if let Some(integer) = row["integer"].as_str() {
        Value::Integer(integer.parse().unwrap())
    } else if let Some(binary) = row["binary"].as_str() {
        Value::Binary(hex::decode(binary).unwrap())
    } else if let Some(list) = row["list"].as_array() {
        Value::List(list.iter().map(term).collect())
    } else if let Some(tuple) = row["tuple"].as_array() {
        Value::Tuple(tuple.iter().map(term).collect())
    } else if let Some(map) = row["map"].as_array() {
        Value::Map(
            map.iter()
                .map(|pair| (term(&pair[0]), term(&pair[1])))
                .collect(),
        )
    } else {
        panic!("unknown reference term: {row}")
    }
}
fn cases() -> Vec<(Options, Vec<u8>, Vec<u8>)> {
    let fixture: J = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_channel_connection_prologue.json"
    ))
    .unwrap();
    let tcp: J = serde_json::from_str(include_str!(
        "../../../tests/fixtures/erlang_channel_tcp_options.json"
    ))
    .unwrap();
    let cases = fixture["cases"].as_array().unwrap();
    let tcp_cases = tcp["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 6);
    assert_eq!(tcp_cases.len(), 12);
    cases
        .iter()
        .chain(tcp_cases)
        .filter(|row| cfg!(unix) || row["case_name"] != "linger_enabled")
        .map(|row| {
            assert_eq!(row["roundtrip"], true);
            let options = Options {
                noise: Some(term(&row["options"])),
                ..Default::default()
            };
            let Value::Binary(prologue) = term(&row["prologue"]) else {
                panic!()
            };
            let Value::Binary(wire) = term(&row["wire"]) else {
                panic!()
            };
            (options, prologue, wire)
        })
        .collect()
}
fn resources(prologue: Vec<u8>) -> (admission::Admission, routing::Router, Manager, Budget) {
    let admission = admission::Admission::new(8, 8);
    let router = routing::Router::new(Default::default()).unwrap();
    let budget = Budget::new(MEMORY, MEMORY).unwrap();
    let manager = Manager::new(
        router.clone(),
        budget.clone(),
        Intake::new(8).unwrap(),
        crate::listener::Config {
            prologue,
            ..Default::default()
        },
        Default::default(),
    )
    .unwrap();
    (admission, router, manager, budget)
}
fn local_config(cleanup: &crate::noise::cleanup::Owner) -> Config {
    Config {
        socket_cleanup: Some(cleanup.handle()),
        // connect_to must use saved native properties instead of this value.
        prologue: b"local setting is not the saved connection".to_vec(),
        ..Default::default()
    }
}
async fn exchange(client: &mut Accepted, server: &mut Accepted, expected_wire: &[u8]) {
    client
        .sender()
        .try_send(
            &Message::Leave {
                channel_id: &key(9),
            },
            deadline(),
        )
        .unwrap()
        .wait()
        .await
        .unwrap();
    let received = server.receive().await.unwrap();
    assert_eq!(received.bytes(), expected_wire);
    drop(received);
    server
        .sender()
        .try_send(
            &Message::LeaveAck {
                channel_id: &key(9),
            },
            deadline(),
        )
        .unwrap()
        .wait()
        .await
        .unwrap();
    let received = client.receive().await.unwrap();
    assert!(
        matches!(received.message().unwrap(), Message::LeaveAck { channel_id } if channel_id == key(9))
    );
}

#[tokio::test]
async fn new_channels_consume_native_prologue_properties_and_preserve_original_options() {
    let cleanup = crate::noise::cleanup::Owner::new(8, 2).unwrap();
    for (options, prologue, wire) in cases() {
        let (a, r, m, b) = resources(prologue);
        let server = listen(&a, &r, &m, setup(), routing::Initiator::Exact(key(1)));
        let addr = server.local_addr();
        let connecting = async {
            let mut pending = Connecting::new(setup(), &a, local_config(&cleanup))
                .unwrap()
                .connect_to(addr, options.clone(), b.clone(), deadline())
                .await
                .unwrap();
            pending
                .sender()
                .try_send(&pending.open(key(9)).unwrap(), deadline())
                .unwrap()
                .wait()
                .await
                .unwrap();
            let received = pending.receive().await.unwrap();
            let Message::ChannelAccept(message) = received.message().unwrap() else {
                panic!()
            };
            pending.check_accept(&message).unwrap();
            pending.finish().unwrap()
        };
        let (mut client, server) = tokio::join!(connecting, server.wait(no_lookup, deadline()));
        let mut server = server.unwrap();
        assert_eq!(client.connection_options(), &options);
        assert_eq!(client.negotiation().terms(), server.negotiation().terms());
        exchange(&mut client, &mut server, &wire).await;
        tokio::join!(client.shutdown(), server.shutdown());
        m.shutdown().await;
        assert_eq!(a.admitted().unwrap(), 0);
        eventually(|| b.available() == (MEMORY, MEMORY)).await;
    }
    cleanup.finish().await;
    assert!(cleanup.handle().status().joined);
}

#[tokio::test]
async fn returning_channels_consume_cached_native_prologue_properties_before_reestablish() {
    let cleanup = crate::noise::cleanup::Owner::new(8, 2).unwrap();
    for (options, prologue, wire) in cases() {
        let (a, r, m, b) = resources(prologue);
        let (binding, state, raw) = reconnect::restored();
        let server =
            super::super::reconnect::Listener::listen(address(), binding, &a, &m.handle(), &r)
                .unwrap();
        let restored_options = Options::normalize(&Default::default(), &options.terms()).unwrap();
        let client = super::super::reconnect::Connecting::new(binding, &a, local_config(&cleanup))
            .unwrap()
            .connect_to(server.local_addr(), restored_options, b.clone(), deadline())
            .await
            .unwrap();
        client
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
        let (server, first) = server.wait(deadline()).await.unwrap();
        assert!(
            matches!(first.message().unwrap(), Message::ChannelReestablish(msg) if msg.tx == raw)
        );
        drop(first);
        let mut client = client
            .into_accepted(
                Parameters::from(&setup().terms),
                None,
                state.clone(),
                VecDeque::new(),
            )
            .unwrap();
        let mut server = server
            .into_accepted(
                Parameters::from(&setup().terms),
                None,
                state,
                VecDeque::new(),
            )
            .unwrap();
        assert_eq!(client.connection_options(), &options);
        exchange(&mut client, &mut server, &wire).await;
        tokio::join!(client.shutdown(), server.shutdown());
        m.shutdown().await;
        assert_eq!(a.admitted().unwrap(), 0);
        eventually(|| b.available() == (MEMORY, MEMORY)).await;
    }
    cleanup.finish().await;
    assert!(cleanup.handle().status().joined);
}

#[tokio::test]
async fn missing_outgoing_prologue_and_forwarded_responder_options_keep_native_defaults() {
    let cleanup = crate::noise::cleanup::Owner::new(8, 2).unwrap();
    let (a, r, m, b) = resources(Vec::new());
    let saved = Options::for_socket(
        address(),
        noise::Role::Responder,
        b"retained responder property",
    );
    let server = listen(&a, &r, &m, setup(), routing::Initiator::Exact(key(1)))
        .with_connection_options(saved.clone())
        .unwrap();
    let client = Connecting::new(setup(), &a, local_config(&cleanup))
        .unwrap()
        .connect_to(
            server.local_addr(),
            Options::default(),
            b.clone(),
            deadline(),
        )
        .await
        .unwrap();
    // The connection succeeds with an empty prologue. Forwarded responder
    // properties are retained only; shared listener settings still apply.
    client.shutdown().await;
    drop(server);
    m.shutdown().await;
    assert_eq!(a.admitted().unwrap(), 0);
    eventually(|| b.available() == (MEMORY, MEMORY)).await;
    cleanup.finish().await;
    assert!(cleanup.handle().status().joined);
}
