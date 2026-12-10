use super::*;
use ae_channels::{
    noise::{Role, connection::Connection},
    opening::reconnect::{Binding, Connecting},
    options::{Connection as Options, Value},
};
use std::{
    future::{Future, poll_fn},
    task::Poll,
};
use tokio::{io::AsyncReadExt, net::TcpListener};

fn options() -> Options {
    Options {
        noise: Some(Value::List(vec![Value::Tuple(vec![
            Value::atom("tcp"),
            Value::List(vec![Value::Tuple(vec![
                Value::atom("linger"),
                Value::Tuple(vec![Value::atom("true"), Value::integer(1)]),
            ])]),
        ])])),
        ..Default::default()
    }
}

#[tokio::test]
async fn node_shutdown_waits_for_unfinished_linger_handshake_custody() {
    let mut node = Node::start().await;
    let app = node.handle.information.channel_services.clone();
    let settings = app.0.settings.clone();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let connecting = Connecting::new(
        Binding {
            chain: [0; 32],
            channel: [7; 32],
        },
        &settings.admission,
        settings.transport.clone(),
    )
    .unwrap();
    let mut attempt = Box::pin(connecting.connect_to(
        listener.local_addr().unwrap(),
        options(),
        settings.budget.clone(),
        deadline(),
    ));
    let peer = tokio::select! {
        result = &mut attempt => panic!("handshake unexpectedly finished: {}", result.is_ok()),
        result = async {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut first = [0; 34];
            stream.read_exact(&mut first).await.unwrap();
            stream
        } => result,
    };
    assert_eq!(app.status().unwrap().socket_cleanup.active, 1);
    assert_eq!(app.status().unwrap().admitted, 1);
    node.handle.request_shutdown();
    let mut shutdown = Box::pin(node.running.take().unwrap().wait());
    poll_fn(|cx| {
        assert!(shutdown.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    assert!(!app.joined());
    assert!(!app.status().unwrap().socket_cleanup.joined);
    drop(attempt);
    drop(peer);
    let exit = timeout_at(deadline(), shutdown).await.unwrap().unwrap();
    assert!(exit.status().joined);
    let status = app.status().unwrap();
    assert!(status.joined && status.socket_cleanup.joined);
    assert_eq!(
        (
            status.admitted,
            status.socket_cleanup.active,
            status.socket_cleanup.retiring
        ),
        (0, 0, 0)
    );
    assert_eq!(settings.budget.available(), (64 << 20, 64 << 20));
}

#[tokio::test]
async fn node_shutdown_waits_for_established_linger_transport_cleanup() {
    let mut node = Node::start().await;
    let app = node.handle.information.channel_services.clone();
    let settings = app.0.settings.clone();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let connecting = Connecting::new(
        Binding {
            chain: [0; 32],
            channel: [8; 32],
        },
        &settings.admission,
        settings.transport.clone(),
    )
    .unwrap();
    let client = connecting.connect_to(
        listener.local_addr().unwrap(),
        options(),
        settings.budget.clone(),
        deadline(),
    );
    let server = async {
        let (stream, _) = listener.accept().await.unwrap();
        Connection::handshake(stream, Role::Responder, &[], Default::default(), deadline())
            .await
            .unwrap()
    };
    let (transport, peer) = tokio::join!(client, server);
    let transport = transport.unwrap();
    assert_eq!(app.status().unwrap().socket_cleanup.active, 1);
    node.handle.request_shutdown();
    let mut shutdown = Box::pin(node.running.take().unwrap().wait());
    poll_fn(|cx| {
        assert!(shutdown.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    assert!(!app.joined());
    transport.shutdown().await;
    drop(peer);
    let exit = timeout_at(deadline(), shutdown).await.unwrap().unwrap();
    assert!(exit.status().joined);
    assert!(app.status().unwrap().socket_cleanup.joined);
    assert_eq!(settings.budget.available(), (64 << 20, 64 << 20));
}

#[tokio::test]
async fn opening_service_binds_custom_connection_settings_to_the_node_cleanup_owner() {
    use crate::channels::funding_service::{
        self,
        opening::{FreshConnect, Request},
    };
    use ae_channels::opening::{self, Setup, Terms};
    for foreign in [false, true] {
        let node = Node::start().await;
        let app = node.handle.information.channel_services.clone();
        let settings = app.0.settings.clone();
        let external = cleanup::Owner::new(1, 1).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let connecting = opening::Connecting::new(
            Setup {
                chain_hash: node.handle.information.channel_watches.identity.genesis.0,
                terms: Terms {
                    initiator: [7; 32],
                    responder: [8; 32],
                    initiator_amount: 1000.into(),
                    responder_amount: 1000.into(),
                    push_amount: 0.into(),
                    channel_reserve: 1.into(),
                    lock_period: 5.into(),
                },
                minimum_depth: Default::default(),
            },
            &settings.admission,
            opening::Config {
                socket_cleanup: foreign.then(|| external.handle()),
                ..Default::default()
            },
        )
        .unwrap();
        let (mut service, mut client) = node
            .handle
            .start_channel_opening(
                Request::FreshConnect(Box::new(FreshConnect {
                    host: "127.0.0.1".into(),
                    port: listener.local_addr().unwrap().port().into(),
                    connection: options(),
                    temporary: [9; 32],
                    connecting,
                    budget: settings.budget.clone(),
                })),
                Default::default(),
            )
            .unwrap();
        assert!(matches!(
            client.recv(deadline()).await.unwrap().message.info,
            crate::channels::client::Payload::FsmUp(_)
        ));
        let peer = timeout_at(deadline(), async {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut first = [0; 34];
            stream.read_exact(&mut first).await.unwrap();
            stream
        })
        .await
        .unwrap();
        assert_eq!(app.status().unwrap().socket_cleanup.active, 1);
        assert_eq!(external.handle().status().active, 0);
        service.stop();
        assert!(matches!(
            service.finish(deadline()).await,
            Err(funding_service::Error::Stopped)
        ));
        drop(peer);
        external.finish().await;
        node.stop().await;
        assert!(app.status().unwrap().socket_cleanup.joined);
        assert_eq!(settings.admission.admitted().unwrap(), 0);
    }
}
