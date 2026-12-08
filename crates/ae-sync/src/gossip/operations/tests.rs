use super::*;
use ae_p2p::noise;
use ae_types::Hash256;
use std::{task::Poll, time::Duration};
use tokio::net::{TcpListener, TcpStream};

// Same finite Noise pair construction as tests/common; drivers deliberately
// remain unstarted until after actual dispatch and lease assertions.
async fn pair() -> (
    (net::Client, net::Events, net::Driver),
    (net::Client, net::Events, net::Driver),
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let first = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (second, _) = listener.accept().await.unwrap();
    let a = noise::Identity::from_secret([61; 32]);
    let b = noise::Identity::from_secret([62; 32]);
    let network = noise::Network::new(1, Hash256([0; 32]), b"ae_dev").unwrap();
    let (a, b) = tokio::join!(
        net::establish(
            first,
            &a,
            &network,
            noise::Role::Initiator(b.public_key()),
            Default::default()
        ),
        net::establish(
            second,
            &b,
            &network,
            noise::Role::Responder,
            Default::default()
        )
    );
    (a.unwrap(), b.unwrap())
}
#[tokio::test]
async fn dispatch_releases_native_job_before_owned_wire_receipt_completes() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let ((client, _local_events, local), (remote, mut remote_events, other)) = pair().await;
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../ae-storage/tests/fixtures/public_bootstrap.json"
        ))
        .unwrap();
        let encoded = fixture["micros"][0]["transactions"]["transactions"][0]["encoded_tx"]
            .as_str()
            .unwrap();
        let tx = ae_codec::api::decode_as(ae_codec::api::ApiType::Transaction, encoded).unwrap();
        Signed::decode(&tx).unwrap();
        let message = Message::new(
            Kind::Transactions,
            1,
            BTreeMap::from([("txs".into(), Value::List(vec![Value::Binary(tx)]))]),
            Default::default(),
        )
        .unwrap();
        let queue = crate::jobs::Owner::new(
            crate::jobs::Policy {
                counter: Some(1.into()),
                ..crate::gossip::default_regulator_policy()
            },
            Default::default(),
        )
        .unwrap();
        let handle = queue.handle();
        let lease = handle.ask().await.unwrap();
        let mut tickets = dispatch(
            PreparedFanout {
                peers: vec![client.clone()],
                message: net::Prepared::new(&message, Default::default()).unwrap(),
            },
            lease,
            || false,
        )
        .unwrap();
        assert_eq!(handle.status().active, 0);
        let second = handle.ask().await.unwrap();
        let mut sent = Box::pin(tickets.pop().unwrap().unwrap());
        assert!(
            std::future::poll_fn(|cx| Poll::Ready(std::future::Future::poll(sent.as_mut(), cx)))
                .await
                .is_pending()
        );
        let a = tokio::spawn(local.run());
        let b = tokio::spawn(other.run());
        assert!(matches!(sent.await, Ok(net::Reply::Sent)));
        let net::Event::Message(received) = remote_events.recv().await.unwrap() else {
            panic!("transaction message")
        };
        assert_eq!(received.message(), &message);
        drop(second);
        queue.finish().await;
        client.shutdown();
        remote.shutdown();
        a.await.unwrap();
        b.await.unwrap();
        assert_eq!(handle.status().active, 0);
    })
    .await
    .expect("bounded dispatch fixture");
}
