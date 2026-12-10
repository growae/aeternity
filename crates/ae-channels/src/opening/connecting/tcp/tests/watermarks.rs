use super::*;
use crate::{
    codec::{self, Data, Limits},
    noise::{
        MAX_PLAINTEXT,
        session::{Budget, Session},
    },
};

#[tokio::test]
async fn native_watermarks_survive_cached_setup_and_control_buffered_output() {
    let fixture: Json = serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/erlang_channel_watermarks.json"
    ))
    .unwrap();
    let cases = fixture["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 17);
    for row in cases {
        let property = |key: &str, value| Value::Tuple(vec![Value::atom(key), value]);
        let mut properties = vec![
            property("sndbuf", Value::integer(1024)),
            property("recbuf", Value::integer(1024)),
        ];
        for pair in row["properties"].as_array().unwrap() {
            properties.push(property(
                pair[0].as_str().unwrap(),
                Value::Integer(pair[1].as_str().unwrap().parse().unwrap()),
            ));
        }
        let original = Options {
            noise: Some(Value::List(vec![property("tcp", Value::List(properties))])),
            ..Default::default()
        };
        let restored = Options::normalize(&Default::default(), &original.terms()).unwrap();
        assert_eq!(original, restored);
        let tcp = restored.outgoing_tcp().unwrap();
        assert_eq!(
            tcp.watermarks.high as u64,
            row["high"].as_u64().unwrap(),
            "{}",
            row["name"]
        );
        assert_eq!(
            tcp.watermarks.low as u64,
            row["low"].as_u64().unwrap(),
            "{}",
            row["name"]
        );
        let listener = TcpSocket::new_v4().unwrap();
        listener.set_recv_buffer_size(1024).unwrap();
        listener.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let listener = listener.listen(1).unwrap();
        let address = listener.local_addr().unwrap();
        let config = Config::default();
        let (client, peer) = tokio::join!(
            super::super::super::connect(address, &config, &restored, deadline()),
            async {
                let (socket, _) = listener.accept().await.unwrap();
                Connection::handshake(
                    socket,
                    noise::Role::Responder,
                    &[],
                    Limits::default(),
                    deadline(),
                )
                .await
                .unwrap()
            }
        );
        let budget = Budget::new(8 * 1024 * 1024, 8 * 1024 * 1024).unwrap();
        let client = Session::spawn(client.unwrap(), budget.clone(), Default::default()).unwrap();
        let sender = client.sender();
        let mut peer = peer;
        let payload = vec![42; MAX_PLAINTEXT - 35];
        let message = Message::Error(Data {
            channel_id: &[7; 32],
            data: &payload,
        });
        let bytes = message.encode(Limits::default()).unwrap();
        for _ in 0..16 {
            sender.post(&message, deadline()).unwrap();
        }
        sender
            .post_encoding_failure(codec::Error::Malformed, deadline())
            .unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        // The failure marker can pass all sends before the peer reads only
        // when the actual production driver consumes the raised watermarks.
        assert_eq!(
            sender.is_running(),
            tcp.watermarks.high < 1024 * 1024,
            "{}",
            row["name"]
        );
        let (reason, ()) = tokio::join!(client.shutdown(), async {
            for _ in 0..16 {
                assert_eq!(peer.receive(deadline()).await.unwrap().bytes(), bytes);
            }
            assert!(peer.receive(deadline()).await.is_err());
        });
        assert_eq!(
            reason,
            crate::noise::session::Error::Codec(codec::Error::Malformed)
        );
        assert_eq!(budget.available(), (8 * 1024 * 1024, 8 * 1024 * 1024));
    }
}
