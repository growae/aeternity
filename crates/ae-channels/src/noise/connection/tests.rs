use super::*;
use crate::codec::{Created, Data};
use std::{
    future::{Future, poll_fn},
    task::Poll,
    time::Duration,
};
use tokio::net::TcpListener;

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(5)
}
async fn sockets() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (client, server) = tokio::join!(TcpStream::connect(address), listener.accept());
    (client.unwrap(), server.unwrap().0)
}
async fn pair_with(limits: Limits) -> (Connection, Connection) {
    let (i, r) = sockets().await;
    let (i, r) = tokio::join!(
        Connection::handshake(i, Role::Initiator, b"", Limits::default(), deadline()),
        Connection::handshake(r, Role::Responder, b"", limits, deadline())
    );
    let i = i.unwrap();
    let r = r.unwrap();
    assert_eq!(i.handshake_hash(), r.handshake_hash());
    (i, r)
}
async fn pair() -> (Connection, Connection) {
    pair_with(Limits::default()).await
}
fn data<'a>(id: &'a [u8], bytes: &'a [u8]) -> Message<'a> {
    Message::Error(Data {
        channel_id: id,
        data: bytes,
    })
}
fn packet(c: &mut Connection, plain: &[u8]) -> Vec<u8> {
    let bytes = c.inner.as_mut().unwrap().transport.seal(plain).unwrap();
    let mut out = (bytes.len() as u16).to_be_bytes().to_vec();
    out.extend(bytes);
    out
}

#[tokio::test]
async fn channel_frames_roundtrip_at_record_limit_and_local_rejection_preserves_nonce() {
    let (mut i, mut r) = pair().await;
    let id = [7; 32];
    let oversized = vec![0; MAX_PLAINTEXT];
    assert!(matches!(
        i.send(&data(&id, &oversized), deadline()).await,
        Err(Error::Codec(codec::Error::ResourceLimit))
    ));
    assert!(!i.is_closed());
    assert!(matches!(
        i.send(&data(&id[..31], &[]), deadline()).await,
        Err(Error::Codec(codec::Error::IdentifierTooShort))
    ));
    for n in [0, 1, 4096, MAX_PLAINTEXT - 35] {
        let bytes = vec![123; n];
        let m = data(&id, &bytes);
        let (sent, received) = tokio::join!(i.send(&m, deadline()), r.receive(deadline()));
        sent.unwrap();
        let received = received.unwrap();
        assert_eq!(received.message().unwrap(), m);
        let (sent, received) = tokio::join!(r.send(&m, deadline()), i.receive(deadline()));
        sent.unwrap();
        assert_eq!(received.unwrap().message().unwrap(), m);
    }
    r.close();
    assert!(r.is_closed());
    assert!(i.receive(deadline()).await.is_err());
    assert!(i.is_closed());
}

#[tokio::test]
async fn fragmented_and_coalesced_cipher_records_preserve_message_boundaries() {
    let (mut i, mut r) = pair().await;
    let id = [5; 32];
    let m = data(&id, &[2; 128]);
    let encoded = m.encode(Limits::default()).unwrap();
    let first = packet(&mut i, &encoded);
    let second = packet(&mut i, &encoded);
    let sender = async {
        let socket = &mut i.inner.as_mut().unwrap().socket;
        for b in first.chunks(1) {
            socket.write_all(b).await.unwrap();
            tokio::task::yield_now().await;
        }
        let mut both = second;
        both.extend(packet_for_next(&mut i, &encoded));
        i.inner
            .as_mut()
            .unwrap()
            .socket
            .write_all(&both)
            .await
            .unwrap();
    };
    let receiver = async {
        for _ in 0..3 {
            let f = r.receive(deadline()).await.unwrap();
            assert_eq!(f.message().unwrap(), m);
        }
    };
    tokio::join!(sender, receiver);
}
fn packet_for_next(c: &mut Connection, b: &[u8]) -> Vec<u8> {
    packet(c, b)
}

#[tokio::test]
async fn malformed_authenticated_payload_mac_replay_and_receive_limits_close_connection() {
    let id = [7; 32];
    for mode in ["message", "mac", "replay", "byte_limit", "updates"] {
        let limits = match mode {
            "byte_limit" => Limits {
                message_bytes: 64,
                ..Limits::default()
            },
            "updates" => Limits {
                updates: 0,
                ..Limits::default()
            },
            _ => Limits::default(),
        };
        let (mut i, mut r) = pair_with(limits).await;
        let plain = match mode {
            "message" => vec![255],
            "updates" => Message::Update(Created {
                channel_id: &id,
                block_hash: &id,
                tx: &[],
                updates: vec![&[]],
            })
            .encode(Limits::default())
            .unwrap(),
            _ => data(&id, &[]).encode(Limits::default()).unwrap(),
        };
        let mut wire = packet(&mut i, &plain);
        if mode == "mac" {
            let n = wire.len() - 1;
            wire[n] ^= 1;
        }
        if mode == "byte_limit" {
            wire = 81u16.to_be_bytes().to_vec();
        }
        i.inner
            .as_mut()
            .unwrap()
            .socket
            .write_all(&wire)
            .await
            .unwrap();
        if mode == "replay" {
            r.receive(deadline()).await.unwrap();
            i.inner
                .as_mut()
                .unwrap()
                .socket
                .write_all(&wire)
                .await
                .unwrap();
        }
        let result = r.receive(deadline()).await;
        match mode {
            "message" => assert!(matches!(result, Err(Error::Codec(codec::Error::Malformed)))),
            "updates" => assert!(matches!(
                result,
                Err(Error::Codec(codec::Error::ResourceLimit))
            )),
            "byte_limit" => assert!(matches!(
                result,
                Err(Error::Noise(NoiseError::ResourceLimit))
            )),
            _ => assert!(matches!(result, Err(Error::Noise(NoiseError::Crypto)))),
        }
        assert!(r.is_closed());
        assert!(i.receive(deadline()).await.is_err());
        assert!(i.is_closed());
    }
}

#[tokio::test]
async fn partial_receive_timeout_eof_and_polled_cancellation_retire_socket_and_crypto() {
    for mode in ["timeout", "cancel", "eof"] {
        for length in [1, 5] {
            let (mut i, mut r) = pair().await;
            let id = [7; 32];
            let wire = packet(&mut i, &data(&id, &[]).encode(Limits::default()).unwrap());
            i.inner
                .as_mut()
                .unwrap()
                .socket
                .write_all(&wire[..length])
                .await
                .unwrap();
            match mode {
                "timeout" => assert!(matches!(
                    r.receive(Instant::now() + Duration::from_millis(25)).await,
                    Err(Error::Timeout)
                )),
                "eof" => {
                    i.close();
                    assert!(matches!(r.receive(deadline()).await, Err(Error::Io(_))));
                }
                _ => {
                    let mut pending = Box::pin(r.receive(deadline()));
                    poll_fn(|cx| {
                        assert!(pending.as_mut().poll(cx).is_pending());
                        Poll::Ready(())
                    })
                    .await;
                    drop(pending);
                }
            }
            assert!(r.is_closed());
            if !i.is_closed() {
                assert!(i.receive(deadline()).await.is_err());
                assert!(i.is_closed());
            }
        }
    }
}

#[tokio::test]
async fn cancelled_send_cannot_reuse_a_consumed_nonce_or_open_socket() {
    let (mut i, mut r) = pair().await;
    let id = [9; 32];
    let payload = vec![4; MAX_PLAINTEXT - 35];
    let m = data(&id, &payload);
    let mut cancelled = false;
    for _ in 0..256 {
        let mut send = Box::pin(i.send(&m, deadline()));
        let state = poll_fn(|cx| Poll::Ready(send.as_mut().poll(cx))).await;
        drop(send);
        match state {
            Poll::Ready(r) => r.unwrap(),
            Poll::Pending => {
                cancelled = true;
                break;
            }
        }
    }
    assert!(cancelled && i.is_closed());
    let mut eof = false;
    for _ in 0..=256 {
        if r.receive(deadline()).await.is_err() {
            eof = true;
            break;
        }
    }
    assert!(eof && r.is_closed());
}

#[tokio::test]
async fn handshake_timeouts_cancellation_and_expired_ready_io_close_owned_sockets() {
    for cancel in [false, true] {
        let (mut i, r) = sockets().await;
        i.write_all(&[0]).await.unwrap();
        let mut handshake = Box::pin(Connection::handshake(
            r,
            Role::Responder,
            b"",
            Limits::default(),
            Instant::now() + Duration::from_millis(25),
        ));
        if cancel {
            poll_fn(|cx| {
                assert!(handshake.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
        } else {
            assert!(matches!(handshake.as_mut().await, Err(Error::Timeout)));
        }
        drop(handshake);
        let mut b = [0; 1];
        let end = timeout_at(deadline(), i.read(&mut b)).await.unwrap();
        assert!(
            matches!(end, Ok(0))
                || matches!(end, Err(e) if e.kind() == io::ErrorKind::ConnectionReset)
        );
    }
    for sending in [false, true] {
        let (mut i, mut r) = pair().await;
        let id = [7; 32];
        let m = data(&id, &[]);
        if sending {
            assert!(matches!(
                i.send(&m, Instant::now()).await,
                Err(Error::Timeout)
            ));
        } else {
            r.send(&m, deadline()).await.unwrap();
            assert!(matches!(
                i.receive(Instant::now()).await,
                Err(Error::Timeout)
            ));
        }
        assert!(i.is_closed());
        assert!(r.receive(deadline()).await.is_err());
        assert!(r.is_closed());
    }
}
