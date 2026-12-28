use super::*;
use crate::{
    codec::Data,
    noise::{MAX_PLAINTEXT, Role},
};
use std::{
    future::{Future, poll_fn},
    task::Poll,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpSocket,
    time::{timeout, timeout_at},
};
mod closing;
#[cfg(unix)]
mod linger;
mod native_close;
mod output;

const MEMORY: usize = 8 * 1024 * 1024;

#[tokio::test]
async fn logical_encoding_failure_preserves_fifo_and_releases_queued_credits() {
    let (a, b) = pair(false).await;
    let budget = Budget::new(MEMORY, MEMORY).unwrap();
    let mut a = Session::spawn(
        a,
        budget.clone(),
        Config {
            queued_messages: 3,
            ..Default::default()
        },
    )
    .unwrap();
    let sender = a.sender();
    let (mut socket, mut crypto, _) = b.into_parts().unwrap();
    let error = codec::Error::Malformed;
    assert_eq!(
        sender.post_encoding_failure(error, Instant::now()),
        Err(Error::Timeout)
    );
    assert_eq!(budget.available(), (MEMORY, MEMORY));
    let first = sender
        .try_send(&message(&[7; 32], b"before"), deadline())
        .unwrap();
    sender.post_encoding_failure(error, deadline()).unwrap();
    let later = sender
        .try_send(&message(&[7; 32], b"after"), deadline())
        .unwrap();
    assert_eq!(
        sender.post_encoding_failure(error, deadline()),
        Err(Error::Capacity)
    );
    first.wait().await.unwrap();
    assert!(timeout_at(deadline(), a.receive()).await.unwrap().is_none());
    assert_eq!(a.status(), Some(Error::Codec(error)));
    assert_eq!(later.wait().await, Err(Error::Closed));
    let raw = read_packet(&mut socket, &mut crypto).await;
    assert_eq!(
        raw,
        message(&[7; 32], b"before")
            .encode(Default::default())
            .unwrap()
    );
    assert_eq!(
        timeout_at(deadline(), socket.read_u8())
            .await
            .unwrap()
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::UnexpectedEof
    );
    assert_eq!(
        sender.post_encoding_failure(error, deadline()),
        Err(Error::Closed)
    );
    assert_eq!(a.shutdown().await, Error::Codec(error));
    assert_eq!(budget.available(), (MEMORY, MEMORY));
}
pub(super) fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(5)
}
pub(super) fn message<'a>(id: &'a [u8], data: &'a [u8]) -> Message<'a> {
    Message::Error(Data {
        channel_id: id,
        data,
    })
}
pub(super) async fn pair(small: bool) -> (Connection, Connection) {
    let listen = TcpSocket::new_v4().unwrap();
    let connect = TcpSocket::new_v4().unwrap();
    if small {
        listen.set_recv_buffer_size(1024).unwrap();
        connect.set_send_buffer_size(1024).unwrap();
    }
    listen.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let listen = listen.listen(1).unwrap();
    let addr = listen.local_addr().unwrap();
    let (a, b) = tokio::join!(connect.connect(addr), listen.accept());
    let (a, b) = tokio::join!(
        Connection::handshake(
            a.unwrap(),
            Role::Initiator,
            b"",
            Limits::default(),
            deadline()
        ),
        Connection::handshake(
            b.unwrap().0,
            Role::Responder,
            b"",
            Limits::default(),
            deadline()
        )
    );
    (a.unwrap(), b.unwrap())
}
async fn received(s: &mut Session) -> Received {
    timeout(Duration::from_secs(5), s.receive())
        .await
        .unwrap()
        .unwrap()
}
async fn until(mut f: impl FnMut() -> bool) {
    timeout(Duration::from_secs(5), async {
        while !f() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}
fn packet(t: &mut Transport, m: &Message<'_>) -> Vec<u8> {
    let p = m.encode(Limits::default()).unwrap();
    let c = t.seal(&p).unwrap();
    let mut b = (c.len() as u16).to_be_bytes().to_vec();
    b.extend(c);
    b
}
pub(super) async fn read_packet(socket: &mut TcpStream, crypto: &mut Transport) -> Vec<u8> {
    timeout(Duration::from_secs(5), async {
        let mut p = [0; 2];
        socket.read_exact(&mut p).await.unwrap();
        let n = u16::from_be_bytes(p) as usize;
        assert!(n >= 16);
        let mut b = vec![0; n];
        socket.read_exact(&mut b).await.unwrap();
        crypto.open(&b).unwrap().to_vec()
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn simultaneous_fifo_messages_and_maximum_records_use_independent_directions() {
    let (a, b) = pair(false).await;
    let budget = Budget::new(MEMORY, MEMORY).unwrap();
    let mut a = Session::spawn(a, budget.clone(), Config::default()).unwrap();
    let mut b = Session::spawn(b, budget.clone(), Config::default()).unwrap();
    let sa = a.sender();
    let sb = b.sender();
    let id = [7; 32];
    let mut tickets = vec![];
    for n in 0..28u8 {
        tickets.push(sa.try_send(&message(&id, &[n]), deadline()).unwrap());
        tickets.push(sb.try_send(&message(&id, &[100 + n]), deadline()).unwrap());
    }
    for ticket in tickets {
        ticket.wait().await.unwrap();
    }
    for n in 0..28u8 {
        let ra = received(&mut a).await;
        let rb = received(&mut b).await;
        assert_eq!(ra.message().unwrap(), message(&id, &[100 + n]));
        assert_eq!(rb.message().unwrap(), message(&id, &[n]));
        assert_eq!(ra.generation(), a.generation());
        assert_eq!(rb.generation(), b.generation());
    }
    let payload = vec![9; MAX_PLAINTEXT - 35];
    sa.post(&message(&id, &payload), deadline()).unwrap();
    assert_eq!(
        received(&mut b).await.message().unwrap(),
        message(&id, &payload)
    );
    assert_eq!(a.shutdown().await, Error::Requested);
    assert!(matches!(
        b.shutdown().await,
        Error::Requested | Error::PeerClosed
    ));
    assert_eq!(budget.available(), (MEMORY, MEMORY));
    assert!(!sa.is_running() && !sb.is_running());
}

#[tokio::test]
async fn outbound_work_preserves_a_partial_inbound_frame_and_cancelled_event_wait() {
    let (a, b) = pair(false).await;
    let budget = Budget::new(MEMORY, MEMORY).unwrap();
    let mut a = Session::spawn(a, budget.clone(), Config::default()).unwrap();
    let (mut socket, mut crypto, _) = b.into_parts().unwrap();
    let id = [3; 32];
    let inbound = message(&id, &[1; 128]);
    let wire = packet(&mut crypto, &inbound);
    socket.write_all(&wire[..5]).await.unwrap();
    until(|| budget.available().0 < MEMORY).await;
    let mut waiting = Box::pin(a.receive());
    poll_fn(|cx| {
        assert!(waiting.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    drop(waiting);
    let outbound = message(&id, &[2; 128]);
    let ticket = a.sender().try_send(&outbound, deadline()).unwrap();
    assert_eq!(
        read_packet(&mut socket, &mut crypto).await,
        outbound.encode(Limits::default()).unwrap()
    );
    ticket.wait().await.unwrap();
    socket.write_all(&wire[5..]).await.unwrap();
    assert_eq!(received(&mut a).await.message().unwrap(), inbound);
    assert_eq!(a.shutdown().await, Error::Requested);
    assert_eq!(budget.available(), (MEMORY, MEMORY));
}

#[tokio::test]
async fn command_count_byte_capacity_and_prewrite_cancellation_do_not_consume_nonces() {
    let (a, mut b) = pair(false).await;
    let id = [5; 32];
    let m = message(&id, &[1; 32]);
    let cost = outgoing_cost(m.encoded_len(Limits::default()).unwrap());
    let budget = Budget::new(MEMORY, cost).unwrap();
    let a = Session::spawn(
        a,
        budget.clone(),
        Config {
            queued_messages: 1,
            ..Config::default()
        },
    )
    .unwrap();
    let sender = a.sender();
    let first = sender.try_send(&m, deadline()).unwrap();
    assert!(matches!(
        sender.try_send(&m, deadline()),
        Err(Error::Capacity)
    ));
    assert_eq!(budget.available().1, 0);
    drop(first);
    until(|| budget.available().1 == cost).await;
    assert!(matches!(
        sender.try_send(&message(&id, &[2; 33]), deadline()),
        Err(Error::Capacity)
    ));
    assert_eq!(budget.available().1, cost);
    assert!(matches!(
        sender.try_send(&m, Instant::now()),
        Err(Error::Timeout)
    ));
    let next = message(&id, &[7; 32]);
    let ticket = sender.try_send(&next, deadline()).unwrap();
    assert_eq!(
        b.receive(deadline()).await.unwrap().message().unwrap(),
        next
    );
    ticket.wait().await.unwrap();
    assert_eq!(a.shutdown().await, Error::Requested);
    assert_eq!(budget.available(), (MEMORY, cost));
}

#[tokio::test]
async fn cancelling_an_active_write_closes_the_session_and_releases_its_queue() {
    let (mut a, b) = pair(true).await;
    // Loopback may accept an entire record before the peer reads its prefix.
    // Let the driver admit a bounded batch even when its first write stalls.
    a.set_watermarks(crate::noise::watermarks::Watermarks {
        high: 2 * 1024 * 1024,
        low: 1024 * 1024,
    });
    let budget = Budget::new(MEMORY, MEMORY).unwrap();
    let mut a = Session::spawn(a, budget.clone(), Config::default()).unwrap();
    let (mut socket, _crypto, _) = b.into_parts().unwrap();
    let sender = a.sender();
    let id = [6; 32];
    let payload = vec![3; MAX_PLAINTEXT - 35];
    let tickets: Vec<_> = (0..16)
        .map(|_| {
            sender
                .try_send(&message(&id, &payload), deadline())
                .unwrap()
        })
        .collect();
    let mut prefix = [0; 2];
    timeout(Duration::from_secs(5), socket.read_exact(&mut prefix))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(u16::from_be_bytes(prefix), u16::MAX);
    until(|| sender.queue.capacity() == Config::default().queued_messages).await;
    // The mailbox is empty. Skip completed writes and cancel the front of
    // the driver's output queue without yielding or reading any more bytes.
    let mut tickets = tickets.into_iter();
    let active = tickets
        .find_map(|mut ticket| match ticket.0.try_recv() {
            Ok(Ok(())) => None,
            Err(oneshot::error::TryRecvError::Empty) => Some(ticket),
            other => panic!("unexpected write receipt: {other:?}"),
        })
        .expect("a pending write");
    assert!(tickets.len() > 0);
    drop(active);
    assert!(
        timeout(Duration::from_secs(5), a.receive())
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(a.status(), Some(Error::Cancelled));
    assert_eq!(a.shutdown().await, Error::Cancelled);
    for ticket in tickets {
        assert_eq!(ticket.wait().await, Err(Error::Closed));
    }
    assert_eq!(budget.available(), (MEMORY, MEMORY));
}

#[tokio::test]
async fn queued_deadline_expiry_skips_the_message_without_losing_the_live_stream() {
    let (a, b) = pair(false).await;
    let budget = Budget::new(MEMORY, MEMORY).unwrap();
    let a = Session::spawn(a, budget.clone(), Config::default()).unwrap();
    let (mut socket, mut crypto, _) = b.into_parts().unwrap();
    let id = [6; 32];
    let sender = a.sender();
    // Advance the deadline before the worker's first poll. Kernel buffer sizes
    // cannot guarantee that a preceding TCP write stays pending long enough.
    tokio::time::pause();
    let expired = sender
        .try_send(
            &message(&id, &[8]),
            Instant::now() + Duration::from_millis(5),
        )
        .unwrap();
    tokio::time::advance(Duration::from_millis(6)).await;
    tokio::time::resume();
    assert_eq!(expired.wait().await, Err(Error::Timeout));
    assert_eq!(budget.available(), (MEMORY, MEMORY));
    assert!(sender.is_running());
    let next = message(&id, &[9]);
    let sent = sender.try_send(&next, deadline()).unwrap();
    assert_eq!(
        read_packet(&mut socket, &mut crypto).await,
        next.encode(Limits::default()).unwrap()
    );
    sent.wait().await.unwrap();
    assert_eq!(a.shutdown().await, Error::Requested);
    assert_eq!(budget.available(), (MEMORY, MEMORY));
}

#[tokio::test]
async fn retained_receive_credits_backpressure_input_while_output_keeps_progressing() {
    let (a, mut b) = pair(false).await;
    let id = [2; 32];
    let one = message(&id, &[1]);
    let cost = incoming_cost(
        one.encoded_len(Limits::default()).unwrap() + 16,
        Limits::default(),
    );
    let budget = Budget::new(cost, MEMORY).unwrap();
    let mut a = Session::spawn(a, budget.clone(), Config::default()).unwrap();
    b.send(&one, deadline()).await.unwrap();
    let held = received(&mut a).await;
    assert_eq!(budget.available().0, 0);
    b.send(&message(&id, &[2]), deadline()).await.unwrap();
    let ticket = a
        .sender()
        .try_send(&message(&id, &[3]), deadline())
        .unwrap();
    assert_eq!(
        b.receive(deadline()).await.unwrap().message().unwrap(),
        message(&id, &[3])
    );
    ticket.wait().await.unwrap();
    let mut wait = Box::pin(a.receive());
    poll_fn(|cx| {
        assert!(wait.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    drop(wait);
    drop(held);
    let second = received(&mut a).await;
    assert_eq!(second.message().unwrap(), message(&id, &[2]));
    let generation = second.generation().clone();
    let old_sender = a.sender();
    assert_eq!(a.shutdown().await, Error::Requested);
    assert_eq!(budget.available().0, 0);
    assert!(matches!(
        old_sender.try_send(&one, deadline()),
        Err(Error::Closed)
    ));
    let (replacement, mut peer) = pair(false).await;
    let mut replacement = Session::spawn(replacement, budget.clone(), Config::default()).unwrap();
    assert_ne!(replacement.generation(), &generation);
    peer.send(&one, deadline()).await.unwrap();
    drop(second);
    assert_eq!(received(&mut replacement).await.message().unwrap(), one);
    replacement.shutdown().await;
    assert_eq!(budget.available(), (cost, MEMORY));
}

#[tokio::test]
async fn event_backpressure_times_out_and_delivers_earlier_complete_frames_before_disconnect() {
    let (a, mut b) = pair(false).await;
    let budget = Budget::new(MEMORY, MEMORY).unwrap();
    let mut a = Session::spawn(
        a,
        budget.clone(),
        Config {
            incoming_messages: 1,
            frame_timeout: Duration::from_millis(25),
            ..Config::default()
        },
    )
    .unwrap();
    let id = [3; 32];
    b.send(&message(&id, &[1]), deadline()).await.unwrap();
    b.send(&message(&id, &[2]), deadline()).await.unwrap();
    until(|| a.status().is_some()).await;
    assert_eq!(a.status(), Some(Error::Timeout));
    let first = received(&mut a).await;
    assert_eq!(first.message().unwrap(), message(&id, &[1]));
    assert!(a.receive().await.is_none());
    assert_eq!(a.shutdown().await, Error::Timeout);
    assert!(budget.available().0 < MEMORY);
    drop(first);
    assert_eq!(budget.available(), (MEMORY, MEMORY));
}

#[tokio::test]
async fn dropping_owner_before_first_poll_retires_handles_and_all_worker_resources() {
    let (a, mut b) = pair(false).await;
    let budget = Budget::new(MEMORY, MEMORY).unwrap();
    let a = Session::spawn(a, budget.clone(), Config::default()).unwrap();
    let sender = a.sender();
    let mut status = a.status.clone();
    let id = [7; 32];
    let ticket = sender.try_send(&message(&id, &[8]), deadline()).unwrap();
    drop(a);
    assert!(!sender.is_running());
    timeout(Duration::from_secs(5), async {
        while status.borrow().is_none() {
            status.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    assert_eq!(*status.borrow(), Some(Error::Aborted));
    assert_eq!(ticket.wait().await, Err(Error::Closed));
    assert_eq!(budget.available(), (MEMORY, MEMORY));
    assert!(b.receive(deadline()).await.is_err());
}

#[tokio::test]
async fn cancelling_shutdown_keeps_abort_ownership_until_the_worker_is_joined() {
    let (a, _b) = pair(false).await;
    let budget = Budget::new(MEMORY, MEMORY).unwrap();
    let a = Session::spawn(a, budget.clone(), Config::default()).unwrap();
    let sender = a.sender();
    let mut status = a.status.clone();
    let id = [7; 32];
    let ticket = sender.try_send(&message(&id, &[8]), deadline()).unwrap();
    let mut shutdown = Box::pin(a.shutdown());
    poll_fn(|cx| {
        assert!(shutdown.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    drop(shutdown);
    timeout(Duration::from_secs(5), async {
        while status.borrow().is_none() {
            status.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    assert_eq!(*status.borrow(), Some(Error::Aborted));
    assert!(!sender.is_running());
    assert_eq!(ticket.wait().await, Err(Error::Closed));
    assert_eq!(budget.available(), (MEMORY, MEMORY));
}

#[tokio::test]
async fn partial_record_and_credit_wait_deadlines_and_malformed_payloads_retire_workers() {
    for mode in ["prefix", "credit", "codec"] {
        let (a, b) = pair(false).await;
        let budget = Budget::new(MEMORY, MEMORY).unwrap();
        let held = if mode == "credit" {
            Some(
                budget
                    .incoming
                    .clone()
                    .acquire_many_owned(MEMORY as u32)
                    .await
                    .unwrap(),
            )
        } else {
            None
        };
        let mut a = Session::spawn(
            a,
            budget.clone(),
            Config {
                frame_timeout: Duration::from_millis(25),
                ..Config::default()
            },
        )
        .unwrap();
        let (mut socket, mut crypto, _) = b.into_parts().unwrap();
        if mode == "prefix" {
            socket.write_all(&[0]).await.unwrap();
        } else {
            let bytes = if mode == "codec" {
                vec![255]
            } else {
                message(&[4; 32], &[]).encode(Limits::default()).unwrap()
            };
            let cipher = crypto.seal(&bytes).unwrap();
            socket
                .write_all(&(cipher.len() as u16).to_be_bytes())
                .await
                .unwrap();
            socket.write_all(&cipher).await.unwrap();
        }
        assert!(
            timeout(Duration::from_secs(5), a.receive())
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            a.status(),
            Some(if mode == "codec" {
                Error::Codec(codec::Error::Malformed)
            } else {
                Error::Timeout
            })
        );
        a.shutdown().await;
        drop(held);
        assert_eq!(budget.available(), (MEMORY, MEMORY));
    }
}

mod shutdown;

mod duplex;
