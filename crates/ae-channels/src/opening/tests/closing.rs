use super::*;
use crate::noise::{MAX_PLAINTEXT, Role, watermarks::Watermarks};
use tokio::net::TcpSocket;

#[tokio::test]
async fn logical_close_releases_application_guards_while_final_output_stays_owned() {
    for returning in [false, true] {
        let (admission, _, manager, budget) = resources();
        let owner = if returning {
            admission.admit_returning().unwrap().into_owner()
        } else {
            admission.admit_new().unwrap().into_owner()
        };
        let lease = manager.handle().acquire(address()).unwrap();
        let listen = TcpSocket::new_v4().unwrap();
        listen.set_recv_buffer_size(1024).unwrap();
        listen.bind(address()).unwrap();
        let listen = listen.listen(1).unwrap();
        let socket = TcpSocket::new_v4().unwrap();
        socket.set_send_buffer_size(1024).unwrap();
        let (client, peer) = tokio::join!(
            socket.connect(listen.local_addr().unwrap()),
            listen.accept()
        );
        let end = Instant::now() + Duration::from_secs(20);
        let (client, peer) = tokio::join!(
            Connection::handshake(
                client.unwrap(),
                Role::Initiator,
                &[],
                Default::default(),
                end
            ),
            Connection::handshake(
                peer.unwrap().0,
                Role::Responder,
                &[],
                Default::default(),
                end
            )
        );
        let mut connection = client.unwrap();
        let mut peer = peer.unwrap();
        connection.set_watermarks(Watermarks {
            high: 2 * 1024 * 1024,
            low: 1024 * 1024,
        });
        let session = Session::spawn(connection, budget.clone(), Default::default()).unwrap();
        let mut expected = Vec::new();
        let mut tickets = Vec::new();
        for index in 0..16 {
            let mut bytes = vec![42; MAX_PLAINTEXT - 35];
            bytes[0] = index;
            let message = Message::Error(codec::Data {
                channel_id: &[9; 32],
                data: &bytes,
            });
            tickets.push(session.sender().try_send(&message, end).unwrap());
            expected.push(message.encode(Default::default()).unwrap());
        }
        let started = Instant::now();
        let mut closing = Closing::new(session, owner, Some(lease));
        assert_eq!(
            closing
                .wait_logical_until(started + Duration::from_millis(20))
                .await,
            None
        );
        assert_eq!(admission.admitted().unwrap(), 1);
        assert_eq!(manager.snapshot().unwrap().owned_leases, 1);
        assert_eq!(
            closing
                .wait_logical_until(started + Duration::from_secs(6))
                .await,
            Some(session::LogicalExit::Requested)
        );
        assert_eq!(admission.admitted().unwrap(), 0);
        assert_eq!(manager.snapshot().unwrap().owned_leases, 0);
        assert!(budget.available().1 < MEMORY);
        let mut join = Box::pin(closing.join());
        assert!(
            timeout_at(Instant::now() + Duration::from_millis(20), &mut join)
                .await
                .is_err()
        );
        tokio::time::sleep_until(started + Duration::from_millis(6500)).await;
        for bytes in expected {
            assert_eq!(peer.receive(end).await.unwrap().bytes(), bytes);
        }
        assert!(peer.receive(end).await.is_err());
        assert_eq!(
            timeout_at(end, join).await.unwrap(),
            session::Error::Requested
        );
        for ticket in tickets {
            ticket.wait().await.unwrap();
        }
        assert_eq!(budget.available(), (MEMORY, MEMORY));
        manager.shutdown().await;
    }
}
