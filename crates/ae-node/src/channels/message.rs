use super::{client, update_session::Error};
use ae_channels::{codec, noise::session::Sender};
use std::{collections::VecDeque, sync::Arc};
use tokio::time::Instant;

#[derive(Clone)]
pub(super) struct Outgoing {
    pub from: Arc<[u8]>,
    pub to: Arc<[u8]>,
    pub info: Arc<[u8]>,
}
// The front stays associated with its receipt until the owner observes
// completion. A stopped session has no peer for the remaining casts.
pub(super) async fn start_deferred(
    queue: &mut VecDeque<Outgoing>,
    sender: &Sender,
    channel: &[u8; 32],
    deadline: Instant,
) -> Result<Option<ae_channels::noise::session::Ticket>, ae_channels::noise::session::Error> {
    let Some(message) = queue.front() else {
        return Ok(None);
    };
    match sender
        .send_when_ready(&message.frame(channel), deadline)
        .await
    {
        Ok(ticket) => Ok(Some(ticket)),
        Err(ae_channels::noise::session::Error::Closed) => {
            queue.clear();
            Ok(None)
        }
        Err(error) => Err(error),
    }
}
// An initiator casts the request before reestablish_init consumes the
// session's disconnect. No ticket means the caller must read the session
// inbox, including any buffered frames before EOF. A responder needs a
// real write receipt before handing a restored channel to the live owner.
pub(super) async fn cast_reestablish(
    reports: &mut client::Session,
    sender: &Sender,
    message: &codec::Message<'_>,
    deadline: Instant,
) -> Result<Option<ae_channels::noise::session::Ticket>, super::reconnect::Error> {
    use super::reconnect::Error;
    let logged = reports
        .prepare_peer(client::Direction::Sent, message)
        .map_err(|e| Error::Client(Box::new(e)))?;
    let ticket = match sender.send_when_ready(message, deadline).await {
        Ok(ticket) => Some(ticket),
        Err(ae_channels::noise::session::Error::Closed)
            if matches!(message, codec::Message::ChannelReestablish(_)) =>
        {
            None
        }
        Err(error) => return Err(Error::Peer(error)),
    };
    reports.commit_history(logged);
    Ok(ticket)
}
impl Outgoing {
    pub fn new(
        me: &[u8; 32],
        other: &[u8; 32],
        from: Option<&Arc<[u8]>>,
        to: &Arc<[u8]>,
        info: &Arc<[u8]>,
        forwarding: bool,
    ) -> Result<Self, Error> {
        let from = from.cloned().unwrap_or_else(|| Arc::from(me.as_slice()));
        ae_channels::inband::outgoing(me, other, &from, to, forwarding).map_err(Error::Inband)?;
        Ok(Self {
            from,
            to: to.clone(),
            info: info.clone(),
        })
    }
    pub fn frame<'a>(&'a self, channel: &'a [u8; 32]) -> codec::Message<'a> {
        codec::Message::Inband {
            channel_id: channel,
            from: &self.from,
            to: &self.to,
            info: &self.info,
        }
    }
    pub(super) async fn send_restored(
        &self,
        reports: &mut client::Session,
        channel: &[u8; 32],
        sender: Option<&Sender>,
        deadline: Instant,
    ) -> Result<(), Error> {
        let Some(sender) = sender else {
            return self.send(reports, Some(channel), None, deadline);
        };
        let frame = self.frame(channel);
        let logged = reports
            .prepare_peer(client::Direction::Sent, &frame)
            .map_err(|e| Error::Client(Box::new(e)))?;
        let result = sender.post_when_ready(&frame, deadline).await;
        Self::finish_post(reports, logged, result)
    }
    pub fn send(
        &self,
        reports: &mut client::Session,
        channel: Option<&[u8; 32]>,
        sender: Option<&Sender>,
        deadline: Instant,
    ) -> Result<(), Error> {
        let logged = if let Some(channel) = channel {
            reports.prepare_peer(client::Direction::Sent, &self.frame(channel))
        } else {
            reports.prepare_unbound_message(self.from.clone(), self.to.clone(), self.info.clone())
        }
        .map_err(|e| Error::Client(Box::new(e)))?;
        let result = match (channel, sender) {
            (Some(channel), Some(sender)) => sender.post(&self.frame(channel), deadline),
            _ => Ok(()),
        };
        Self::finish_post(reports, logged, result)
    }
    fn finish_post(
        reports: &mut client::Session,
        logged: client::Prepared,
        result: Result<(), ae_channels::noise::session::Error>,
    ) -> Result<(), Error> {
        // A native cast to a departed session is still logged. The owner
        // consumes its disconnect independently of client admission.
        match result {
            Ok(()) | Err(ae_channels::noise::session::Error::Closed) => (),
            Err(error) => return Err(Error::Peer(error)),
        }
        reports.commit_history(logged);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ae_channels::noise::{
        Role,
        connection::Connection,
        session::{self, Budget, Config, Session},
    };
    use tokio::{
        net::{TcpListener, TcpStream},
        time::{Duration, timeout_at},
    };

    async fn pair(deadline: Instant) -> (Session, Session, Budget) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (a, b) = tokio::join!(
            TcpStream::connect(listener.local_addr().unwrap()),
            listener.accept()
        );
        let (a, b) = tokio::join!(
            Connection::handshake(
                a.unwrap(),
                Role::Initiator,
                b"",
                Default::default(),
                deadline
            ),
            Connection::handshake(
                b.unwrap().0,
                Role::Responder,
                b"",
                Default::default(),
                deadline
            ),
        );
        let budget = Budget::new(1 << 20, 1 << 20).unwrap();
        let a = Session::spawn(
            a.unwrap(),
            budget.clone(),
            Config {
                queued_messages: 1,
                ..Default::default()
            },
        )
        .unwrap();
        let b = Session::spawn(b.unwrap(), budget.clone(), Default::default()).unwrap();
        (a, b, budget)
    }

    #[tokio::test]
    async fn inband_cast_logs_once_after_session_exit_but_rejects_live_queue_failures() {
        let deadline = Instant::now() + Duration::from_secs(5);
        let (a, b, budget) = pair(deadline).await;
        let sender = a.sender();
        let (mut reports, _receiver) = client::Session::new(Default::default(), None).unwrap();
        let channel = [9; 32];
        let message = Outgoing::new(
            &[1; 32],
            &[2; 32],
            None,
            &Arc::from([2; 32].as_slice()),
            &Arc::from(b"hello".as_slice()),
            false,
        )
        .unwrap();
        let send = |reports: &mut client::Session, at| {
            message.send(reports, Some(&channel), Some(&sender), at)
        };
        assert!(matches!(
            send(&mut reports, Instant::now()),
            Err(Error::Peer(session::Error::Timeout))
        ));
        // This single-threaded runtime cannot drain the one-slot queue
        // between these two synchronous posts.
        sender.post(&message.frame(&channel), deadline).unwrap();
        assert!(matches!(
            send(&mut reports, deadline),
            Err(Error::Peer(session::Error::Capacity))
        ));
        assert!(reports.history(10, None, None).is_empty());

        a.shutdown().await;
        assert_eq!(
            sender.post(&message.frame(&channel), deadline),
            Err(session::Error::Closed)
        );
        send(&mut reports, deadline).unwrap();
        let entries = reports.history(10, None, None);
        assert_eq!(entries.len(), 1);
        let entry = &entries[0].entry;
        assert_eq!(entry.operation, "snd");
        assert_eq!(entry.tag, message.frame(&channel).name());
        let client::HistoryValue::Peer(peer) = entry.value.as_ref() else {
            panic!("expected a peer message")
        };
        assert_eq!(peer.message().unwrap(), message.frame(&channel));
        b.shutdown().await;
        assert_eq!(budget.available(), (1 << 20, 1 << 20));
    }

    #[tokio::test]
    async fn bounded_noise_queue_retry_delivers_only_unsent_tail_and_preserves_fifo() {
        let deadline = Instant::now() + Duration::from_secs(5);
        let (a, mut b, budget) = pair(deadline).await;
        let sender = a.sender();
        let mut queue: VecDeque<_> = (0..3u8)
            .map(|n| Outgoing {
                from: Arc::from([1; 32]),
                to: Arc::from([2; 32]),
                info: Arc::from([n]),
            })
            .collect();
        for n in 0..3u8 {
            let ticket = start_deferred(&mut queue, &sender, &[9; 32], deadline)
                .await
                .unwrap()
                .unwrap();
            assert!(matches!(
                sender.try_send(&queue.front().unwrap().frame(&[9; 32]), deadline),
                Err(session::Error::Capacity)
            ));
            assert_eq!(queue.len(), 3 - usize::from(n));
            timeout_at(deadline, ticket.wait()).await.unwrap().unwrap();
            queue.pop_front();
            if queue.is_empty() {
                assert!(
                    start_deferred(&mut queue, &sender, &[9; 32], deadline)
                        .await
                        .unwrap()
                        .is_none()
                );
            }
            assert_eq!(queue.len(), 2 - usize::from(n));
            let frame = timeout_at(deadline, b.receive()).await.unwrap().unwrap();
            let codec::Message::Inband { info, .. } = frame.message().unwrap() else {
                panic!("inband frame")
            };
            assert_eq!(info, &[n]);
        }
        a.shutdown().await;
        b.shutdown().await;
        assert_eq!(budget.available(), (1 << 20, 1 << 20));
    }
    #[tokio::test]
    async fn reconnect_cast_drains_only_the_dead_tail_and_precedes_disconnect() {
        let deadline = Instant::now() + Duration::from_secs(5);
        let (a, mut b, budget) = pair(deadline).await;
        let sender = a.sender();
        let (mut reports, _receiver) = client::Session::new(Default::default(), None).unwrap();
        let channel = [9; 32];
        let body = codec::Reestablish {
            chain_hash: &[8; 32],
            channel_id: &channel,
            tx: &[7, 6],
        };
        let request = codec::Message::ChannelReestablish(body);
        let mut queue: VecDeque<_> = (0..3u8)
            .map(|n| Outgoing {
                from: Arc::from([1; 32]),
                to: Arc::from([2; 32]),
                info: Arc::from([n]),
            })
            .collect();
        for msg in &queue {
            msg.send(&mut reports, Some(&channel), None, deadline)
                .unwrap();
        }
        let ticket = start_deferred(&mut queue, &sender, &channel, deadline)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            sender.try_send(&queue.front().unwrap().frame(&channel), deadline),
            Err(session::Error::Capacity)
        ));
        assert_eq!(queue.len(), 3);
        assert!(matches!(
            sender.try_send(&request, deadline),
            Err(session::Error::Capacity)
        ));
        assert_eq!(reports.history(20, None, None).len(), 3);
        timeout_at(deadline, ticket.wait()).await.unwrap().unwrap();
        queue.pop_front();
        assert_eq!(queue.len(), 2);
        {
            let received = timeout_at(deadline, b.receive()).await.unwrap().unwrap();
            let codec::Message::Inband { info, .. } = received.message().unwrap() else {
                panic!("first queued cast")
            };
            assert_eq!(info, &[0]);
        }
        a.shutdown().await;
        assert!(
            start_deferred(&mut queue, &sender, &channel, deadline)
                .await
                .unwrap()
                .is_none()
        );
        assert!(queue.is_empty());
        assert!(
            cast_reestablish(&mut reports, &sender, &request, deadline)
                .await
                .unwrap()
                .is_none()
        );
        reports.observe_peer_down(ae_channels::lifecycle::Disconnect::Stop);
        let rows = reports.history(20, None, None);
        let kinds: Vec<_> = rows
            .iter()
            .map(|row| (row.entry.operation.as_str(), row.entry.tag.as_str()))
            .collect();
        assert_eq!(
            kinds,
            vec![
                ("evt", "close"),
                ("rcv", "disconnect"),
                ("snd", request.name()),
                ("snd", "inband_msg"),
                ("snd", "inband_msg"),
                ("snd", "inband_msg")
            ]
        );
        let client::HistoryValue::Peer(saved) = rows[2].entry.value.as_ref() else {
            panic!("request")
        };
        assert_eq!(saved.message().unwrap(), request);
        b.shutdown().await;
        assert_eq!(budget.available(), (1 << 20, 1 << 20));
    }
    #[tokio::test]
    async fn reconnect_cast_keeps_live_receipts_and_never_fakes_an_ack() {
        let deadline = Instant::now() + Duration::from_secs(5);
        let (a, mut b, budget) = pair(deadline).await;
        let sender = a.sender();
        let (mut reports, _receiver) = client::Session::new(Default::default(), None).unwrap();
        let body = || codec::Reestablish {
            chain_hash: &[8; 32],
            channel_id: &[9; 32],
            tx: &[7, 6],
        };
        let request = codec::Message::ChannelReestablish(body());
        let ack = codec::Message::ChannelReestablishAck(body());
        assert!(matches!(
            cast_reestablish(&mut reports, &sender, &request, Instant::now()).await,
            Err(super::super::reconnect::Error::Peer(
                session::Error::Timeout
            ))
        ));
        assert!(reports.history(20, None, None).is_empty());
        for frame in [&request, &ack] {
            let ticket = cast_reestablish(&mut reports, &sender, frame, deadline)
                .await
                .unwrap()
                .unwrap();
            timeout_at(deadline, ticket.wait()).await.unwrap().unwrap();
            let received = timeout_at(deadline, b.receive()).await.unwrap().unwrap();
            assert_eq!(&received.message().unwrap(), frame);
        }
        a.shutdown().await;
        assert!(matches!(
            cast_reestablish(&mut reports, &sender, &ack, deadline).await,
            Err(super::super::reconnect::Error::Peer(session::Error::Closed))
        ));
        assert_eq!(reports.history(20, None, None).len(), 2);
        b.shutdown().await;
        assert_eq!(budget.available(), (1 << 20, 1 << 20));
    }
}
