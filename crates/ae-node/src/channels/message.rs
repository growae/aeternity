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
pub(super) fn flush(
    queue: &mut VecDeque<Outgoing>,
    sender: &Sender,
    channel: &[u8; 32],
    deadline: Instant,
) -> Result<(), ae_channels::noise::session::Error> {
    while let Some(message) = queue.front() {
        sender.post(&message.frame(channel), deadline)?;
        queue.pop_front();
    }
    Ok(())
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
        if let (Some(channel), Some(sender)) = (channel, sender) {
            sender
                .post(&self.frame(channel), deadline)
                .map_err(Error::Peer)?;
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

    #[tokio::test]
    async fn bounded_noise_queue_retry_delivers_only_unsent_tail_and_preserves_fifo() {
        let deadline = Instant::now() + Duration::from_secs(5);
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
        let mut b = Session::spawn(b.unwrap(), budget.clone(), Default::default()).unwrap();
        let sender = a.sender();
        let mut queue: VecDeque<_> = (0..3u8)
            .map(|n| Outgoing {
                from: Arc::from([1; 32]),
                to: Arc::from([2; 32]),
                info: Arc::from([n]),
            })
            .collect();
        for n in 0..3u8 {
            let result = flush(&mut queue, &sender, &[9; 32], deadline);
            assert_eq!(
                result,
                if n == 2 {
                    Ok(())
                } else {
                    Err(session::Error::Capacity)
                }
            );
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
}
