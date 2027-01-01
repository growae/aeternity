// An accepted responder can have in-band casts waiting for the router's
// transport. Its ACK belongs behind those casts but precedes the open
// and update reports in the local history.
use super::*;
use ae_channels::noise::session;

pub(super) enum PendingAck {
    Writing(Box<Queued>),
    Disconnected,
}

impl PendingAck {
    pub(super) async fn retire(&mut self, deadline: Instant) -> Option<Sending> {
        match self {
            Self::Writing(ack) => ack.retire(deadline).await,
            Self::Disconnected => None,
        }
    }
}

pub(super) struct Queued {
    binding: Binding,
    sender: session::Sender,
    tx: Vec<u8>,
    earlier: VecDeque<crate::channels::message::Outgoing>,
    sending: Option<Sending>,
}

impl Session {
    pub(super) async fn queue_ack(&mut self, deadline: Instant) -> Result<PendingAck, Error> {
        let sender = self.transport.as_ref().unwrap().sender();
        let restored = &mut self.recovered.as_mut().unwrap().restored;
        let mut ack = Box::new(Queued {
            binding: self.binding,
            sender,
            tx: restored
                .state
                .latest_signed()
                .map_err(|_| Error::Binding)?
                .1
                .encode(),
            earlier: VecDeque::new(),
            sending: None,
        });
        let logged = restored
            .reports
            .prepare_peer(client::Direction::Sent, &ack.message())
            .map_err(|e| Error::Client(Box::new(e)))?;
        let pending = if self.pending_messages.is_empty() {
            // A cast to a dead session is still logged. An interrupted
            // reservation on a live session has not made that cast yet.
            debug_assert!(self.sending.is_none());
            match ack.admit(deadline).await {
                Ok(()) => PendingAck::Writing(ack),
                Err(Error::Peer(session::Error::Closed)) => PendingAck::Disconnected,
                Err(error) => return Err(error),
            }
        } else {
            ack.earlier = std::mem::take(&mut self.pending_messages);
            ack.sending = self.sending.take();
            PendingAck::Writing(ack)
        };
        restored.reports.commit_history(logged);
        Ok(pending)
    }
}

impl Queued {
    fn message(&self) -> codec::Message<'_> {
        codec::Message::ChannelReestablishAck(codec::Reestablish {
            chain_hash: &self.binding.chain,
            channel_id: &self.binding.channel,
            tx: &self.tx,
        })
    }

    async fn admit(&mut self, deadline: Instant) -> Result<(), Error> {
        // While earlier is nonempty, sending belongs to its head. Once
        // empty, the only possible outstanding ticket is the ACK itself.
        drain_deferred(
            &mut self.earlier,
            &mut self.sending,
            &self.sender,
            &self.binding.channel,
            deadline,
        )
        .await?;
        if self.sending.is_none() {
            let ticket = self
                .sender
                .send_when_ready(&self.message(), deadline)
                .await
                .map_err(|e| admission_error(Error::Peer(e)))?;
            self.sending = Some(Box::pin(ticket.wait()));
        }
        Ok(())
    }

    pub(super) async fn retire(&mut self, deadline: Instant) -> Option<Sending> {
        let interrupted = self.sending.is_some() && !self.earlier.is_empty();
        if matches!(self.admit(deadline).await, Err(Error::Timeout))
            && interrupted
            && self.sending.is_none()
            && Instant::now() < deadline
        {
            // A previously admitted head expired before writing. It can
            // still be retried once within the retirement allowance.
            let _ = self.admit(deadline).await;
        }
        self.sending.take()
    }
}

pub(super) async fn finish(
    pending: &mut Option<PendingAck>,
    stage: &mut Stage,
    deadline: Instant,
) -> Result<(), Error> {
    let ack = match pending {
        None => return Ok(()),
        Some(PendingAck::Writing(ack)) => ack,
        Some(PendingAck::Disconnected) => {
            *stage = Stage::Failed;
            *pending = None;
            return Err(Error::Peer(session::Error::Closed));
        }
    };
    if let Err(error) = ack.admit(deadline).await {
        if matches!(error, Error::Peer(session::Error::Closed)) {
            *stage = Stage::Failed;
            *pending = None;
        }
        return Err(error);
    }
    let result = finish_write(stage, &mut ack.sending, deadline).await;
    // Only a local wait timeout leaves an outstanding ACK to resume.
    if ack.sending.is_none() {
        *pending = None;
    }
    result
}

// Neither local work nor a blocked write should stall the other
// path. A cancelled attempt leaves the queue and receipt with the owner.
pub(super) async fn alongside(
    pending: &mut Option<PendingAck>,
    stage: &mut Stage,
    deadline: Instant,
    local: impl Future<Output = Result<(), Error>>,
) -> Result<(), Error> {
    if matches!(pending, Some(PendingAck::Disconnected)) {
        return local.await;
    }
    let mut wire = *stage;
    tokio::pin!(local);
    tokio::select! {
        biased;
        result = finish(pending, &mut wire, deadline) => {
            // The validated request precedes disconnect in the FSM inbox.
            // Keep the loss across stops and finish the local callback first.
            if matches!(result, Err(Error::Peer(session::Error::Closed))) {
                *pending = Some(PendingAck::Disconnected);
            } else {
                *stage = wire;
                result?;
            }
            local.await
        }
        result = &mut local => result,
    }
}

#[cfg(test)]
mod tests {
    use super::super::receipt_tests::{LIMIT, frame, pair_with_slots, queued, wait_retirement};
    use super::*;
    use crate::channels::registry::retirement::Registry;
    use tokio::time::Duration;

    fn reply(sender: session::Sender) -> Box<Queued> {
        Box::new(Queued {
            sender,
            binding: Binding {
                chain: [8; 32],
                channel: [9; 32],
            },
            tx: vec![7, 6],
            earlier: queued(3),
            sending: None,
        })
    }

    async fn receive_all(peer: &mut session::Session, deadline: Instant) {
        for n in 0..3 {
            let received = timeout_at(deadline, peer.receive()).await.unwrap().unwrap();
            assert_eq!(received.message().unwrap(), frame(&[n]));
        }
        let ack = timeout_at(deadline, peer.receive()).await.unwrap().unwrap();
        assert_eq!(
            ack.message().unwrap(),
            codec::Message::ChannelReestablishAck(codec::Reestablish {
                chain_hash: &[8; 32],
                channel_id: &[9; 32],
                tx: &[7, 6],
            })
        );
    }

    #[tokio::test]
    async fn blocked_local_work_does_not_delay_the_single_slot_peer() {
        let deadline = Instant::now() + Duration::from_secs(5);
        let (a, mut b, budget) = pair_with_slots(deadline, 1).await;
        let mut pending = Some(PendingAck::Writing(reply(a.sender())));
        let mut stage = Stage::Enter;
        let (release, held) = tokio::sync::oneshot::channel();
        let report = async {
            held.await.unwrap();
            Ok(())
        };
        let peer = async {
            receive_all(&mut b, deadline).await;
            release.send(()).unwrap();
        };
        let (result, ()) =
            tokio::join!(alongside(&mut pending, &mut stage, deadline, report), peer);
        result.unwrap();
        finish(&mut pending, &mut stage, deadline).await.unwrap();
        assert!(pending.is_none() && stage == Stage::Enter);
        a.shutdown().await;
        assert!(timeout_at(deadline, b.receive()).await.unwrap().is_none());
        b.shutdown().await;
        assert_eq!(budget.available(), (LIMIT, LIMIT));
    }

    #[tokio::test]
    async fn retirement_preserves_a_queued_or_admitted_ack() {
        for expired in [false, true] {
            let deadline = Instant::now() + Duration::from_secs(5);
            let (a, mut b, budget) = pair_with_slots(deadline, 1).await;
            let mut ack = reply(a.sender());
            if expired {
                // Stop at the earlier in-band receipt. Only a confirmed
                // expiry before the write permits a retry during retirement.
                tokio::time::pause();
                let attempt = Instant::now() + Duration::from_millis(1);
                tokio::select! {
                    biased;
                    r=ack.admit(attempt)=>panic!("early admission {r:?}"),
                    _=std::future::ready(())=>()
                }
                assert!(ack.sending.is_some() && ack.earlier.len() == 3);
                tokio::time::advance(Duration::from_millis(2)).await;
                tokio::time::resume();
            } else {
                ack.admit(deadline).await.unwrap();
                assert!(ack.sending.is_some() && ack.earlier.is_empty());
            }
            let registry = Registry::default();
            let receipt = ack.retire(deadline).await;
            assert!(receipt.is_some() && ack.earlier.is_empty());
            let joined = registry.begin(a.begin_shutdown().into(), receipt);
            receive_all(&mut b, deadline).await;
            assert!(timeout_at(deadline, b.receive()).await.unwrap().is_none());
            timeout_at(deadline, joined).await.unwrap();
            b.shutdown().await;
            wait_retirement(&registry, deadline).await;
            assert_eq!(budget.available(), (LIMIT, LIMIT));
        }
    }

    #[tokio::test]
    async fn lost_responder_ack_preserves_the_interrupted_local_phase_until_confirmation() {
        let deadline = Instant::now() + Duration::from_secs(5);
        let (a, mut b, budget) = pair_with_slots(deadline, 1).await;
        let sender = a.sender();
        a.shutdown().await;
        assert!(timeout_at(deadline, b.receive()).await.unwrap().is_none());
        b.shutdown().await;
        for lost_receipt in [false, true] {
            let mut ack = reply(sender.clone());
            if lost_receipt {
                ack.earlier.clear();
                ack.sending = Some(Box::pin(std::future::ready(Err(session::Error::Closed))));
            }
            let mut pending = Some(PendingAck::Writing(ack));
            let mut stage = Stage::Enter;
            // Observe the loss, then interrupt the blocked local report.
            tokio::select! {
                biased;
                r = alongside(&mut pending, &mut stage, deadline, std::future::pending()) =>
                    panic!("disconnect interrupted the local report: {r:?}"),
                _ = std::future::ready(()) => (),
            }
            assert!(matches!(pending, Some(PendingAck::Disconnected)) && stage == Stage::Enter);
            alongside(&mut pending, &mut stage, deadline, async { Ok(()) })
                .await
                .unwrap();
            assert!(matches!(pending, Some(PendingAck::Disconnected)) && stage == Stage::Enter);
            stage = Stage::ConfirmAck;
            assert!(matches!(
                finish(&mut pending, &mut stage, deadline).await,
                Err(Error::Peer(session::Error::Closed))
            ));
            assert!(pending.is_none() && stage == Stage::Failed);
        }
        assert_eq!(budget.available(), (LIMIT, LIMIT));
    }

    #[tokio::test]
    async fn an_ack_receipt_cannot_be_reissued_after_failure() {
        let deadline = Instant::now() + Duration::from_secs(5);
        let (a, mut b, budget) = pair_with_slots(deadline, 1).await;
        for cause in [session::Error::Closed, session::Error::Timeout] {
            let mut ack = reply(a.sender());
            ack.earlier.clear();
            ack.sending = Some(Box::pin(std::future::ready(Err(cause))));
            let mut pending = Some(PendingAck::Writing(ack));
            let mut stage = Stage::ConfirmAck;
            assert!(
                matches!(finish(&mut pending,&mut stage,deadline).await, Err(Error::Peer(e)) if e==cause)
            );
            assert!(stage == Stage::Failed && pending.is_none());
        }
        a.shutdown().await;
        assert!(timeout_at(deadline, b.receive()).await.unwrap().is_none());
        b.shutdown().await;
        assert_eq!(budget.available(), (LIMIT, LIMIT));
    }
    #[tokio::test]
    async fn terminal_client_backpressure_does_not_spend_the_peer_deadline() {
        let deadline = Instant::now() + Duration::from_secs(5);
        let (a, mut b, budget) = pair_with_slots(deadline, 1).await;
        let (mut reports, mut receiver) = client::Session::new(Default::default(), None).unwrap();
        for i in 0..32 {
            assert!(
                reports
                    .report("info", client::Payload::Info(i.to_string()), None, deadline)
                    .await
                    .unwrap()
            );
        }
        let mut ack = reply(a.sender());
        tokio::select! {
            biased;
            r=ack.admit(deadline)=>panic!("early admission {r:?}"),
            _=std::future::ready(())=>()
        }
        assert!(ack.sending.is_some() && ack.earlier.len() == 3);
        let registry = Registry::default();
        let reason = client::ExitReason::Local("stopped".into());
        let retire = async {
            let receipt = ack.retire(deadline).await;
            assert!(receipt.is_some() && ack.earlier.is_empty());
            registry.begin(a.begin_shutdown().into(), receipt).await;
        };
        let peer = async {
            // Refuse to read even one client message until the complete
            // FIFO and ACK have arrived and the peer has closed.
            receive_all(&mut b, deadline).await;
            assert!(timeout_at(deadline, b.receive()).await.unwrap().is_none());
            for i in 0..32 {
                assert_eq!(
                    receiver.recv(deadline).await.unwrap().message.info,
                    client::Payload::Info(i.to_string())
                );
            }
            assert_eq!(
                receiver.recv(deadline).await.unwrap().message.info,
                client::Payload::Died(reason.clone())
            );
        };
        tokio::join!(
            crate::channels::restore::finish_reports(reports, reason.clone(), deadline, retire),
            peer
        );
        b.shutdown().await;
        wait_retirement(&registry, deadline).await;
        assert_eq!(budget.available(), (LIMIT, LIMIT));
    }
}
