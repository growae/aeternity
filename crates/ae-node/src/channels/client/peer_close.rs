// aesc_fsm close({error, Reason}, Data), fa2a6d7.
// Copyright (c) Aeternity developers. ISC notice: repository LICENSE.
use super::*;
use ae_channels::{codec, noise::session};
use std::{future::Future, pin::Pin};

#[derive(Clone, Copy)]
enum Stage {
    Log,
    Report,
    Retiring,
    Send,
    Done,
}
type Sending = Pin<Box<dyn Future<Output = Result<(), session::Error>> + Send>>;
pub(in crate::channels) struct PeerClose {
    reason: &'static str,
    stage: Stage,
    sending: Option<Sending>,
}
impl PeerClose {
    pub(in crate::channels) fn reason(&self) -> &'static str {
        self.reason
    }
    pub(in crate::channels) fn new(reason: &'static str) -> Self {
        Self {
            reason,
            stage: Stage::Log,
            sending: None,
        }
    }
    pub(in crate::channels) fn begin(&mut self, reports: &mut Session) -> Result<(), Error> {
        if matches!(self.stage, Stage::Log) {
            reports.begin_close_error(self.reason)?;
            self.stage = Stage::Report;
        }
        Ok(())
    }
    // A direct caller can retry a timed-out notification. A driver
    // committing to exit instead hands both deliveries to retirement.
    pub(in crate::channels) async fn prepare_exit(
        &mut self,
        reports: &mut Session,
        driver_active: bool,
        deadline: Instant,
    ) -> Result<(), Error> {
        if !driver_active {
            return self.publish(reports, deadline).await;
        }
        self.begin(reports)?;
        if matches!(self.stage, Stage::Report) {
            self.stage = Stage::Retiring;
        }
        Ok(())
    }

    pub(in crate::channels) fn take_exit_report(&mut self) -> Option<&'static str> {
        if !matches!(self.stage, Stage::Retiring) {
            return None;
        }
        self.stage = Stage::Send;
        Some(self.reason)
    }

    // Retry the local notification independently before making
    // the bounded best-effort peer send. Preserve both stages across waits.
    pub(in crate::channels) async fn publish(
        &mut self,
        reports: &mut Session,
        deadline: Instant,
    ) -> Result<(), Error> {
        self.begin(reports)?;
        if matches!(self.stage, Stage::Report) {
            reports
                .report("error", Payload::Info(self.reason.into()), None, deadline)
                .await?;
            self.stage = Stage::Send;
        }
        Ok(())
    }
    // aesc_fsm casts generic_error before terminate/3 reports death and
    // snapshots the log. Only closing the session waits for the physical
    // write. Keep the client and peer paths independent until that point.
    pub(in crate::channels) async fn terminate(
        self,
        reports: Session,
        sender: &session::Sender,
        channel: &[u8; 32],
        deadline: Instant,
    ) {
        self.terminate_after(reports, sender, channel, deadline, std::future::ready(true))
            .await;
    }
    pub(in crate::channels) async fn terminate_after(
        mut self,
        mut reports: Session,
        sender: &session::Sender,
        channel: &[u8; 32],
        deadline: Instant,
        earlier: impl Future<Output = bool>,
    ) {
        let reason = ExitReason::Error(self.reason.into());
        reports.release_exit_slots();
        let send = async {
            if earlier.await {
                let _ = self.send_published(sender, channel, deadline).await;
            }
        };
        let _ = tokio::join!(send, reports.terminate(reason, deadline));
    }
    fn peer_error<'a>(&self, channel: &'a [u8; 32]) -> codec::Message<'a> {
        codec::Message::Error(codec::Data {
            channel_id: channel,
            data: self.reason.as_bytes(),
        })
    }
    pub(in crate::channels) async fn send_live(
        &mut self,
        channel: &mut crate::channels::live::Channel,
        deadline: Instant,
    ) -> Result<(), Error> {
        if !matches!(self.stage, Stage::Send) {
            return Ok(());
        }
        let id = channel.id();
        let Some(sender) = channel.sender() else {
            // Preserve the pending connector's bounded queue. An absent
            // peer acknowledges the cast without a transport receipt.
            let _ = channel.post(&self.peer_error(&id), deadline);
            self.stage = Stage::Done;
            return Ok(());
        };
        // A terminal cast cannot overtake messages accepted during attachment.
        if let Some(pending) = &mut channel.pending
            && pending.flush_ready(sender.clone(), deadline).await.is_err()
        {
            self.stage = Stage::Done;
            return Ok(());
        }
        self.send_published(&sender, &id, deadline).await
    }
    pub(in crate::channels) async fn send_published(
        &mut self,
        sender: &session::Sender,
        channel: &[u8; 32],
        deadline: Instant,
    ) -> Result<(), Error> {
        // An unpublished local error never reached the native peer cast.
        if !matches!(self.stage, Stage::Send) {
            return Ok(());
        }
        if deadline <= Instant::now() {
            return Err(Error::Timeout);
        }
        // An accepted write may outlive its observer. Resume the same
        // ticket without sending or recording the frame twice.
        if self.sending.is_none() {
            let Ok(ticket) = sender
                .send_when_ready(&self.peer_error(channel), deadline)
                .await
            else {
                self.stage = Stage::Done;
                return Ok(());
            };
            self.sending = Some(Box::pin(ticket.wait()));
        }
        let _ = timeout_at(deadline, self.sending.as_mut().unwrap())
            .await
            .map_err(|_| Error::Timeout)?;
        self.sending = None;
        self.stage = Stage::Done;
        Ok(())
    }
}
