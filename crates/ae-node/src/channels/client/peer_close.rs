// aesc_fsm close({error, Reason}, Data), fa2a6d7.
// Copyright (c) Aeternity developers. ISC notice: repository LICENSE.
use super::*;
use ae_channels::{codec, noise::session};
use std::{future::Future, pin::Pin};

#[derive(Clone, Copy)]
enum Stage {
    Log,
    Report,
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
    // Funding retries the local notification independently before making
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
    pub(in crate::channels) async fn terminate_restored(
        self,
        mut reports: Session,
        sender: &session::Sender,
        channel: &[u8; 32],
        deadline: Instant,
    ) {
        let reason = ExitReason::Error(self.reason.into());
        reports.release_exit_slots();
        let send = self.send_published(sender, channel, deadline);
        let _ = tokio::join!(send, reports.terminate(reason, deadline));
    }
    pub(in crate::channels) async fn send_published(
        self,
        sender: &session::Sender,
        channel: &[u8; 32],
        deadline: Instant,
    ) {
        // A failed local report never reached the native peer cast.
        if !matches!(self.stage, Stage::Send) {
            return;
        }
        let message = self.peer_error(channel);
        if let Ok(ticket) = sender.send_when_ready(&message, deadline).await {
            let _ = timeout_at(deadline, ticket.wait()).await;
        }
    }
    fn peer_error<'a>(&self, channel: &'a [u8; 32]) -> codec::Message<'a> {
        codec::Message::Error(codec::Data {
            channel_id: channel,
            data: self.reason.as_bytes(),
        })
    }
    pub(in crate::channels) async fn resume(
        &mut self,
        reports: &mut Session,
        sender: &session::Sender,
        channel: &[u8; 32],
        deadline: Instant,
    ) -> Result<(), Error> {
        loop {
            if deadline <= Instant::now() {
                return Err(Error::Timeout);
            }
            match self.stage {
                Stage::Log | Stage::Report => self.publish(reports, deadline).await?,
                Stage::Send => {
                    // The native generic-error send is best effort and does not
                    // add snd/error history. Retain an accepted ticket until it
                    // settles, including across cancellation of this observer.
                    if self.sending.is_none() {
                        // Earlier casts may still hold a slot or byte credit.
                        // Wait within this close deadline before giving up.
                        match sender
                            .send_when_ready(&self.peer_error(channel), deadline)
                            .await
                        {
                            Ok(ticket) => self.sending = Some(Box::pin(ticket.wait())),
                            Err(_) => {
                                self.stage = Stage::Done;
                                continue;
                            }
                        }
                    }
                    let _ = timeout_at(deadline, self.sending.as_mut().unwrap())
                        .await
                        .map_err(|_| Error::Timeout)?;
                    self.sending = None;
                    self.stage = Stage::Done;
                }
                Stage::Done => return Ok(()),
            }
        }
    }
}
