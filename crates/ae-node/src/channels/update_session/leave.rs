use super::*;
use ae_channels::leave::{self as policy, Peer};
#[derive(Clone, Copy, PartialEq, Eq)]
enum Stage {
    AwaitAck,
    Ack,
    Report,
    Cache,
    Complete,
    Fail,
}
type ErrorSend =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), session::Error>> + Send>>;
pub(super) struct Pending {
    stage: Stage,
    keep_open: bool,
    notice: bool,
    error_send: Option<ErrorSend>,
    error_sent: bool,
    error_reported: bool,
}
impl Pending {
    fn new(stage: Stage, keep_open: bool, notice: bool) -> Self {
        Self {
            stage,
            keep_open,
            notice,
            error_send: None,
            error_sent: false,
            error_reported: false,
        }
    }
    pub fn phase(&self) -> Phase {
        if self.stage == Stage::AwaitAck {
            Phase::AwaitingLeaveAck
        } else {
            Phase::LeaveWork
        }
    }
}
impl Session {
    pub(in crate::channels) fn begin_leave(&mut self, deadline: Instant) -> Result<(), Error> {
        self.check(deadline)?;
        if self.phase() != Phase::Open {
            return Err(Error::Phase);
        }
        // Native sends before replying to the local leave call.
        self.established
            .funding
            .exchange()
            .opening()
            .sender()
            .post(
                &codec::Message::Leave {
                    channel_id: &self.channel,
                },
                deadline,
            )
            .map_err(Error::Peer)?;
        self.leave = Some(Pending::new(Stage::AwaitAck, false, false));
        Ok(())
    }
    pub(in crate::channels) fn receive_leave(
        &mut self,
        acknowledgement: bool,
        channel: &[u8],
        keep_running: bool,
        deadline: Instant,
    ) -> Result<(), Error> {
        self.check(deadline)?;
        if !matches!(self.phase(), Phase::Open | Phase::AwaitingLeaveAck) {
            return Err(Error::Phase);
        }
        match policy::incoming(
            self.phase() == Phase::AwaitingLeaveAck,
            acknowledgement,
            channel == self.channel,
            self.role(),
            keep_running,
        ) {
            Peer::Ignore => (),
            Peer::WrongChannel => self.leave = Some(Pending::new(Stage::Fail, false, false)),
            Peer::Finish {
                acknowledge,
                keep_open,
                notice,
            } => {
                self.leave = Some(Pending::new(
                    if acknowledge {
                        Stage::Ack
                    } else {
                        Stage::Report
                    },
                    keep_open,
                    notice,
                ))
            }
        }
        Ok(())
    }
    pub(in crate::channels) async fn resume_leave(
        &mut self,
        deadline: Instant,
    ) -> Result<(), Error> {
        loop {
            self.check(deadline)?;
            let p = self.leave.as_ref().ok_or(Error::Phase)?;
            match p.stage {
                Stage::AwaitAck => return Ok(()),
                Stage::Ack => {
                    self.established
                        .funding
                        .exchange()
                        .opening()
                        .sender()
                        .post(
                            &codec::Message::LeaveAck {
                                channel_id: &self.channel,
                            },
                            deadline,
                        )
                        .map_err(Error::Peer)?;
                    self.leave.as_mut().unwrap().stage = Stage::Report;
                }
                Stage::Report => {
                    let state = self.state();
                    let (_, signed) = state.latest_signed().map_err(|_| Error::Phase)?;
                    let payload =
                        client::signed_payload(signed).map_err(|e| Error::Client(Box::new(e)))?;
                    let notice = p.notice.then(|| "keep_running".into());
                    self.established
                        .reports
                        .report("leave", payload, notice, deadline)
                        .await
                        .map_err(|e| Error::Client(Box::new(e)))?;
                    self.leave.as_mut().unwrap().stage = Stage::Cache;
                }
                Stage::Cache => {
                    let next = self.state();
                    let options = self.established.reports.dynamic();
                    self.cache()
                        .replace_state_if_current(
                            self.established
                                .funding
                                .cached_base
                                .clone()
                                .ok_or(Error::Binding)?,
                            next.clone(),
                            options.clone(),
                            deadline,
                        )
                        .await
                        .map_err(Error::Cache)?;
                    // An unchanged state still needs its latest chain-change option saved.
                    self.cache()
                        .update_options_if_current(next.clone(), options, deadline)
                        .await
                        .map_err(Error::Cache)?;
                    self.established.funding.cached_base = Some(next);
                    self.leave.as_mut().unwrap().stage = Stage::Complete;
                }
                Stage::Complete => {
                    let keep = p.keep_open;
                    self.leave = None;
                    if !keep {
                        self.lifecycle = chain::Lifecycle::Stopped(Stop::Leave);
                    }
                    return Ok(());
                }
                Stage::Fail => {
                    // Native close reports the error before sending it to the peer.
                    if !p.error_reported {
                        self.established
                            .reports
                            .report(
                                "error",
                                client::Payload::Info("channel_id_mismatch".into()),
                                None,
                                deadline,
                            )
                            .await
                            .map_err(|e| Error::Client(Box::new(e)))?;
                        self.leave.as_mut().unwrap().error_reported = true;
                    }
                    let p = self.leave.as_ref().unwrap();
                    if !p.error_sent {
                        if p.error_send.is_none() {
                            match self
                                .established
                                .funding
                                .exchange()
                                .opening()
                                .sender()
                                .try_send(
                                    &codec::Message::Error(codec::Data {
                                        channel_id: &self.channel,
                                        data: b"channel_id_mismatch",
                                    }),
                                    deadline,
                                ) {
                                Ok(ticket) => {
                                    self.leave.as_mut().unwrap().error_send =
                                        Some(Box::pin(ticket.wait()))
                                }
                                Err(_) => {
                                    self.leave.as_mut().unwrap().error_sent = true;
                                    continue;
                                }
                            }
                        }
                        let _ = tokio::time::timeout_at(
                            deadline,
                            self.leave.as_mut().unwrap().error_send.as_mut().unwrap(),
                        )
                        .await
                        .map_err(|_| Error::Timeout)?;
                        let p = self.leave.as_mut().unwrap();
                        p.error_send = None;
                        p.error_sent = true;
                    }
                    return Err(Error::LeaveChannel);
                }
            }
        }
    }
}
